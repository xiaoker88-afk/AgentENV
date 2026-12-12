use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::Context;
use futures::{stream, FutureExt, StreamExt};
use tracing::{info, warn};

use super::p2p::SnapshotP2pArtifact;
use super::types::SNAPSHOT_ARTIFACT_LAYOUT;
use crate::observability::migration_timing;
use crate::p2p::P2pTransport;
use crate::sandbox::{
    CapturedSandboxSnapshot, FirecrackerCaptureArtifacts, SandboxSnapshotManifest,
};
use crate::snapshot::repository::backends::build_snapshot_backend;
use crate::snapshot::repository::interfaces::{
    PreparedLayerDescriptor, PreparedLayerObserver, SnapshotPublication, SnapshotRepository,
    SnapshotRuntimeResolver,
};
use crate::snapshot::repository::SnapshotListFilter;
use crate::snapshot::{
    ManagedLayer, OverlaybdLayerRef, RunnableSnapshot, SnapshotId, SnapshotPublishMetadata,
    SnapshotRecord,
};

/// Concurrency limit for publishing snapshot artifacts to P2P after commit.
const SNAPSHOT_P2P_PUBLISH_CONCURRENCY: usize = 8;

fn complete_p2p_snapshot() -> bool {
    std::env::var("AENV_P2P_COMPLETE_SNAPSHOT").as_deref() == Ok("1")
}

fn committed_managed_layers(
    committed: &crate::snapshot::CommittedSnapshot,
    managed_repo: Option<&str>,
) -> anyhow::Result<Vec<ManagedLayer>> {
    let mut layers = committed.memory_layers.clone();
    let references = committed
        .rootfs_layers
        .iter()
        .chain(committed.attached_drives.iter().flat_map(|drive| {
            let crate::snapshot::CommittedAttachedDrive::Overlaybd { layers, .. } = drive;
            layers.iter()
        }))
        .chain(
            committed
                .volume_snapshots
                .iter()
                .flat_map(|volume| volume.layers.iter()),
        );
    for reference in references {
        match reference {
            OverlaybdLayerRef::Managed(layer) => layers.push(layer.clone()),
            OverlaybdLayerRef::External(layer) => {
                // External describes ownership, not the transport protocol.
                // Captured inherited rootfs lowers may point at our own S3
                // managed-layers directory while remaining External records.
                let is_oss = layer.repo_blob_url.starts_with("s3://")
                    || layer.repo_blob_url.starts_with("oss://");
                if !is_oss {
                    continue;
                }
                let canonical = |url: &str| {
                    url.trim_end_matches('/')
                        .strip_prefix("oss://")
                        .map(|path| format!("s3://{path}"))
                        .unwrap_or_else(|| url.trim_end_matches('/').to_owned())
                };
                anyhow::ensure!(managed_repo.is_some_and(|repo| canonical(repo) == canonical(&layer.repo_blob_url)),
                    "complete P2P snapshot cannot materialize External OSS layer {} from a different repository", layer.digest);
                layers.push(ManagedLayer {
                    digest: layer.digest.clone(),
                    size: layer.size,
                    uuid: None,
                });
            }
        }
    }
    let mut sizes = std::collections::HashMap::new();
    for layer in &layers {
        if let Some(previous) = sizes.insert(&layer.digest, layer.size) {
            anyhow::ensure!(
                previous == layer.size,
                "conflicting sizes for P2P layer {}",
                layer.digest
            );
        }
    }
    let mut seen = HashSet::new();
    layers.retain(|layer| seen.insert(layer.digest.clone()));
    Ok(layers)
}

fn managed_layer_uuids(layers: &[OverlaybdLayerRef]) -> HashSet<String> {
    layers
        .iter()
        .filter_map(|layer| match layer {
            OverlaybdLayerRef::Managed(managed) => managed.uuid.clone(),
            OverlaybdLayerRef::External(_) => None,
        })
        .collect()
}

fn managed_layer_uuids_from_managed(layers: &[ManagedLayer]) -> HashSet<String> {
    layers
        .iter()
        .filter_map(|layer| layer.uuid.clone())
        .collect()
}

/// Every layer digest the committed record references for one snapshot
/// subject (rootfs or one attached drive), managed and external alike.
fn committed_layer_digests(layers: &[OverlaybdLayerRef]) -> HashSet<String> {
    layers
        .iter()
        .map(|layer| match layer {
            OverlaybdLayerRef::Managed(managed) => managed.digest.clone(),
            OverlaybdLayerRef::External(external) => external.digest.clone(),
        })
        .collect()
}

fn committed_memory_layer_digests(layers: &[ManagedLayer]) -> HashSet<String> {
    layers.iter().map(|layer| layer.digest.clone()).collect()
}

#[derive(Clone)]
/// Coordinates committed snapshot lifecycle operations over repository-backed state.
///
/// Durable reachability of committed snapshots is owned entirely by the
/// [`SnapshotRepository`] (PosixFS `managed-layers/`, OSS object storage, or the
/// source registry). The node-local overlaybd layer cache (`image-cache/commits/`)
/// is reclaimable - committed snapshots never pin it - so this manager records no
/// local image ref pins.
pub struct SnapshotManager {
    repository: Arc<dyn SnapshotRepository>,
    runtime_resolver: Arc<dyn SnapshotRuntimeResolver>,
    p2p_transport: Option<Arc<dyn P2pTransport>>,
}

impl SnapshotManager {
    /// Builds a manager using the configured repository backend.
    pub fn new(p2p_transport: Option<Arc<dyn P2pTransport>>) -> anyhow::Result<Self> {
        let (repository, runtime_resolver) = build_snapshot_backend(p2p_transport.clone())?;
        Ok(Self::from_parts(
            repository,
            runtime_resolver,
            p2p_transport,
        ))
    }

    /// Builds a manager from the given components.
    pub fn from_parts(
        repository: Arc<dyn SnapshotRepository>,
        runtime_resolver: Arc<dyn SnapshotRuntimeResolver>,
        p2p_transport: Option<Arc<dyn P2pTransport>>,
    ) -> Self {
        Self {
            repository,
            runtime_resolver,
            p2p_transport,
        }
    }

    /// Returns the configured durable repository so sibling resource catalogs
    /// can share the same PosixFS/OSS source of truth.
    pub fn repository(&self) -> Arc<dyn SnapshotRepository> {
        Arc::clone(&self.repository)
    }

    pub async fn create(
        &self,
        record: SnapshotRecord,
    ) -> crate::snapshot::RepositoryResult<SnapshotRecord> {
        self.repository.create(record).await
    }

    #[tracing::instrument(skip(self, metadata, manifest, recording), fields(snapshot_id = %metadata.id))]
    pub async fn publish(
        &self,
        metadata: SnapshotPublishMetadata,
        manifest: SandboxSnapshotManifest,
        recording: Option<crate::snapshot::StartupRecording>,
    ) -> crate::snapshot::RepositoryResult<SnapshotRecord> {
        let publication = self
            .repository
            .publish_with_local_layers(metadata, manifest.clone(), recording, None)
            .await?;
        self.publish_p2p_artifacts(&publication, &manifest, Vec::new(), complete_p2p_snapshot())
            .await
            .map_err(|error| {
                crate::snapshot::RepositoryError::backend(
                    "complete snapshot P2P publication",
                    error,
                )
            })?;
        Ok(publication.record)
    }

    #[tracing::instrument(skip(self, metadata), fields(snapshot_id = %metadata.id))]
    pub async fn publish_captured(
        &self,
        metadata: SnapshotPublishMetadata,
        captured_snapshot: CapturedSandboxSnapshot,
    ) -> crate::snapshot::RepositoryResult<SnapshotRecord> {
        let snapshot_id = metadata.id.to_string();
        let source_sandbox_id = match &metadata.source {
            crate::snapshot::SnapshotPublishSource::Sandbox { source_sandbox_id } => {
                Some(source_sandbox_id.clone())
            }
            crate::snapshot::SnapshotPublishSource::Template => None,
        };
        let backend = match crate::cfg::ConfigManager::global_config()
            .snapshot
            .repository_backend
        {
            crate::cfg::SnapshotRepositoryBackendKind::PosixFs => "posix_fs",
            crate::cfg::SnapshotRepositoryBackendKind::Oss => "oss",
        };
        let manifest = captured_snapshot.manifest().clone();

        // Spawn the startup-manifest recording up front (a no-op task when
        // the feature is disabled): the throwaway recording VM overlaps the
        // backend's layer uploads, and a detached continuation uploads the
        // manifest once the trace lands — publish never waits on it. The
        // capture root guard travels with the task so the artifacts outlive
        // the whole continuation.
        let recording = captured_snapshot
            .downcast_artifacts_ref::<FirecrackerCaptureArtifacts>()
            .map(|artifacts| {
                let snapshot_config = artifacts.snapshot_config().clone();
                let snapshot_dir = artifacts.snapshot_dir().to_path_buf();
                crate::snapshot::StartupRecording::spawn_with_capture_lease(
                    crate::sandbox::record_startup_pack(snapshot_config, snapshot_dir),
                    artifacts.snapshot_root_guard(),
                )
            });

        let prepare_id = metadata.id.clone();
        let prepare_candidates = if backend == "oss" {
            SnapshotP2pArtifact::prepare_candidates(&prepare_id, &manifest)
        } else {
            Vec::new()
        };
        let prepared_layer_keys = Arc::new(Mutex::new(
            prepare_candidates
                .iter()
                .map(|artifact| artifact.key.clone())
                .collect::<HashSet<_>>(),
        ));
        let prepared_layer_tasks = Arc::new(Mutex::new(Vec::new()));
        let prepared_layer_concurrency = Arc::new(tokio::sync::Semaphore::new(
            SNAPSHOT_P2P_PUBLISH_CONCURRENCY,
        ));
        let prepared_layer_observer = self.p2p_transport.as_ref().and_then(|transport| {
            if backend != "oss" {
                return None;
            }
            let transport = Arc::clone(transport);
            let keys = Arc::clone(&prepared_layer_keys);
            let tasks = Arc::clone(&prepared_layer_tasks);
            let concurrency = Arc::clone(&prepared_layer_concurrency);
            Some(Arc::new(move |layer: PreparedLayerDescriptor| {
                let artifact = SnapshotP2pArtifact::content_addressed_overlaybd_layer(
                    layer.path,
                    layer.digest,
                    layer.size,
                );
                if !keys.lock().unwrap().insert(artifact.key.clone()) {
                    return;
                }
                let transport = Arc::clone(&transport);
                let concurrency = Arc::clone(&concurrency);
                let task = tokio::spawn(async move {
                    let _permit = concurrency.acquire_owned().await.ok()?;
                    match artifact.prepare(&transport).await {
                        Ok(Some(prepared)) => Some((artifact, prepared)),
                        Ok(None) => None,
                        Err(error) => {
                            warn!(key = %artifact.key, error = %error, "final snapshot layer P2P preparation failed; retrying after commit");
                            None
                        }
                    }
                });
                tasks.lock().unwrap().push(task);
            }) as PreparedLayerObserver)
        });
        let prepare = async {
            if backend != "oss" {
                return Vec::new();
            }
            let Some(transport) = self.p2p_transport.as_ref() else {
                return Vec::new();
            };
            let started = Instant::now();
            let prepared = stream::iter(prepare_candidates)
                .map(|artifact| async move {
                    match artifact.prepare(transport).await {
                        Ok(Some(prepared)) => Some((artifact, prepared)),
                        Ok(None) => None,
                        Err(error) => {
                            warn!(key = %artifact.key, error = %error, "snapshot P2P preparation failed; retrying after commit");
                            None
                        }
                    }
                })
                .buffer_unordered(SNAPSHOT_P2P_PUBLISH_CONCURRENCY)
                .filter_map(futures::future::ready)
                .collect::<Vec<_>>()
                .await;
            migration_timing::log_stage(
                "snapshot_p2p_prepare",
                started.elapsed(),
                "completed_best_effort",
                source_sandbox_id.as_deref(),
                Some(&snapshot_id),
                Some(backend),
                Some("p2p"),
                None,
            );
            prepared
        };
        let publish_repository = async {
            let repository_started = Instant::now();
            let publication = self
                .repository
                .publish_with_local_layers(
                    metadata,
                    manifest.clone(),
                    recording,
                    prepared_layer_observer,
                )
                .await;
            migration_timing::log_stage(
                "snapshot_repository_publish",
                repository_started.elapsed(),
                if publication.is_ok() { "ok" } else { "error" },
                source_sandbox_id.as_deref(),
                Some(&snapshot_id),
                Some(backend),
                Some(backend),
                None,
            );
            publication
        };
        // Both futures are scoped: captured_snapshot and all preparation guards
        // stay alive through repository commit, failure, and cancellation.
        let (publication, mut prepared) = tokio::join!(publish_repository, prepare);
        let layer_tasks = std::mem::take(&mut *prepared_layer_tasks.lock().unwrap());
        let mut prepared_layers = stream::iter(layer_tasks)
            .filter_map(|task| async move {
                match task.await {
                    Ok(result) => result,
                    Err(error) => {
                        warn!(error = %error, "final snapshot layer P2P preparation task failed; retrying after commit");
                        None
                    }
                }
            })
            .collect::<Vec<_>>()
            .await;
        prepared.append(&mut prepared_layers);
        let publication = publication?;

        if complete_p2p_snapshot() && self.p2p_transport.is_none() {
            return Err(crate::snapshot::RepositoryError::InvalidRequest {
                reason: "complete P2P snapshot requires an enabled P2P transport".into(),
            });
        }

        if self.p2p_transport.is_some() {
            let p2p_started = Instant::now();
            let p2p_result = self
                .publish_p2p_artifacts(&publication, &manifest, prepared, complete_p2p_snapshot())
                .await;
            migration_timing::log_stage(
                "snapshot_p2p_publish",
                p2p_started.elapsed(),
                if p2p_result.is_err() {
                    "error"
                } else if complete_p2p_snapshot() {
                    "ok"
                } else {
                    "completed_best_effort"
                },
                source_sandbox_id.as_deref(),
                Some(&snapshot_id),
                Some(backend),
                Some("p2p"),
                None,
            );
            p2p_result.map_err(|error| {
                crate::snapshot::RepositoryError::backend(
                    "complete snapshot P2P publication",
                    error,
                )
            })?;
        }
        Ok(publication.record)
    }

    /// Best effort normally; complete-mode publications must all succeed.
    #[tracing::instrument(skip(self, publication, manifest, prepared), fields(snapshot_id = %publication.record.id))]
    async fn publish_p2p_artifacts(
        &self,
        publication: &SnapshotPublication,
        manifest: &SandboxSnapshotManifest,
        mut prepared: Vec<(
            SnapshotP2pArtifact,
            Box<dyn crate::p2p::PreparedP2pPublication>,
        )>,
        strict: bool,
    ) -> anyhow::Result<()> {
        let Some(transport) = self.p2p_transport.as_ref() else {
            anyhow::ensure!(
                !strict,
                "complete P2P snapshot requires an enabled P2P transport"
            );
            return Ok(());
        };
        let record = &publication.record;
        let snapshot_id = &record.id;
        let Some(committed) = record.committed.as_ref() else {
            return Ok(());
        };

        // Prepare the manifest and VM state.
        let manifest_bytes = serde_json::to_vec(manifest).expect("manifest should serialize");
        let mut artifacts = vec![
            SnapshotP2pArtifact::fixed(
                snapshot_id,
                SNAPSHOT_ARTIFACT_LAYOUT.vm_state,
                manifest.vm_state.path.clone(),
            ),
            SnapshotP2pArtifact::bytes(
                snapshot_id,
                SNAPSHOT_ARTIFACT_LAYOUT.firecracker_manifest,
                manifest_bytes,
            ),
        ];

        // Uploaded descriptors describe the committed bytes, including compressed
        // and dense-exported layers. Keep their files alive until P2P copies finish.
        artifacts.extend(publication.local_layers.iter().map(|layer| {
            SnapshotP2pArtifact::content_addressed_overlaybd_layer(
                layer.path(),
                layer.digest(),
                layer.size(),
            )
        }));

        // Collect any overlaybd layers referenced by this snapshot's runtime images.
        let rootfs_uuids = managed_layer_uuids(&committed.rootfs_layers);
        let rootfs_digests = committed_layer_digests(&committed.rootfs_layers);
        artifacts.extend(SnapshotP2pArtifact::local_overlaybd_layers(
            &manifest.rootfs.image_config_path,
            &rootfs_digests,
            &rootfs_uuids,
        ));
        let memory_uuids = managed_layer_uuids_from_managed(&committed.memory_layers);
        let memory_digests = committed_memory_layer_digests(&committed.memory_layers);
        artifacts.extend(SnapshotP2pArtifact::local_overlaybd_layers(
            &manifest.memory.image_config_path,
            &memory_digests,
            &memory_uuids,
        ));
        for drive in &manifest.attached_drives {
            let (drive_digests, drive_uuids) = committed
                .attached_drives
                .iter()
                .find_map(|committed_drive| match committed_drive {
                    crate::snapshot::CommittedAttachedDrive::Overlaybd {
                        drive_id, layers, ..
                    } if drive_id == &drive.drive_id => {
                        Some((committed_layer_digests(layers), managed_layer_uuids(layers)))
                    }
                    _ => None,
                })
                .unwrap_or_default();
            artifacts.extend(SnapshotP2pArtifact::local_overlaybd_layers(
                &drive.image_config_path,
                &drive_digests,
                &drive_uuids,
            ));
        }

        // An unchanged local layer may appear in both the uploads and image config.
        let mut keys = HashSet::new();
        artifacts.retain(|artifact| keys.insert(artifact.key.clone()));

        // Retain downloaded/copied files until Copy-mode publications finish.
        // This is a staging area, not a new durable layer store.
        let complete_layers = if strict {
            Some(tempfile::tempdir().context("create complete P2P layer staging directory")?)
        } else {
            None
        };
        let required_layers = if strict {
            committed_managed_layers(
                committed,
                self.repository
                    .p2p_managed_layers_repo_blob_url()
                    .as_deref(),
            )?
        } else {
            Vec::new()
        };
        if overlaybd::read_diagnostics::enabled() {
            for layer in &required_layers {
                overlaybd::read_diagnostics::record(serde_json::json!({
                    "kind": "reference", "snapshot_id": snapshot_id.to_string(),
                    "key": crate::overlaybd::layer_key_from_digest(&layer.digest),
                    "digest": layer.digest, "layer_bytes": layer.size,
                    "role": if committed.memory_layers.iter().any(|memory| memory.digest == layer.digest) {
                        "memory"
                    } else { "disk" },
                }));
            }
        }
        if let Some(staging) = complete_layers.as_ref() {
            let started = Instant::now();
            let mut downloaded_bytes = 0u64;
            let mut local_paths = std::collections::HashMap::new();
            for path in std::iter::once(&manifest.rootfs.image_config_path)
                .chain(std::iter::once(&manifest.memory.image_config_path))
                .chain(
                    manifest
                        .attached_drives
                        .iter()
                        .map(|drive| &drive.image_config_path),
                )
            {
                let config = overlaybd::config::load_image_config(path)?;
                for layer in config.lowers {
                    let candidates = if !layer.file.is_empty() {
                        vec![std::path::PathBuf::from(&layer.file)]
                    } else if !layer.dir.is_empty() {
                        [
                            overlaybd::layer_metadata::COMMIT_FILE_NAME,
                            overlaybd::layer_metadata::SEALED_FILE_NAME,
                        ]
                        .iter()
                        .map(|name| std::path::Path::new(&layer.dir).join(name))
                        .collect()
                    } else {
                        Vec::new()
                    };
                    local_paths.insert(layer.digest, candidates);
                }
            }
            let completion: anyhow::Result<()> = async {
                for (index, layer) in required_layers.iter().cloned().enumerate() {
                    let artifact_key = crate::overlaybd::layer_key_from_digest(&layer.digest);
                    if keys.contains(&artifact_key) {
                        continue;
                    }
                    if transport
                        .lookup(&artifact_key)
                        .await?
                        .is_some_and(|descriptor| descriptor.providers.iter().any(|p| p.is_local()))
                    {
                        continue;
                    }
                    let destination = staging.path().join(format!("layer-{index}"));
                    let mut copied = false;
                    for source in local_paths.get(&layer.digest).into_iter().flatten() {
                        // Copy before validating: GC may reclaim the source and
                        // registration must retain a stable, exact committed file.
                        if tokio::fs::copy(source, &destination).await.is_ok() {
                            let actual = crate::digest::FileDigest::describe(&destination).await?;
                            if actual.sha256 == layer.digest && actual.size == layer.size {
                                copied = true;
                                break;
                            }
                        }
                    }
                    if !copied {
                        self.repository
                            .materialize_p2p_layer(&layer.digest, &destination)
                            .await?;
                        downloaded_bytes += layer.size;
                    }
                    let actual = crate::digest::FileDigest::describe(&destination).await?;
                    anyhow::ensure!(
                        actual.sha256 == layer.digest && actual.size == layer.size,
                        "complete P2P layer integrity mismatch for {}",
                        layer.digest
                    );
                    artifacts.push(SnapshotP2pArtifact::content_addressed_overlaybd_layer(
                        destination,
                        layer.digest,
                        layer.size,
                    ));
                    keys.insert(artifact_key);
                }
                Ok(())
            }
            .boxed()
            .await;
            migration_timing::log_stage(
                "snapshot_p2p_complete_layers",
                started.elapsed(),
                if completion.is_ok() { "ok" } else { "error" },
                None,
                Some(&snapshot_id.to_string()),
                Some("oss"),
                Some("oss"),
                Some(downloaded_bytes),
            );
            completion?;
        }

        // Preserve best-effort publication unless complete mode was requested.
        let mut verify_keys = artifacts
            .iter()
            .map(|artifact| artifact.key.clone())
            .collect::<HashSet<_>>();
        verify_keys.extend(
            required_layers
                .iter()
                .map(|layer| crate::overlaybd::layer_key_from_digest(&layer.digest)),
        );
        let publications = artifacts
            .into_iter()
            .map(|artifact| {
                let ready = prepared
                    .iter()
                    .position(|(candidate, _)| candidate == &artifact)
                    .map(|index| prepared.swap_remove(index).1);
                (artifact, ready)
            })
            .collect::<Vec<_>>();
        // Converted or unused candidates were never advertised.
        drop(prepared);
        let mut pending = futures::stream::FuturesUnordered::new();
        for (artifact, prepared) in publications {
            pending.push(async move {
                info!(snapshot_id = %snapshot_id, key = %artifact.key, "snapshot P2P artifact publication started");
                let result = match prepared {
                    Some(prepared) => prepared.publish().await.map_err(anyhow::Error::from),
                    None => artifact.publish(transport).await,
                };
                if let Err(error) = result {
                    if strict {
                        return Err(error.context(format!("required P2P artifact {}", artifact.key)));
                    }
                    warn!(
                        key = %artifact.key,
                        source = %artifact.source,
                        error = %error,
                        "failed to publish snapshot artifact to P2P"
                    );
                }
                Ok::<(), anyhow::Error>(())
            });
            if pending.len() == SNAPSHOT_P2P_PUBLISH_CONCURRENCY {
                if let Some(result) = pending.next().await {
                    result?;
                }
            }
        }
        while let Some(result) = pending.next().await {
            result?;
        }
        if strict {
            for key in verify_keys {
                let descriptor = transport.lookup(&key).await?;
                anyhow::ensure!(descriptor.is_some_and(|descriptor|
                    descriptor.key == key && descriptor.providers.iter().any(|provider| provider.is_local())),
                    "complete P2P snapshot verification failed: required local artifact {key} is not published (check segment capacity and eviction)");
            }
        }
        Ok(())
    }

    /// Loads a snapshot record by id or alias.
    pub async fn get(
        &self,
        id_or_alias: impl AsRef<str>,
    ) -> anyhow::Result<Option<SnapshotRecord>> {
        self.repository
            .get(id_or_alias.as_ref())
            .await
            .with_context(|| {
                format!(
                    "load committed snapshot '{}' through repository",
                    id_or_alias.as_ref()
                )
            })
    }

    /// Lists snapshot records that match the given filter.
    pub async fn list(&self, filter: SnapshotListFilter) -> anyhow::Result<Vec<SnapshotRecord>> {
        self.repository
            .list(filter)
            .await
            .context("list committed snapshots through repository")
    }

    /// Deletes a snapshot by id or alias.
    ///
    /// Returns `Ok(())` on success. The operation is idempotent:
    /// if the snapshot does not exist, it is still considered success.
    pub async fn delete(&self, id_or_alias: impl AsRef<str>) -> anyhow::Result<()> {
        self.repository
            .delete(id_or_alias.as_ref())
            .await
            .with_context(|| {
                format!(
                    "delete snapshot '{}' through repository",
                    id_or_alias.as_ref()
                )
            })
    }

    /// Resolves an alias to its committed snapshot id.
    pub async fn resolve_committed_alias(&self, alias: &str) -> anyhow::Result<Option<SnapshotId>> {
        self.repository.resolve_alias(alias).await.with_context(|| {
            format!("resolve committed snapshot alias '{alias}' through repository")
        })
    }

    /// Resolves a committed snapshot into node-local runnable artifact paths.
    pub async fn resolve_runnable(
        &self,
        snapshot: SnapshotRecord,
    ) -> anyhow::Result<RunnableSnapshot> {
        self.runtime_resolver
            .resolve(Arc::new(snapshot))
            .await
            .context("resolve committed snapshot into runnable runtime paths")
    }

    /// Loads a committed snapshot and immediately resolves it into runnable state.
    #[tracing::instrument(
        skip(self, id_or_alias),
        fields(snapshot_ref = %id_or_alias.as_ref())
    )]
    pub async fn load_runnable(
        &self,
        id_or_alias: impl AsRef<str>,
    ) -> anyhow::Result<Option<RunnableSnapshot>> {
        let snapshot_ref = id_or_alias.as_ref().to_string();
        let backend = match crate::cfg::ConfigManager::global_config()
            .snapshot
            .repository_backend
        {
            crate::cfg::SnapshotRepositoryBackendKind::PosixFs => "posix_fs",
            crate::cfg::SnapshotRepositoryBackendKind::Oss => "oss",
        };
        let load_started = Instant::now();
        let loaded = self.get(&snapshot_ref).await;
        migration_timing::log_stage(
            "snapshot_record_load",
            load_started.elapsed(),
            if loaded.is_ok() { "ok" } else { "error" },
            None,
            Some(&snapshot_ref),
            Some(backend),
            Some(backend),
            None,
        );
        let Some(snapshot) = loaded? else {
            return Ok(None);
        };
        let snapshot_id = snapshot.id.to_string();
        let source_sandbox_id = match &snapshot.source {
            crate::snapshot::SnapshotSource::Sandbox { source_sandbox_id } => {
                Some(source_sandbox_id.clone())
            }
            crate::snapshot::SnapshotSource::Template { .. } => None,
        };
        let resolve_started = Instant::now();
        let resolved = self.resolve_runnable(snapshot).await;
        migration_timing::log_stage(
            "snapshot_runtime_resolve",
            resolve_started.elapsed(),
            if resolved.is_ok() { "ok" } else { "error" },
            source_sandbox_id.as_deref(),
            Some(&snapshot_id),
            Some(backend),
            None,
            None,
        );
        resolved.map(Some)
    }

    /// Atomically transitions one template build from waiting to building.
    pub async fn try_start_build(
        &self,
        id: &SnapshotId,
    ) -> crate::snapshot::RepositoryResult<SnapshotRecord> {
        self.repository.try_start_build(id).await
    }

    /// Marks one template build as failed.
    pub async fn mark_build_error(
        &self,
        id: &SnapshotId,
        reason: crate::snapshot::TemplateBuildErrorReason,
    ) -> crate::snapshot::RepositoryResult<()> {
        self.repository.mark_build_error(id, reason).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::overlaybd::layer_key_from_digest;
    use crate::p2p::mock::MockTransport;
    use crate::snapshot::mock::write_mock_built_artifacts;
    use crate::snapshot::p2p::fixed_artifact_key;
    use crate::snapshot::repository::backends::{PosixFsBackend, PosixFsBackendConfig};
    use crate::snapshot::{SnapshotAlias, SnapshotId, SnapshotPublishMetadata};
    use std::path::Path;
    use tempfile::TempDir;

    #[test]
    fn complete_layers_include_inherited_memory_and_rootfs_once() {
        let mut committed = crate::snapshot::CommittedSnapshot::mock();
        let a = ManagedLayer {
            digest: "sha256:a".into(),
            size: 10,
            uuid: None,
        };
        let b = ManagedLayer {
            digest: "sha256:b".into(),
            size: 20,
            uuid: None,
        };
        committed.memory_layers = vec![a.clone()];
        committed.rootfs_layers =
            vec![OverlaybdLayerRef::Managed(a), OverlaybdLayerRef::Managed(b)];
        let layers = committed_managed_layers(&committed, None).unwrap();
        assert_eq!(layers.len(), 2);
        assert_eq!(layers.iter().map(|layer| layer.size).sum::<u64>(), 30);
        committed.memory_layers.push(ManagedLayer {
            digest: "sha256:a".into(),
            size: 11,
            uuid: None,
        });
        assert!(committed_managed_layers(&committed, None).is_err());
    }

    #[test]
    fn complete_layers_include_external_oss_but_never_remap_other_sources() {
        let repo = "s3://snapshots/bench/managed-layers";
        let mut committed = crate::snapshot::CommittedSnapshot::mock();
        let external = |digest: &str, url: &str| {
            OverlaybdLayerRef::External(crate::snapshot::ExternalLayer {
                digest: digest.into(),
                size: 42,
                repo_blob_url: url.into(),
            })
        };
        committed.rootfs_layers = vec![
            external("sha256:root-0", repo),
            external("sha256:root-1", "oss://snapshots/bench/managed-layers/"),
            external("sha256:registry", "https://registry.example/v2/image/blobs"),
        ];
        let layers = committed_managed_layers(&committed, Some(repo)).unwrap();
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[0].digest, "sha256:root-0");
        assert_eq!(layers[1].digest, "sha256:root-1");
        assert!(committed_managed_layers(&committed, None).is_err());
        for wrong in [
            "s3://other/bench/managed-layers",
            "s3://snapshots/other/managed-layers",
            "s3://snapshots/bench/managed-layers-suffix",
        ] {
            committed.rootfs_layers = vec![external("sha256:wrong", wrong)];
            assert!(committed_managed_layers(&committed, Some(repo)).is_err());
        }
    }

    #[tokio::test]
    async fn complete_publication_materializes_inherited_dir_layer_without_repository_read() {
        let workspace = TempDir::new().unwrap();
        let mut manager = test_manager(workspace.path());
        let transport = Arc::new(MockTransport::default());
        transport
            .retain_published_descriptors
            .store(true, std::sync::atomic::Ordering::Relaxed);
        manager.p2p_transport = Some(transport.clone());
        let (rootfs, _, manifest) =
            write_mock_built_artifacts(&workspace.path().join("artifacts")).unwrap();
        let mut publication = manager
            .repository
            .publish_with_local_layers(
                SnapshotPublishMetadata::mock(),
                manifest.clone(),
                None,
                None,
            )
            .await
            .unwrap();
        let descriptor = crate::digest::FileDigest::describe(&rootfs).await.unwrap();
        let directory = workspace.path().join("cached-history");
        std::fs::create_dir(&directory).unwrap();
        std::fs::copy(
            &rootfs,
            directory.join(overlaybd::layer_metadata::COMMIT_FILE_NAME),
        )
        .unwrap();
        std::fs::write(&manifest.rootfs.image_config_path, serde_json::to_vec(&serde_json::json!({
            "lowers": [{"digest": descriptor.sha256, "size": descriptor.size, "dir": directory}],
        })).unwrap()).unwrap();
        let mut committed = crate::snapshot::CommittedSnapshot::mock();
        committed
            .rootfs_layers
            .push(OverlaybdLayerRef::Managed(ManagedLayer {
                digest: descriptor.sha256,
                size: descriptor.size,
                uuid: None,
            }));
        publication.record.committed = Some(committed);
        // POSIX has no materialize_p2p_layer implementation: success proves
        // the inherited dir= source was found and validated locally.
        manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), true)
            .await
            .unwrap();
        assert_eq!(
            transport
                .publish_count
                .load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        std::fs::write(
            directory.join(overlaybd::layer_metadata::COMMIT_FILE_NAME),
            b"corrupted!",
        )
        .unwrap();
        transport.descriptors.write().await.clear();
        assert!(manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), true)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn complete_publication_fails_on_missing_history_and_publication_error() {
        let workspace = TempDir::new().unwrap();
        let mut manager = test_manager(workspace.path());
        let transport = Arc::new(MockTransport::default());
        manager.p2p_transport = Some(transport.clone());
        let (_, _, manifest) =
            write_mock_built_artifacts(&workspace.path().join("artifacts")).unwrap();
        let mut publication = manager
            .repository
            .publish_with_local_layers(
                SnapshotPublishMetadata::mock(),
                manifest.clone(),
                None,
                None,
            )
            .await
            .unwrap();
        let mut committed = crate::snapshot::CommittedSnapshot::mock();
        committed.memory_layers.push(ManagedLayer {
            digest: format!("sha256:{}", "a".repeat(64)),
            size: 10,
            uuid: None,
        });
        publication.record.committed = Some(committed);
        let error = manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), true)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("materialization"));
        assert_eq!(
            transport
                .publish_count
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        publication.record.committed = Some(crate::snapshot::CommittedSnapshot::mock());
        // A transport that returns Ok from publish but exposes no descriptor
        // must not let strict snapshot publication report success.
        let error = manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), true)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("verification failed"));
        transport
            .fail_publish
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), true)
            .await
            .is_err());
        // Normal snapshots retain their original best-effort semantics.
        assert!(manager
            .publish_p2p_artifacts(&publication, &manifest, Vec::new(), false)
            .await
            .is_ok());
    }

    fn test_manager(root: &Path) -> SnapshotManager {
        let backend = PosixFsBackend::new(PosixFsBackendConfig {
            root: root.join("repository"),
            cache_root: Some(root.join("runtime-cache")),
            runtime_cache_root: Some(root.join("runtime-cache").join("runtime")),
        })
        .expect("posix backend");
        let (repository, runtime_resolver) = backend.into_parts();
        SnapshotManager::from_parts(repository, runtime_resolver, None)
    }

    async fn seed_built_snapshot(manager: &SnapshotManager, snapshot_id: SnapshotId, alias: &str) {
        let workspace = TempDir::new().expect("tempdir should exist");
        let (_, _, manifest) =
            write_mock_built_artifacts(workspace.path()).expect("mock artifacts should write");
        let metadata = SnapshotPublishMetadata {
            id: snapshot_id,
            alias: Some(SnapshotAlias::parse(alias).expect("alias should parse")),
            ..SnapshotPublishMetadata::mock()
        };
        manager
            .publish(metadata, manifest, None)
            .await
            .expect("seed publish should work");
    }

    struct PreparedProbe {
        published: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Drop for PreparedProbe {
        fn drop(&mut self) {
            self.dropped
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl crate::p2p::PreparedP2pPublication for PreparedProbe {
        async fn publish(self: Box<Self>) -> crate::p2p::P2pResult<()> {
            self.published
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn prepared_publications_require_committed_matching_sources() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let workspace = TempDir::new().unwrap();
        let mut manager = test_manager(workspace.path());
        manager.p2p_transport = Some(Arc::new(MockTransport::default()));
        let (_, _, manifest) =
            write_mock_built_artifacts(&workspace.path().join("artifacts")).unwrap();
        let publication = manager
            .repository
            .publish_with_local_layers(
                SnapshotPublishMetadata::mock(),
                manifest.clone(),
                None,
                None,
            )
            .await
            .unwrap();
        let matching = SnapshotP2pArtifact::fixed(
            &publication.record.id,
            SNAPSHOT_ARTIFACT_LAYOUT.vm_state,
            manifest.vm_state.path.clone(),
        );
        let changed_source = SnapshotP2pArtifact::fixed(
            &publication.record.id,
            SNAPSHOT_ARTIFACT_LAYOUT.vm_state,
            workspace.path().join("different"),
        );
        let published = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let prepared = [matching, changed_source]
            .into_iter()
            .map(|artifact| {
                (
                    artifact,
                    Box::new(PreparedProbe {
                        published: published.clone(),
                        dropped: dropped.clone(),
                    }) as Box<dyn crate::p2p::PreparedP2pPublication>,
                )
            })
            .collect();
        manager
            .publish_p2p_artifacts(&publication, &manifest, prepared, false)
            .await
            .unwrap();
        assert_eq!(published.load(Ordering::SeqCst), 1);
        assert_eq!(dropped.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn repository_management_methods_delegate_to_committed_store() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let manager = test_manager(tempdir.path());
        let snapshot_id = SnapshotId::generate();
        seed_built_snapshot(&manager, snapshot_id.clone(), "managed").await;

        let resolved = manager
            .resolve_committed_alias("managed")
            .await
            .expect("resolve alias should work");
        assert_eq!(resolved, Some(snapshot_id.clone()));

        let loaded = manager
            .get("managed")
            .await
            .expect("load should work")
            .expect("snapshot should exist");
        assert_eq!(loaded.id, snapshot_id);

        let listed = manager
            .list(crate::snapshot::repository::SnapshotListFilter::matches_all())
            .await
            .expect("list should work");
        assert_eq!(listed.len(), 1);

        manager.delete("managed").await.expect("delete should work");
        assert!(manager
            .get("managed")
            .await
            .expect("load after delete should work")
            .is_none());
    }

    #[tokio::test]
    async fn load_runnable_uses_committed_snapshot_and_runtime_resolution() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let manager = test_manager(tempdir.path());
        let snapshot_id = SnapshotId::generate();
        seed_built_snapshot(&manager, snapshot_id.clone(), "runnable").await;

        let runnable = manager
            .load_runnable("runnable")
            .await
            .expect("load runnable should work")
            .expect("runnable snapshot should exist");

        assert_eq!(runnable.record().id, snapshot_id);
        assert!(runnable.manifest().rootfs.image_config_path.exists());
        assert!(runnable.manifest().vm_state.path.exists());
    }

    #[tokio::test]
    async fn publish_advertises_snapshot_artifacts_to_p2p_after_commit() {
        let tempdir = TempDir::new().expect("tempdir should exist");
        let backend = PosixFsBackend::new(PosixFsBackendConfig {
            root: tempdir.path().join("repository"),
            cache_root: Some(tempdir.path().join("runtime-cache")),
            runtime_cache_root: Some(tempdir.path().join("runtime-cache").join("runtime")),
        })
        .expect("posix backend");
        let (repository, runtime_resolver) = backend.into_parts();
        let p2p = Arc::new(MockTransport::default());
        let manager = SnapshotManager::from_parts(repository, runtime_resolver, Some(p2p.clone()));

        let workspace = TempDir::new().expect("tempdir should exist");
        let (rootfs_lower, _, manifest) =
            write_mock_built_artifacts(workspace.path()).expect("mock artifacts should write");
        let snapshot_id = SnapshotId::generate();
        let metadata = SnapshotPublishMetadata {
            id: snapshot_id.clone(),
            ..SnapshotPublishMetadata::mock()
        };

        manager
            .publish(metadata, manifest, None)
            .await
            .expect("publish should commit");

        let vm_state_key = fixed_artifact_key(&snapshot_id, SNAPSHOT_ARTIFACT_LAYOUT.vm_state);
        let manifest_key =
            fixed_artifact_key(&snapshot_id, SNAPSHOT_ARTIFACT_LAYOUT.firecracker_manifest);
        let rootfs_layer_digest = crate::digest::FileDigest::describe(&rootfs_lower)
            .await
            .expect("describe rootfs lower");
        let rootfs_layer_key = layer_key_from_digest(&rootfs_layer_digest.sha256);

        assert!(p2p
            .lookup(&vm_state_key)
            .await
            .expect("lookup vm state")
            .is_some());
        assert!(p2p
            .lookup(&manifest_key)
            .await
            .expect("lookup manifest")
            .is_some());
        assert!(p2p
            .lookup(&rootfs_layer_key)
            .await
            .expect("lookup rootfs layer")
            .is_some());
    }

    #[tokio::test]
    async fn failed_repository_commit_does_not_publish_to_p2p() {
        let p2p = Arc::new(MockTransport::default());
        let manager = SnapshotManager::from_parts(
            Arc::new(crate::snapshot::mock::MockSnapshotRepository),
            Arc::new(crate::snapshot::mock::MockSnapshotRuntimeResolver),
            Some(p2p.clone()),
        );
        let workspace = TempDir::new().expect("tempdir");
        let (_, _, manifest) = write_mock_built_artifacts(workspace.path()).expect("artifacts");
        manager
            .publish(SnapshotPublishMetadata::mock(), manifest, None)
            .await
            .expect_err("repository rejects publication");
        assert_eq!(
            p2p.publish_count.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn failed_p2p_publication_does_not_undo_repository_commit() {
        let workspace = TempDir::new().expect("tempdir");
        let mut manager = test_manager(workspace.path());
        let p2p = Arc::new(MockTransport::default());
        p2p.fail_publish
            .store(true, std::sync::atomic::Ordering::Relaxed);
        manager.p2p_transport = Some(p2p.clone());
        let (_, _, manifest) =
            write_mock_built_artifacts(&workspace.path().join("artifacts")).expect("artifacts");
        let stored = manager
            .publish(SnapshotPublishMetadata::mock(), manifest, None)
            .await
            .expect("P2P failure must not fail the commit");
        assert!(p2p.publish_count.load(std::sync::atomic::Ordering::Relaxed) > 0);
        let loaded = manager.get(stored.id.to_string()).await.unwrap().unwrap();
        assert_eq!(loaded.id, stored.id);
        assert!(loaded.committed.is_some());
    }
}
