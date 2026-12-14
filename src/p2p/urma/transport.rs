//! URMA P2P transport backend implementing [`P2pTransport`].
//!
//! RM/CTP transport over a bonding UB device:
//!
//! - `publish`: artifact bytes are held in memory and registered as a URMA
//!   segment; the advertised locator encodes (EID, serve jetty, UBVA, key,
//!   length).
//! - `fetch*`: resolve the backend locator, import the remote CTP serve
//!   jetty and pull the byte range with one-sided READs (RM)
//!   through a registered local bounce buffer.
//! - `lookup`: local publications only. Remote catalog queries over URMA
//!   SEND/RECV are a follow-up (M2); until then descriptors must reach
//!   consumers via provider hints or scheduler metadata.
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, info, instrument, trace, warn, Instrument};

use super::bounce_pool::BounceBufferPool;
use super::catalog::{jetty_descriptor_address, CatalogServer, RemoteCatalog, UrmaCatalog};
use super::context::UrmaContext;
use super::ctp::PeerConnectionManager;
use super::ops::UrmaOps;
use super::rm::RmReader;
use super::segment::{RemoteSegmentCache, SegmentRegistry, UrmaLocator, URMA_LOCATOR_PREFIX};
use super::timing::StageTimer;
use super::URMA_BACKEND_ID;
use crate::p2p::config::ResolvedP2pConfig;
use crate::p2p::discovery::P2pPeerDiscovery;
use crate::p2p::error::{Error, Result};
use crate::p2p::transport::{P2pTransport, PreparedP2pPublication};
use crate::p2p::types::{
    P2pArtifactDescriptor, P2pArtifactKey, P2pArtifactProvider, P2pArtifactProviderHint,
    P2pEndpoint, P2pFetchOptions, P2pPeer, P2pPublishMode, P2pPublishRequest, P2pPublishSource,
};
use crate::p2p::P2pByteStream;

/// Channel capacity for streamed fetch windows.
const STREAM_CHANNEL_CAPACITY: usize = 4;

/// A published artifact's retained bytes (kept alive because the URMA
/// segment points into this memory).
enum LocalArtifact {
    /// Zero-copy reference publish: the file stays on disk and the URMA
    /// segment points into a private read-only `mmap` of it (M3). `map` is
    /// `None` on platforms without `mmap` (fallback keeps bytes in memory
    /// via `InMemory` instead, so this variant always owns a live map).
    Reference {
        path: std::path::PathBuf,
        map: file_map::FileMap,
        metadata: serde_json::Value,
    },
    /// In-memory publish with a 4K-aligned allocation: URMA `register_seg`
    /// requires the base address to be page-aligned (4K). Standard
    /// `Vec<u8>`/`Bytes` allocations are not guaranteed to be 4K-aligned,
    /// so we copy the bytes into a dedicated aligned buffer.
    InMemory {
        buf: aligned_buf::AlignedBuf,
        metadata: serde_json::Value,
    },
}

impl LocalArtifact {
    /// Publish-time descriptor metadata advertised through the catalog so
    /// remote pullers can parse `LayerMetadata` from the descriptor.
    fn metadata(&self) -> &serde_json::Value {
        match self {
            LocalArtifact::Reference { metadata, .. }
            | LocalArtifact::InMemory { metadata, .. } => metadata,
        }
    }
}

// Fields drop in declaration order: unregister before unmapping the file.
struct PreparedUrmaPublication {
    segment: super::segment::PreparedSegment,
    artifact: LocalArtifact,
    key: String,
    registry: Arc<SegmentRegistry>,
    local_artifacts: Arc<Mutex<HashMap<String, LocalArtifact>>>,
    discovery: Arc<dyn P2pPeerDiscovery>,
}

#[async_trait]
impl PreparedP2pPublication for PreparedUrmaPublication {
    async fn publish(self: Box<Self>) -> Result<()> {
        let Self {
            segment,
            artifact,
            key,
            registry,
            local_artifacts,
            discovery,
        } = *self;
        // Keep an existing publication's backing memory and segment together.
        // A duplicate is already available; discard only our private preparation.
        {
            let mut artifacts = local_artifacts.lock().unwrap();
            if artifacts.contains_key(&key) && registry.locator(&key).is_some() {
                drop(segment);
                drop(artifact);
            } else {
                registry.activate(segment);
                artifacts.insert(key.clone(), artifact);
            }
        }
        let timer = StageTimer::start(&key, "publish_discovery_record");
        if let Err(err) = discovery.record_key(&key).await {
            warn!(error = %err, "urma: failed to record artifact in discovery");
        } else {
            timer.finish();
        }
        Ok(())
    }
}

/// Read-only `mmap` of a published file (zero-copy publish source).
mod file_map {
    use std::path::Path;

    use crate::p2p::error::{Error, Result};

    pub struct FileMap {
        pub addr: usize,
        pub len: usize,
    }

    impl FileMap {
        /// Private read-only mapping; the mapping stays valid after the fd
        /// is closed. Empty files map to a null address without touching
        /// the mmap syscall.
        pub fn map(path: &Path) -> Result<FileMap> {
            #[cfg(unix)]
            {
                use std::os::unix::io::AsRawFd;
                let file = std::fs::File::open(path)
                    .map_err(|e| Error::internal_message("open publish source", e))?;
                let len = file
                    .metadata()
                    .map_err(|e| Error::internal_message("stat publish source", e))?
                    .len() as usize;
                if len == 0 {
                    return Ok(FileMap { addr: 0, len: 0 });
                }
                let ptr = unsafe {
                    libc::mmap(
                        std::ptr::null_mut(),
                        len,
                        libc::PROT_READ,
                        libc::MAP_PRIVATE,
                        file.as_raw_fd(),
                        0,
                    )
                };
                if ptr == libc::MAP_FAILED {
                    return Err(Error::internal_message(
                        "mmap publish source",
                        std::io::Error::last_os_error(),
                    ));
                }
                Ok(FileMap {
                    addr: ptr as usize,
                    len,
                })
            }
            #[cfg(not(unix))]
            {
                let _ = path;
                Err(Error::Internal(anyhow::anyhow!(
                    "reference publish requires mmap (unix)"
                )))
            }
        }

        /// Copy `[offset, offset+len)` out of the mapping. `len == None`
        /// means "to the end".
        pub fn slice(&self, offset: u64, len: Option<usize>) -> Result<bytes::Bytes> {
            if self.len == 0 {
                return Ok(bytes::Bytes::new());
            }
            let start = offset as usize;
            if start > self.len {
                return Err(Error::InvalidDescriptor {
                    reason: "range out of bounds for local artifact".to_string(),
                });
            }
            let end = match len {
                Some(n) => start
                    .checked_add(n)
                    .filter(|e| *e <= self.len)
                    .ok_or_else(|| Error::InvalidDescriptor {
                        reason: "range out of bounds for local artifact".to_string(),
                    })?,
                None => self.len,
            };
            Ok(unsafe {
                bytes::Bytes::copy_from_slice(std::slice::from_raw_parts(
                    (self.addr + start) as *const u8,
                    end - start,
                ))
            })
        }
    }

    impl Drop for FileMap {
        fn drop(&mut self) {
            if self.len > 0 {
                #[cfg(unix)]
                unsafe {
                    libc::munmap(self.addr as *mut libc::c_void, self.len)
                };
                #[cfg(not(unix))]
                unreachable!("FileMap with len > 0 only exists on unix");
            }
        }
    }

    // The mapping is read-only and never mutated across its lifetime.
    unsafe impl Send for FileMap {}
    unsafe impl Sync for FileMap {}
}

/// 4K-aligned owned byte buffer. URMA `register_seg` requires the base
/// address to be 4K page-aligned; standard `Vec<u8>` / `Bytes` do not
/// guarantee this, so we copy the data into a dedicated aligned allocation.
mod aligned_buf {
    pub struct AlignedBuf {
        ptr: *mut u8,
        layout: std::alloc::Layout,
        len: usize,
    }

    impl AlignedBuf {
        pub fn new(data: &[u8]) -> Self {
            let len = data.len();
            let alloc_size = ((len + 4095) / 4096) * 4096;
            let layout = std::alloc::Layout::from_size_align(alloc_size.max(1), 4096).unwrap();
            let ptr = unsafe { std::alloc::alloc(layout) };
            if ptr.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), ptr, len);
            }
            Self { ptr, layout, len }
        }

        pub fn addr(&self) -> usize {
            self.ptr as usize
        }

        pub fn len(&self) -> usize {
            self.len
        }

        /// Copy `[offset, offset+len)` out of the buffer. `len == None`
        /// means "to the end".
        pub fn slice(&self, offset: usize, len: Option<usize>) -> bytes::Bytes {
            if self.len == 0 {
                return bytes::Bytes::new();
            }
            let start = offset.min(self.len);
            let end = match len {
                Some(n) => (start + n).min(self.len),
                None => self.len,
            };
            if start >= end {
                return bytes::Bytes::new();
            }
            unsafe {
                bytes::Bytes::copy_from_slice(std::slice::from_raw_parts(
                    self.ptr.add(start),
                    end - start,
                ))
            }
        }
    }

    impl Drop for AlignedBuf {
        fn drop(&mut self) {
            unsafe {
                std::alloc::dealloc(self.ptr, self.layout);
            }
        }
    }

    unsafe impl Send for AlignedBuf {}
    unsafe impl Sync for AlignedBuf {}
}

pub struct UrmaP2pTransport {
    node_id: String,
    peer_discovery: Arc<dyn P2pPeerDiscovery>,
    context: Arc<UrmaContext>,
    connections: Arc<PeerConnectionManager>,
    registry: Arc<SegmentRegistry>,
    remote_cache: Arc<RemoteSegmentCache>,
    reader: Arc<RmReader>,
    bounce_pool: Arc<BounceBufferPool>,
    catalog: Arc<dyn RemoteCatalog>,
    /// Catalog server task; aborted on shutdown.
    catalog_server: Mutex<Option<tokio::task::JoinHandle<()>>>,
    local_endpoint: P2pEndpoint,
    local_artifacts: Arc<Mutex<HashMap<String, LocalArtifact>>>,
    fetch_timeout: Duration,
}

impl UrmaP2pTransport {
    #[cfg(feature = "p2p-urma")]
    pub fn new(
        config: &ResolvedP2pConfig,
        node_id: String,
        peer_discovery: Arc<dyn P2pPeerDiscovery>,
    ) -> Result<Self> {
        Self::with_ops(
            Arc::new(super::ops::RealUrmaOps::new()),
            config,
            node_id,
            peer_discovery,
        )
    }

    fn with_ops(
        ops: Arc<dyn UrmaOps>,
        config: &ResolvedP2pConfig,
        node_id: String,
        peer_discovery: Arc<dyn P2pPeerDiscovery>,
    ) -> Result<Self> {
        let settings = config.urma.clone();
        let context = Arc::new(UrmaContext::new(ops, &settings)?);

        // Serve jetty: remote consumers import this jetty (RM, connectionless)
        // before issuing one-sided READs against published segments. The same
        // jetty also serves catalog SEND/RECV requests (M2).
        let (serve_jetty, serve_jetty_descriptor) = context.create_jetty()?;

        let registry = Arc::new(SegmentRegistry::new(
            context.clone(),
            serve_jetty_descriptor.clone(),
            settings.max_segments,
        ));

        let connections = Arc::new(PeerConnectionManager::new(
            context.clone(),
            settings.connect_timeout,
            settings.idle_connection_ttl,
        ));
        let remote_cache = Arc::new(RemoteSegmentCache::with_limit(
            settings.max_imported_segments,
        ));
        let reader = Arc::new(RmReader::new(
            context.clone(),
            connections.clone(),
            remote_cache.clone(),
            settings.read_chunk_bytes,
        ));
        let bounce_pool_started = Instant::now();
        let bounce_pool = BounceBufferPool::new(
            context.clone(),
            settings.bounce_pool_size,
            settings.read_chunk_bytes,
        )?;
        info!(
            buffers = settings.bounce_pool_size,
            buffer_bytes = settings.read_chunk_bytes,
            duration_ms = bounce_pool_started.elapsed().as_secs_f64() * 1000.0,
            "urma bounce buffer pool registered"
        );

        let local_endpoint = P2pEndpoint {
            backend: URMA_BACKEND_ID.to_string(),
            address: jetty_descriptor_address(&serve_jetty_descriptor),
        };

        // Catalog server: resolve remote queries against the local registry.
        // Published descriptor metadata is served from `local_artifacts` so
        // remote pullers can parse `LayerMetadata` from the descriptor.
        let local_artifacts: Arc<Mutex<HashMap<String, LocalArtifact>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let resolve_registry = registry.clone();
        let resolve_node_id = node_id.clone();
        let resolve_endpoint = local_endpoint.clone();
        let resolve_artifacts = local_artifacts.clone();
        let resolve = Arc::new(move |key: &str| {
            resolve_registry.locator(key).map(|locator| {
                let metadata = resolve_artifacts
                    .lock()
                    .unwrap()
                    .get(key)
                    .map(|artifact| artifact.metadata().clone())
                    .unwrap_or(serde_json::Value::Null);
                P2pArtifactDescriptor {
                    key: key.to_string(),
                    providers: vec![P2pArtifactProvider::Peer(P2pPeer {
                        node_id: resolve_node_id.clone(),
                        endpoint: resolve_endpoint.clone(),
                    })],
                    backend_locator: Some(locator.encode()),
                    metadata,
                }
            })
        });
        let catalog_server = CatalogServer::spawn(context.clone(), serve_jetty, resolve);

        // Catalog client: SEND/RECV over imported CTP jetties.
        let catalog = Arc::new(UrmaCatalog::new(
            context.clone(),
            connections.clone(),
            config.lookup_timeout,
        )?);

        info!(
            node_id = %node_id,
            endpoint = %local_endpoint.address,
            bounce_pool_size = settings.bounce_pool_size,
            bounce_buffer_bytes = settings.read_chunk_bytes,
            "urma artifact transport started"
        );

        Ok(Self {
            node_id,
            peer_discovery,
            context,
            connections,
            registry,
            remote_cache,
            reader,
            bounce_pool,
            catalog,
            catalog_server: Mutex::new(Some(catalog_server)),
            local_endpoint,
            local_artifacts,
            fetch_timeout: config.fetch_timeout,
        })
    }

    fn local_descriptor(&self, key: &P2pArtifactKey) -> Option<P2pArtifactDescriptor> {
        let locator = self.registry.locator(key)?;
        let metadata = self
            .local_artifacts
            .lock()
            .unwrap()
            .get(key.as_str())
            .map(|artifact| artifact.metadata().clone())
            .unwrap_or(serde_json::Value::Null);
        Some(P2pArtifactDescriptor {
            key: key.clone(),
            providers: vec![
                P2pArtifactProvider::Local,
                P2pArtifactProvider::Peer(P2pPeer {
                    node_id: self.node_id.clone(),
                    endpoint: self.local_endpoint.clone(),
                }),
            ],
            backend_locator: Some(locator.encode()),
            metadata,
        })
    }

    fn locator_from_descriptor(&self, descriptor: &P2pArtifactDescriptor) -> Result<UrmaLocator> {
        let raw =
            descriptor
                .backend_locator
                .as_deref()
                .ok_or_else(|| Error::InvalidDescriptor {
                    reason: "missing urma backend locator".to_string(),
                })?;
        UrmaLocator::decode(raw).ok_or_else(|| Error::InvalidDescriptor {
            reason: format!("malformed urma backend locator: {raw}"),
        })
    }

    /// Serve a byte range from a locally published artifact (in-memory or
    /// mmap'd reference) without going through the fabric. `None` = not
    /// published locally.
    fn local_slice(&self, key: &str, offset: u64, len: Option<usize>) -> Result<Option<Bytes>> {
        let artifacts = self.local_artifacts.lock().unwrap();
        match artifacts.get(key) {
            Some(LocalArtifact::InMemory { buf, .. }) => {
                let start = offset as usize;
                if start > buf.len() {
                    return Err(Error::InvalidDescriptor {
                        reason: "range out of bounds for local artifact".to_string(),
                    });
                }
                let end = match len {
                    Some(n) => start
                        .checked_add(n)
                        .filter(|e| *e <= buf.len())
                        .ok_or_else(|| Error::InvalidDescriptor {
                            reason: "range out of bounds for local artifact".to_string(),
                        })?,
                    None => buf.len(),
                };
                Ok(Some(buf.slice(start, Some(end - start))))
            }
            Some(LocalArtifact::Reference { map, .. }) => Ok(Some(map.slice(offset, len)?)),
            None => Ok(None),
        }
    }

    /// Stream `[offset, offset+len)` of the remote segment described by
    /// `locator` as a sequence of chunks backed by a pre-registered buffer.
    fn remote_chunk_stream(
        &self,
        key: &str,
        locator: UrmaLocator,
        offset: u64,
        len: u64,
    ) -> P2pByteStream {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes>>(STREAM_CHANNEL_CAPACITY);
        let reader = self.reader.clone();
        let bounce_pool = self.bounce_pool.clone();
        let fetch_timeout = self.fetch_timeout;
        let key = key.to_owned();
        let scheduled = Instant::now();
        let stream_span = tracing::info_span!("urma_stream", key = %key);
        let stream = async move {
            trace!(
                key,
                offset,
                bytes = len,
                duration_ms = scheduled.elapsed().as_secs_f64() * 1000.0,
                stage = "stream_spawn_wait",
                "urma stage timing"
            );
            let stream_timer = StageTimer::start(&key, "stream_total");
            if len == 0 {
                stream_timer.finish();
                return;
            }
            let stream_start = Instant::now();
            let mut streamed: u64 = 0;
            let mut status: &'static str = "ok";
            let record_stream = |status: &'static str, streamed: u64, started: Instant| {
                let duration = started.elapsed();
                crate::p2p::obs::record_stream(
                    URMA_BACKEND_ID,
                    status,
                    streamed,
                    duration.as_secs_f64(),
                );
                trace!(
                    bytes = streamed,
                    elapsed_ms = duration.as_millis() as u64,
                    mbps = if duration.as_secs_f64() > 0.0 {
                        streamed as f64 / duration.as_secs_f64() / (1024.0 * 1024.0)
                    } else {
                        0.0
                    },
                    status,
                    "urma data stream finished"
                );
            };
            let prepare_timer = StageTimer::start(&key, "bounce_pool_lease");
            let lease = match bounce_pool.lease().await {
                Ok(lease) => lease,
                Err(err) => {
                    record_stream("error", streamed, stream_start);
                    let _ = tx.send(Err(err)).await;
                    return;
                }
            };
            prepare_timer.finish();
            let window = len.min(bounce_pool.buffer_len());
            let bounce_addr = lease.addr();
            let registered = lease.registered();
            let mut remaining = len;
            let mut pos = offset;
            while remaining > 0 {
                let chunk_len = remaining.min(window);
                let read_start = Instant::now();
                let acquisition = crate::p2p::acquire::AcquisitionTimer::start();
                let read_timer = StageTimer::start(&key, "read_window");
                trace!(
                    key,
                    offset = pos,
                    bytes = chunk_len,
                    remote_va = locator.va,
                    "urma read window started"
                );
                if let Err(err) = reader
                    .read_range(
                        &locator,
                        pos,
                        chunk_len,
                        registered.tseg,
                        registered.local_va,
                        fetch_timeout,
                    )
                    .await
                {
                    crate::p2p::acquire::record(
                        URMA_BACKEND_ID,
                        &key,
                        "read_window",
                        acquisition.finish(),
                        false,
                        None,
                        "read_completed",
                    );
                    status = "error";
                    record_stream(status, streamed, stream_start);
                    let _ = tx.send(Err(err)).await;
                    break;
                }
                let acquisition = acquisition.finish();
                read_timer.finish();
                crate::p2p::acquire::record(
                    URMA_BACKEND_ID,
                    &key,
                    "read_window",
                    acquisition,
                    true,
                    Some(chunk_len),
                    "read_completed",
                );
                crate::p2p::obs::record_read_window(
                    URMA_BACKEND_ID,
                    chunk_len,
                    read_start.elapsed().as_secs_f64(),
                );
                let read_elapsed = read_start.elapsed();
                trace!(
                    bytes = chunk_len,
                    elapsed_ms = read_elapsed.as_millis() as u64,
                    mbps = if read_elapsed.as_secs_f64() > 0.0 {
                        chunk_len as f64 / read_elapsed.as_secs_f64() / (1024.0 * 1024.0)
                    } else {
                        0.0
                    },
                    "urma read window done"
                );
                streamed += chunk_len;
                let end = chunk_len as usize;
                let bounce_slice =
                    unsafe { std::slice::from_raw_parts(bounce_addr as *const u8, end) };
                let delivery_timer = StageTimer::start(&key, "stream_copy_deliver");
                if tx
                    .send(Ok(Bytes::copy_from_slice(bounce_slice)))
                    .await
                    .is_err()
                {
                    status = "dropped"; // consumer dropped the stream
                    record_stream(status, streamed, stream_start);
                    break;
                }
                delivery_timer.finish();
                pos += chunk_len;
                remaining -= chunk_len;
            }
            if status == "ok" {
                record_stream(status, streamed, stream_start);
            }
            let cleanup_timer = StageTimer::start(&key, "bounce_pool_release");
            drop(lease);
            cleanup_timer.finish();
            if status == "ok" {
                stream_timer.finish();
            }
        };
        tokio::spawn(stream.instrument(stream_span));
        Box::pin(ReceiverStream::new(rx))
    }
    async fn fetch_inner(
        &self,
        descriptor: &P2pArtifactDescriptor,
        destination: &Path,
    ) -> Result<u64> {
        if let Some(bytes) = self.local_slice(&descriptor.key, 0, None)? {
            if let Some(parent) = destination.parent() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .map_err(|e| Error::internal_message("create fetch destination dir", e))?;
            }
            tokio::fs::write(destination, &bytes)
                .await
                .map_err(|e| Error::internal_message("export local urma artifact", e))?;
            return Ok(bytes.len() as u64);
        }

        let locator = self.locator_from_descriptor(descriptor)?;
        let total_len = locator.len;
        let file_timer = StageTimer::start(&descriptor.key, "fetch_file_create");
        if let Some(parent) = destination.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| Error::internal_message("create fetch destination dir", e))?;
        }
        let mut file = tokio::fs::File::create(destination)
            .await
            .map_err(|e| Error::internal_message("create fetch destination file", e))?;
        file_timer.finish();
        use tokio::io::AsyncWriteExt;
        let mut total = 0u64;
        let mut stream = self.remote_chunk_stream(&descriptor.key, locator, 0, total_len);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            let write_timer = StageTimer::start(&descriptor.key, "fetch_file_write");
            file.write_all(&chunk)
                .await
                .map_err(|e| Error::internal_message("write fetched chunk", e))?;
            write_timer.finish();
            total += chunk.len() as u64;
        }
        let flush_timer = StageTimer::start(&descriptor.key, "fetch_file_flush");
        file.flush()
            .await
            .map_err(|e| Error::internal_message("flush fetched artifact", e))?;
        flush_timer.finish();
        debug!(size = total, "fetched artifact via urma one-sided reads");
        Ok(total)
    }

    async fn fetch_bytes_inner(&self, descriptor: &P2pArtifactDescriptor) -> Result<Bytes> {
        if let Some(bytes) = self.local_slice(&descriptor.key, 0, None)? {
            return Ok(bytes);
        }

        let locator = self.locator_from_descriptor(descriptor)?;
        let total_len = locator.len;
        let mut collected =
            Vec::with_capacity(total_len.min(self.bounce_pool.buffer_len()) as usize);
        let mut stream = self.remote_chunk_stream(&descriptor.key, locator, 0, total_len);
        while let Some(chunk) = stream.next().await {
            collected.extend_from_slice(&chunk?);
        }
        Ok(Bytes::from(collected))
    }

    async fn fetch_byte_range_inner(
        &self,
        descriptor: &P2pArtifactDescriptor,
        offset: u64,
        len: usize,
    ) -> Result<P2pByteStream> {
        if let Some(bytes) = self.local_slice(&descriptor.key, offset, Some(len))? {
            return Ok(Box::pin(futures::stream::once(async move { Ok(bytes) })));
        }

        let locator = self.locator_from_descriptor(descriptor)?;
        Ok(self.remote_chunk_stream(&descriptor.key, locator, offset, len as u64))
    }

    async fn lookup_with_hints_inner(
        &self,
        key: &P2pArtifactKey,
        hints: &[P2pArtifactProviderHint],
    ) -> Result<Option<P2pArtifactDescriptor>> {
        if let Some(descriptor) = self.local_descriptor(key) {
            debug!("urma lookup found local descriptor");
            return Ok(Some(descriptor));
        }

        // M2: query peer catalogs over URMA SEND/RECV. Hints are
        // prioritized ahead of discovery results by `peers_with_hints`.
        let discovery_timer = StageTimer::start(key, "peer_discovery");
        let peers = match self.peer_discovery.peers_with_hints(hints).await {
            Ok(peers) => {
                discovery_timer.finish();
                peers
            }
            Err(err) => {
                drop(discovery_timer);
                warn!(error = %err, "urma: peer discovery failed during lookup");
                Vec::new()
            }
        };
        for peer in peers
            .iter()
            .filter(|p| p.endpoint.backend == URMA_BACKEND_ID)
        {
            // Retry up to 3 times with 300ms intervals to cover the URMA SEND
            // cold-start window (~1s) where the first SEND after import_jetty
            // is silently dropped by the UB hardware.  The hardware-level
            // rnr_retry (7) does not help here because only the subsequent
            // SEND is dropped.
            let mut last_err = None;
            for attempt in 0..3u32 {
                info!(key, peer = %peer.node_id, attempt, "urma catalog attempt started");
                match self.catalog.query(peer, key).await {
                    Ok(Some(descriptor)) => {
                        debug!(
                            peer = %peer.node_id,
                            attempt,
                            "urma lookup found remote descriptor"
                        );
                        return Ok(Some(descriptor));
                    }
                    Ok(None) => break, // peer confirmed absence; no point retrying
                    Err(err) => {
                        warn!(key, peer = %peer.node_id, attempt, error = %err, "urma catalog attempt failed");
                        last_err = Some(err);
                        if attempt < 2 {
                            let retry_timer = StageTimer::start(key, "catalog_retry_wait");
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            retry_timer.finish();
                        }
                    }
                }
            }
            if let Some(err) = last_err {
                warn!(
                    peer = %peer.node_id,
                    error = %err,
                    "urma: catalog query failed after 3 retries"
                );
            }
        }
        Ok(None)
    }
}

#[async_trait]
impl P2pTransport for UrmaP2pTransport {
    #[instrument(skip(self, hints), fields(key = %key))]
    async fn lookup_with_hints(
        &self,
        key: &P2pArtifactKey,
        hints: &[P2pArtifactProviderHint],
    ) -> Result<Option<P2pArtifactDescriptor>> {
        let timer = crate::p2p::obs::OpTimer::start(URMA_BACKEND_ID, crate::p2p::obs::OP_LOOKUP);
        let stage_timer = StageTimer::start(key, "lookup_total");
        let result = self.lookup_with_hints_inner(key, hints).await;
        if result.is_ok() {
            stage_timer.finish();
        }
        if result.is_ok() {
            timer.succeed();
        }
        result
    }

    #[instrument(skip(self, descriptor), fields(key = %descriptor.key, destination = %destination.display()))]
    async fn fetch_with_options(
        &self,
        descriptor: &P2pArtifactDescriptor,
        destination: &Path,
        _options: P2pFetchOptions,
    ) -> Result<u64> {
        let timer = crate::p2p::obs::OpTimer::start(URMA_BACKEND_ID, crate::p2p::obs::OP_FETCH);
        let stage_timer = StageTimer::start(&descriptor.key, "fetch_file_total");
        let result = self.fetch_inner(descriptor, destination).await;
        if result.is_ok() {
            stage_timer.finish();
        }
        if let Ok(size) = &result {
            timer.succeed();
            crate::p2p::obs::record_fetch_bytes(URMA_BACKEND_ID, *size);
        }
        result
    }

    #[instrument(skip(self, descriptor), fields(key = %descriptor.key))]
    async fn fetch_bytes_with_options(
        &self,
        descriptor: &P2pArtifactDescriptor,
        _options: P2pFetchOptions,
    ) -> Result<Bytes> {
        let timer =
            crate::p2p::obs::OpTimer::start(URMA_BACKEND_ID, crate::p2p::obs::OP_FETCH_BYTES);
        let stage_timer = StageTimer::start(&descriptor.key, "fetch_bytes_total");
        let result = self.fetch_bytes_inner(descriptor).await;
        if result.is_ok() {
            stage_timer.finish();
        }
        if let Ok(bytes) = &result {
            timer.succeed();
            crate::p2p::obs::record_fetch_bytes(URMA_BACKEND_ID, bytes.len() as u64);
        }
        result
    }

    #[instrument(skip(self, descriptor), fields(key = %descriptor.key, offset, len))]
    async fn fetch_byte_range(
        &self,
        descriptor: &P2pArtifactDescriptor,
        offset: u64,
        len: usize,
    ) -> Result<P2pByteStream> {
        // M4: the sample covers lookup-to-first-chunk setup; streamed bytes
        // are attributed through the fetch byte counters when consumers
        // drain via fetch/fetch_bytes.
        let timer =
            crate::p2p::obs::OpTimer::start(URMA_BACKEND_ID, crate::p2p::obs::OP_FETCH_RANGE);
        let result = self.fetch_byte_range_inner(descriptor, offset, len).await;
        if result.is_ok() {
            timer.succeed();
        }
        result
    }

    async fn prepare_publish(
        &self,
        request: &P2pPublishRequest,
    ) -> Result<Option<Box<dyn PreparedP2pPublication>>> {
        let P2pPublishSource::Path(path) = &request.source else {
            return Ok(None);
        };
        if self.registry.locator(&request.key).is_some()
            && self
                .local_artifacts
                .lock()
                .unwrap()
                .contains_key(&request.key)
        {
            return Ok(None);
        }
        let path = path.clone();
        let key = request.key.clone();
        let metadata = request.metadata.clone();
        let registry = self.registry.clone();
        let local_artifacts = self.local_artifacts.clone();
        let discovery = self.peer_discovery.clone();
        // register_seg is synchronous and can take hundreds of milliseconds.
        // Keep it off the executor so repository uploads continue concurrently.
        tokio::task::spawn_blocking(move || {
            let map = file_map::FileMap::map(&path)?;
            let timer = StageTimer::start(&key, "prepare_register_segment");
            let segment = registry.prepare(&key, map.addr, map.len as u64)?;
            timer.finish();
            Ok(Some(Box::new(PreparedUrmaPublication {
                segment,
                artifact: LocalArtifact::Reference {
                    path,
                    map,
                    metadata,
                },
                key,
                registry,
                local_artifacts,
                discovery,
            }) as Box<dyn PreparedP2pPublication>))
        })
        .await
        .map_err(|err| Error::internal_message("prepare URMA publication task", err))?
    }

    #[instrument(skip(self, request), fields(key = %request.key, source = %request.source))]
    async fn publish(&self, request: &P2pPublishRequest) -> Result<()> {
        let publish_timer = StageTimer::start(&request.key, "publish_total");
        info!(key = %request.key, "urma publish started");
        // For file-path sources, always try mmap first: mmap returns a
        // page-aligned address, which satisfies URMA `register_seg`'s 4K
        // alignment requirement. This works for both Reference and Copy
        // modes because the source files persist in the image cache.
        if let P2pPublishSource::Path(path) = &request.source {
            let mmap_timer = StageTimer::start(&request.key, "publish_mmap");
            match file_map::FileMap::map(path) {
                Ok(map) => {
                    mmap_timer.finish();
                    info!(key = %request.key, bytes = map.len, "urma publish source mapped");
                    let register_timer =
                        StageTimer::start(&request.key, "publish_register_segment");
                    let locator = self
                        .registry
                        .publish(&request.key, map.addr, map.len as u64)?;
                    register_timer.finish();
                    let insert_timer = StageTimer::start(&request.key, "publish_local_insert");
                    self.local_artifacts.lock().unwrap().insert(
                        request.key.clone(),
                        LocalArtifact::Reference {
                            path: path.clone(),
                            map,
                            metadata: request.metadata.clone(),
                        },
                    );
                    insert_timer.finish();
                    self.record_published(&request.key, &locator).await;
                    publish_timer.finish();
                    return Ok(());
                }
                Err(err) => {
                    drop(mmap_timer);
                    warn!(
                        path = %path.display(),
                        error = %err,
                        "urma transport: mmap publish failed, falling back to in-memory copy"
                    );
                }
            }
        }

        // In-memory fallback: read the bytes (if Path) and copy them into
        // a 4K-aligned buffer so `register_seg` accepts the address.
        let prepare_timer = StageTimer::start(&request.key, "publish_read_align_copy");
        let data = match &request.source {
            P2pPublishSource::Path(path) => tokio::fs::read(path)
                .await
                .map_err(|e| Error::internal_message("read publish source", e))?,
            P2pPublishSource::Bytes(bytes) => bytes.as_ref().to_vec(),
        };
        let buf = aligned_buf::AlignedBuf::new(&data);
        let addr = buf.addr();
        let len = buf.len() as u64;
        prepare_timer.finish();
        info!(key = %request.key, bytes = len, "urma publish source copied");
        let register_timer = StageTimer::start(&request.key, "publish_register_segment");
        let locator = self.registry.publish(&request.key, addr, len)?;
        register_timer.finish();
        let insert_timer = StageTimer::start(&request.key, "publish_local_insert");
        self.local_artifacts.lock().unwrap().insert(
            request.key.clone(),
            LocalArtifact::InMemory {
                buf,
                metadata: request.metadata.clone(),
            },
        );
        insert_timer.finish();
        self.record_published(&request.key, &locator).await;
        publish_timer.finish();
        Ok(())
    }

    #[instrument(skip(self), fields(key = %key))]
    async fn unpublish(&self, key: &P2pArtifactKey) -> Result<bool> {
        self.local_artifacts.lock().unwrap().remove(key);
        let removed = self.registry.unregister(key);
        if removed {
            let _ = self.peer_discovery.forget_key(key).await;
        }
        Ok(removed)
    }

    fn local_endpoint(&self) -> Option<P2pEndpoint> {
        Some(self.local_endpoint.clone())
    }

    async fn shutdown(&self) -> Result<()> {
        if let Some(server) = self.catalog_server.lock().unwrap().take() {
            server.abort();
        }
        self.connections.shutdown();
        self.remote_cache.clear(&self.context);
        self.bounce_pool.shutdown();
        let keys: Vec<String> = self
            .local_artifacts
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        for key in keys {
            let _ = self.registry.unregister(&key);
        }
        self.local_artifacts.lock().unwrap().clear();
        self.context.shutdown()?;
        Ok(())
    }
}

impl UrmaP2pTransport {
    async fn record_published(&self, key: &P2pArtifactKey, locator: &UrmaLocator) {
        let timer = StageTimer::start(key, "publish_discovery_record");
        if let Err(err) = self.peer_discovery.record_key(key).await {
            warn!(error = %err, "urma: failed to record artifact in discovery");
        } else {
            timer.finish();
        }
        debug!(locator = %locator.encode(), "urma artifact published");
    }
}

#[cfg(test)]
mod tests {
    use super::super::ops::MockUrmaOps;
    use super::*;

    fn test_config() -> crate::p2p::config::ResolvedP2pConfig {
        crate::p2p::config::ResolvedP2pConfig::from_config(&crate::cfg::P2pConfig::default())
    }

    fn transport(ops: Arc<MockUrmaOps>) -> UrmaP2pTransport {
        let mut config = test_config();
        config.transport = crate::p2p::config::P2pTransportKind::Urma;
        UrmaP2pTransport::with_ops(
            ops,
            &config,
            "node-a".to_string(),
            Arc::new(crate::p2p::discovery::NoopP2pPeerDiscovery),
        )
        .unwrap()
    }

    fn remote_descriptor(len: u64) -> P2pArtifactDescriptor {
        let locator = UrmaLocator {
            eid: "22222222222222222222222222222222".to_string(),
            uasid: 0x1000,
            jetty: 7,
            jetty_descriptor: None,
            segment_descriptor: None,
            va: 0x2000,
            key: 9,
            len,
        };
        P2pArtifactDescriptor {
            key: "k1".to_string(),
            providers: vec![P2pArtifactProvider::Peer(P2pPeer {
                node_id: "node-b".to_string(),
                endpoint: P2pEndpoint {
                    backend: URMA_BACKEND_ID.to_string(),
                    address: "peer".to_string(),
                },
            })],
            backend_locator: Some(locator.encode()),
            metadata: serde_json::Value::Null,
        }
    }

    #[tokio::test]
    async fn prepared_file_stays_private_until_commit_and_cleans_up_on_drop() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("layer");
        std::fs::write(&path, b"prepared layer").unwrap();
        let key = "prepared".to_string();
        let request = P2pPublishRequest::file(key.clone(), path);
        let before = ops.status.lock().unwrap().unregistered;
        let prepared = transport.prepare_publish(&request).await.unwrap().unwrap();
        assert!(transport.registry.locator(&key).is_none());
        assert!(!transport.local_artifacts.lock().unwrap().contains_key(&key));
        drop(prepared);
        assert_eq!(ops.status.lock().unwrap().unregistered, before + 1);
        let prepared = transport.prepare_publish(&request).await.unwrap().unwrap();
        let registrations = ops.status.lock().unwrap().registered.len();
        prepared.publish().await.unwrap();
        assert!(transport.registry.locator(&key).is_some());
        assert_eq!(ops.status.lock().unwrap().registered.len(), registrations);
        let descriptor = transport.lookup(&key).await.unwrap().unwrap();
        assert_eq!(
            transport.fetch_bytes(&descriptor).await.unwrap().as_ref(),
            b"prepared layer"
        );
        transport.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn publish_then_local_lookup_and_fetch() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());

        let payload = Bytes::from_static(b"hello urma");
        let request = P2pPublishRequest::bytes("k1", payload.clone());
        transport.publish(&request).await.unwrap();

        let key: P2pArtifactKey = "k1".to_string();
        let descriptor = transport.lookup(&key).await.unwrap().unwrap();
        let raw = descriptor.backend_locator.clone().unwrap();
        assert!(raw.starts_with(URMA_LOCATOR_PREFIX));
        assert!(UrmaLocator::decode(&raw).is_some());

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.bin");
        let size = transport.fetch(&descriptor, &dest).await.unwrap();
        assert_eq!(size, payload.len() as u64);
        let fetched = tokio::fs::read(&dest).await.unwrap();
        assert_eq!(fetched, payload);

        assert!(transport.unpublish(&key).await.unwrap());
        assert!(transport.lookup(&key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn remote_fetch_pulls_via_one_sided_reads() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());

        let descriptor = remote_descriptor(10_000);
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("out.bin");
        let size = transport.fetch(&descriptor, &dest).await.unwrap();
        assert_eq!(size, 10_000);

        let status = ops.status.lock().unwrap();
        // One jetty import, one segment import, one READ (10_000 bytes is a
        // single 4MiB chunk by default).
        assert_eq!(status.jetties_imported.len(), 1);
        assert_eq!(status.segs_imported.len(), 1);
        assert_eq!(status.reads_log.len(), 1);
        assert_eq!(status.reads_log[0].len, 10_000);
    }

    #[tokio::test]
    async fn remote_fetch_bytes_and_range() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());

        let descriptor = remote_descriptor(100);
        let bytes = transport.fetch_bytes(&descriptor).await.unwrap();
        assert_eq!(bytes.len(), 100);

        let mut stream = transport
            .fetch_byte_range(&descriptor, 10, 20)
            .await
            .unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = stream.next().await {
            got.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(got.len(), 20);

        let status = ops.status.lock().unwrap();
        assert_eq!(status.reads_log.len(), 2);
        assert_eq!(status.reads_log[1].remote_va, 0x2000 + 10);
        assert_eq!(status.reads_log[1].len, 20);
    }

    #[tokio::test]
    async fn remote_fetch_reuses_pre_registered_bounce_buffers() {
        let ops = MockUrmaOps::new();
        let mut config = test_config();
        config.transport = crate::p2p::config::P2pTransportKind::Urma;
        config.urma.bounce_pool_size = 2;
        let transport = UrmaP2pTransport::with_ops(
            ops.clone(),
            &config,
            "node-a".to_string(),
            Arc::new(crate::p2p::discovery::NoopP2pPeerDiscovery),
        )
        .unwrap();

        // Let the catalog server finish registering its own receive pool,
        // then use the resulting count as the stable transport baseline.
        tokio::task::yield_now().await;
        let registered_at_start = ops.status.lock().unwrap().registered.len();
        assert!(registered_at_start >= 2);
        transport
            .fetch_bytes(&remote_descriptor(100))
            .await
            .unwrap();
        transport
            .fetch_bytes(&remote_descriptor(200))
            .await
            .unwrap();

        let status = ops.status.lock().unwrap();
        assert_eq!(status.registered.len(), registered_at_start);
        assert_eq!(status.unregistered, 0);
        assert_eq!(status.reads_log.len(), 2);
    }

    #[tokio::test]
    async fn malformed_locator_rejected() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops);

        let mut descriptor = remote_descriptor(16);
        descriptor.backend_locator = Some("urma1:!!!not-base64!!!".to_string());
        assert!(transport.fetch_bytes(&descriptor).await.is_err());
    }

    fn transport_named(ops: Arc<MockUrmaOps>, node_id: &str) -> UrmaP2pTransport {
        let mut config = test_config();
        config.transport = crate::p2p::config::P2pTransportKind::Urma;
        UrmaP2pTransport::with_ops(
            ops,
            &config,
            node_id.to_string(),
            Arc::new(crate::p2p::discovery::NoopP2pPeerDiscovery),
        )
        .unwrap()
    }

    // Ignored: two transports sharing one MockUrmaOps causes completion
    // events to be consumed by the wrong context's driver thread.
    // TODO: redesign with per-ops mock or a mock-to-mock bridge.
    #[tokio::test]
    #[ignore]
    async fn remote_catalog_lookup_between_two_nodes() {
        let ops = MockUrmaOps::new();
        let a = transport_named(ops.clone(), "node-a");
        let b = transport_named(ops.clone(), "node-b");

        let payload = Bytes::from_static(b"shared artifact bytes");
        a.publish(&P2pPublishRequest::bytes("k1", payload))
            .await
            .unwrap();

        // b has no local copy; a hint points at a's advertised URMA endpoint.
        let a_endpoint = a.local_endpoint().unwrap();
        assert_eq!(a_endpoint.backend, URMA_BACKEND_ID);
        let hints = vec![P2pArtifactProviderHint {
            node_id: Some("node-a".to_string()),
            endpoint: Some(a_endpoint.clone()),
        }];

        let descriptor = b
            .lookup_with_hints(&"k1".to_string(), &hints)
            .await
            .unwrap()
            .expect("remote catalog should resolve k1");
        assert_eq!(descriptor.key, "k1");
        let locator = UrmaLocator::decode(descriptor.backend_locator.as_deref().unwrap()).unwrap();
        // The locator advertises a's serve jetty, not b's.
        assert_eq!(locator.eid, "11111111111111111111111111111111");

        // The exchange used URMA SEND/RECV on the shared mock fabric:
        // request + response, on both sides.
        {
            let status = ops.status.lock().unwrap();
            assert!(status.sends_log.len() >= 2);
        }

        // Miss: an unknown key must come back as None (descriptor: null).
        assert!(b
            .lookup_with_hints(&"missing".to_string(), &hints)
            .await
            .unwrap()
            .is_none());
    }

    // Ignored: same shared-mock completion routing issue as above.
    #[tokio::test]
    #[ignore]
    async fn remote_catalog_query_failure_tolerated() {
        let ops = MockUrmaOps::new();
        let a = transport_named(ops.clone(), "node-a");
        let b = transport_named(ops.clone(), "node-b");
        a.publish(&P2pPublishRequest::bytes("k1", Bytes::from_static(b"x")))
            .await
            .unwrap();

        // Simulate a fabric-level SEND failure: lookup must surface an
        // error-free None rather than hanging or panicking.
        ops.status.lock().unwrap().send_failure = -1;
        let hints = vec![P2pArtifactProviderHint {
            node_id: Some("node-a".to_string()),
            endpoint: Some(a.local_endpoint().unwrap()),
        }];
        let result = b.lookup_with_hints(&"k1".to_string(), &hints).await;
        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn reference_publish_serves_bytes_locally() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());

        let payload: Vec<u8> = b"zero-copy reference payload ".repeat(64);
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("artifact.bin");
        tokio::fs::write(&src, &payload).await.unwrap();

        let mut request = P2pPublishRequest::file("k1", &src);
        request.publish_mode = P2pPublishMode::Reference;
        transport.publish(&request).await.unwrap();

        // The local fast path must serve the exact bytes (mmap mapping on
        // unix; in-memory fallback where mmap is unavailable).
        let descriptor = transport.lookup(&"k1".to_string()).await.unwrap().unwrap();
        let fetched = transport.fetch_bytes(&descriptor).await.unwrap();
        assert_eq!(fetched.to_vec(), payload);

        // Range reads take the same local path.
        let mut stream = transport
            .fetch_byte_range(&descriptor, 10, 20)
            .await
            .unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = stream.next().await {
            got.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(got, &payload[10..30]);
    }

    #[tokio::test]
    async fn unpublish_nonexistent_key_returns_false() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops);

        let result = transport.unpublish(&"ghost".to_string()).await.unwrap();
        assert!(
            !result,
            "unpublishing a never-published key must return false"
        );
    }

    #[tokio::test]
    async fn publish_unregister_republish_roundtrip() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops.clone());

        let payload = Bytes::from_static(b"first version");
        transport
            .publish(&P2pPublishRequest::bytes("k1", payload.clone()))
            .await
            .unwrap();
        assert!(transport.lookup(&"k1".to_string()).await.unwrap().is_some());

        // Unpublish removes the artifact.
        assert!(transport.unpublish(&"k1".to_string()).await.unwrap());
        assert!(transport.lookup(&"k1".to_string()).await.unwrap().is_none());

        // Republish with different content succeeds.
        let payload2 = Bytes::from_static(b"second version");
        transport
            .publish(&P2pPublishRequest::bytes("k1", payload2.clone()))
            .await
            .unwrap();
        let descriptor = transport.lookup(&"k1".to_string()).await.unwrap().unwrap();
        let fetched = transport.fetch_bytes(&descriptor).await.unwrap();
        assert_eq!(fetched, payload2);
    }

    #[tokio::test]
    async fn fetch_byte_range_full_equivalent_to_fetch_bytes() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops);

        let descriptor = remote_descriptor(256);
        let full = transport.fetch_bytes(&descriptor).await.unwrap();

        let mut stream = transport
            .fetch_byte_range(&descriptor, 0, 256)
            .await
            .unwrap();
        let mut ranged = Vec::new();
        while let Some(chunk) = stream.next().await {
            ranged.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(full.to_vec(), ranged);
    }

    #[tokio::test]
    async fn multiple_artifacts_published_simultaneously() {
        let ops = MockUrmaOps::new();
        let transport = transport(ops);

        for i in 0..5u8 {
            let data = vec![i; 64];
            transport
                .publish(&P2pPublishRequest::bytes(
                    format!("k{i}"),
                    Bytes::from(data),
                ))
                .await
                .unwrap();
        }

        // All 5 artifacts are visible via lookup.
        for i in 0..5u8 {
            let key = format!("k{i}");
            let descriptor = transport.lookup(&key).await.unwrap().expect(&key);
            let bytes = transport.fetch_bytes(&descriptor).await.unwrap();
            assert_eq!(bytes.len(), 64);
            assert!(bytes.iter().all(|&b| b == i));
        }

        // Unpublish even-numbered keys only.
        for i in (0..5u8).step_by(2) {
            assert!(transport.unpublish(&format!("k{i}")).await.unwrap());
        }
        for i in 0..5u8 {
            let key = format!("k{i}");
            let exists = transport.lookup(&key).await.unwrap().is_some();
            assert_eq!(exists, i % 2 != 0, "only odd keys should remain");
        }
    }
}
