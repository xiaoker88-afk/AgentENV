//! Remote artifact catalog over URMA two-sided SEND/RECV (M2).
//!
//! `lookup` needs a way to discover artifacts published on peer nodes
//! without going through the scheduler. Each URMA transport runs a small
//! catalog server on its serve jetty: peers import its CTP jetty
//! (single transport plane for both SEND/RECV and one-sided READ/WRITE on
//! UB hardware) to the serve jetty, then exchange a single request/response
//! message pair.
//!
//! Wire protocol (JSON over a fixed 4KiB registered buffer):
//!
//! ```text
//! requester                              serve jetty owner
//!     |  post_recv(response buf)               |
//!     |  post_send(request: {"key": ...})  --> | (lands in pre-posted RECV)
//!     |                                        | resolve against local registry
//!     | <-- post_send(response: {descriptor})  |
//!     |  RECV completion (len = response size) |
//! ```
//!
//! The server keeps a pool of RECV buffers pre-posted on its serve jetty and
//! re-posts each buffer as soon as its request has been extracted, so a
//! burst of concurrent requests never hits an empty RECV queue (which would
//! RNR-fail the senders). Responses are sent from a pooled set of buffers,
//! one handler task per request.
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument, warn};

use super::context::UrmaContext;
use super::ctp::PeerConnectionManager;
use super::ops::{Completion, JettyDescriptor, JettyId, MsgWr, RegisteredSeg, TargetJettyHandle};
use super::timing::StageTimer;
use super::URMA_BACKEND_ID;
use crate::p2p::error::{Error, Result};
use crate::p2p::types::{P2pArtifactDescriptor, P2pArtifactKey, P2pPeer};

/// Fixed size of catalog control buffers (registered segments).
pub const CATALOG_BUF_SIZE: usize = 4096;

/// One catalog query needs one SEND and one RECV buffer. Pre-register one
/// pair so the first query does not pay segment registration latency.
const CLIENT_BUFFER_POOL_SIZE: usize = 2;

/// Catalog query request body.
#[derive(Serialize, Deserialize)]
pub struct CatalogRequest {
    pub request_id: u64,
    pub key: String,
    /// Complete requester Jetty descriptor, needed by bonding CTP to send
    /// the response back through `urma_import_jetty_ex`.
    pub requester: String,
}

/// Catalog query response body.
#[derive(Serialize, Deserialize)]
pub struct CatalogResponse {
    pub request_id: u64,
    pub descriptor: Option<P2pArtifactDescriptor>,
}

/// Parse a `"<eid-hex>:<uasid>:<jetty-id>"` endpoint address into an RM
/// target jetty id.
pub fn jetty_id_from_address(address: &str) -> Option<JettyId> {
    if let Some(descriptor) = jetty_descriptor_from_address(address) {
        return Some(descriptor.id);
    }
    let (eid_hex, rest) = address.split_once(':')?;
    let (uasid_str, jetty_str) = rest.split_once(':')?;
    let eid = super::ops::Eid::from_hex(eid_hex)?;
    let uasid = uasid_str.parse::<u32>().ok()?;
    let jetty = jetty_str.parse::<u32>().ok()?;
    Some(JettyId {
        eid,
        uasid,
        id: jetty,
    })
}

const ENDPOINT_PREFIX: &str = "urma2:";

#[derive(Serialize, Deserialize)]
struct WireJettyDescriptor {
    eid: String,
    uasid: u32,
    jetty: u32,
    opaque: String,
}

pub fn jetty_descriptor_address(descriptor: &JettyDescriptor) -> String {
    use base64::Engine;
    let wire = WireJettyDescriptor {
        eid: descriptor.id.eid.to_hex(),
        uasid: descriptor.id.uasid,
        jetty: descriptor.id.id,
        opaque: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&descriptor.opaque),
    };
    let json = serde_json::to_vec(&wire).expect("Jetty descriptor serialization cannot fail");
    format!(
        "{ENDPOINT_PREFIX}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
    )
}

pub fn jetty_descriptor_from_address(address: &str) -> Option<JettyDescriptor> {
    use base64::Engine;
    if let Some(payload) = address.strip_prefix(ENDPOINT_PREFIX) {
        let json = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .ok()?;
        let wire: WireJettyDescriptor = serde_json::from_slice(&json).ok()?;
        let opaque = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(wire.opaque)
            .ok()?;
        return Some(JettyDescriptor {
            id: JettyId {
                eid: super::ops::Eid::from_hex(&wire.eid)?,
                uasid: wire.uasid,
                id: wire.jetty,
            },
            opaque,
        });
    }
    let (eid_hex, rest) = address.split_once(':')?;
    let (uasid_str, jetty_str) = rest.split_once(':')?;
    Some(JettyDescriptor {
        id: JettyId {
            eid: super::ops::Eid::from_hex(eid_hex)?,
            uasid: uasid_str.parse().ok()?,
            id: jetty_str.parse().ok()?,
        },
        opaque: Vec::new(),
    })
}

/// A registered 4KiB control buffer used as SEND source / RECV landing
/// buffer for catalog messages. The backing memory is page-aligned (URMA
/// requires it for `urma_register_seg`). It must stay alive (and untouched)
/// while a work request referencing it is in flight.
struct ControlBuffer {
    /// Page-aligned heap address (stored as usize to be Send+Sync).
    addr: usize,
    /// Registered segment metadata.
    registered: RegisteredSeg,
}

impl ControlBuffer {
    fn new(context: &UrmaContext) -> Result<Self> {
        use std::alloc::{alloc, dealloc, Layout};
        let layout = Layout::from_size_align(CATALOG_BUF_SIZE, 4096)
            .map_err(|e| Error::Internal(anyhow::anyhow!("urma: bad alloc layout: {e}")))?;
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            return Err(Error::Internal(anyhow::anyhow!(
                "urma: failed to allocate page-aligned buffer"
            )));
        }
        unsafe { std::ptr::write_bytes(ptr, 0, CATALOG_BUF_SIZE) };
        let addr = ptr as usize;
        let registered = context
            .ops()
            .register_local_seg(context.handle(), addr, CATALOG_BUF_SIZE as u64)
            .map_err(|e| {
                // Free on registration failure.
                unsafe {
                    dealloc(ptr, layout);
                }
                Error::internal_message("urma register catalog buffer", e)
            })?;
        Ok(Self { addr, registered })
    }

    /// Return a mutable slice over the buffer for writing.
    fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.addr as *mut u8, CATALOG_BUF_SIZE) }
    }

    /// Return a slice over the buffer for reading.
    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.addr as *const u8, CATALOG_BUF_SIZE) }
    }

    /// Write a JSON payload into the buffer. Fails if it does not fit.
    fn write_json(&mut self, value: &impl Serialize) -> Result<usize> {
        let json = serde_json::to_vec(value)
            .map_err(|e| Error::internal_message("serialize catalog message", e))?;
        if json.len() > CATALOG_BUF_SIZE {
            return Err(Error::Internal(anyhow::anyhow!(
                "urma catalog message too large: {} bytes",
                json.len()
            )));
        }
        self.as_mut_slice()[..json.len()].copy_from_slice(&json);
        Ok(json.len())
    }

    fn read_json(&self, len: usize) -> Option<CatalogResponse> {
        if len > CATALOG_BUF_SIZE {
            return None;
        }
        serde_json::from_slice(&self.as_slice()[..len]).ok()
    }
}

impl Drop for ControlBuffer {
    fn drop(&mut self) {
        use std::alloc::{dealloc, Layout};
        let layout = Layout::from_size_align(CATALOG_BUF_SIZE, 4096).unwrap();
        unsafe { dealloc(self.addr as *mut u8, layout) };
    }
}

/// Client-side catalog abstraction (mockable in tests).
#[async_trait]
pub trait RemoteCatalog: Send + Sync {
    /// Query `peer` for the descriptor of `key`. `Ok(None)` = peer does not
    /// serve the key.
    async fn query(
        &self,
        peer: &P2pPeer,
        key: &P2pArtifactKey,
    ) -> Result<Option<P2pArtifactDescriptor>>;
}

/// Real catalog client: SEND/RECV over an imported CTP jetty to the peer's serve
/// jetty. Control buffers are pooled (registered once, reused per query).
pub struct UrmaCatalog {
    context: Arc<UrmaContext>,
    connections: Arc<PeerConnectionManager>,
    pool: Arc<tokio::sync::Mutex<Vec<ControlBuffer>>>,
    pending: PendingCatalogRequests,
    next_request_id: AtomicU64,
    timeout: Duration,
}

type PendingCatalogRequests =
    Arc<Mutex<HashMap<u64, tokio::sync::oneshot::Sender<Option<P2pArtifactDescriptor>>>>>;

struct PendingCatalogRequest {
    request_id: u64,
    pending: PendingCatalogRequests,
}

impl Drop for PendingCatalogRequest {
    fn drop(&mut self) {
        self.pending.lock().unwrap().remove(&self.request_id);
    }
}

impl UrmaCatalog {
    pub fn new(
        context: Arc<UrmaContext>,
        connections: Arc<PeerConnectionManager>,
        timeout: Duration,
    ) -> Result<Self> {
        let pool = (0..CLIENT_BUFFER_POOL_SIZE)
            .map(|_| ControlBuffer::new(&context))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            context,
            connections,
            pool: Arc::new(tokio::sync::Mutex::new(pool)),
            pending: Arc::new(Mutex::new(HashMap::new())),
            next_request_id: AtomicU64::new(1),
            timeout,
        })
    }

    async fn lease(&self) -> Result<ControlBuffer> {
        let existing = self.pool.lock().await.pop();
        match existing {
            Some(buf) => Ok(buf),
            None => ControlBuffer::new(&self.context),
        }
    }

    async fn release(&self, buffer: ControlBuffer) {
        self.pool.lock().await.push(buffer);
    }
}

fn dispatch_catalog_response(pending: &PendingCatalogRequests, response: CatalogResponse) -> bool {
    let sender = pending.lock().unwrap().remove(&response.request_id);
    sender.is_some_and(|sender| sender.send(response.descriptor).is_ok())
}

async fn receive_catalog_response(
    recv_rx: tokio::sync::oneshot::Receiver<Completion>,
    recv_buf: ControlBuffer,
    pool: Arc<tokio::sync::Mutex<Vec<ControlBuffer>>>,
    pending: PendingCatalogRequests,
    timeout: Duration,
) {
    let completion = tokio::time::timeout(timeout, recv_rx).await;
    match completion {
        Ok(Ok(cqe)) if cqe.status == 0 => match recv_buf.read_json(cqe.len as usize) {
            Some(response) => {
                let request_id = response.request_id;
                if !dispatch_catalog_response(&pending, response) {
                    debug!(request_id, "urma: catalog response has no waiting request");
                }
            }
            None => warn!(bytes = cqe.len, "urma: malformed catalog response"),
        },
        Ok(Ok(cqe)) => warn!(status = cqe.status, "urma: catalog recv failed"),
        Ok(Err(_)) => debug!("urma: catalog recv completion channel closed"),
        Err(_) => warn!(?timeout, "urma: catalog recv timed out"),
    }
    pool.lock().await.push(recv_buf);
}

#[async_trait]
impl RemoteCatalog for UrmaCatalog {
    #[instrument(skip(self, key), fields(peer = %peer.node_id, key = %key))]
    async fn query(
        &self,
        peer: &P2pPeer,
        key: &P2pArtifactKey,
    ) -> Result<Option<P2pArtifactDescriptor>> {
        if peer.endpoint.backend != URMA_BACKEND_ID {
            return Err(Error::InvalidDescriptor {
                reason: format!(
                    "peer endpoint backend {:?} is not {:?}",
                    peer.endpoint.backend, URMA_BACKEND_ID
                ),
            });
        }
        let remote = jetty_descriptor_from_address(&peer.endpoint.address).ok_or_else(|| {
            Error::InvalidDescriptor {
                reason: format!(
                    "malformed urma endpoint address: {:?}",
                    peer.endpoint.address
                ),
            }
        })?;

        let total_timer = StageTimer::start(key, "catalog_total");
        let connect_timer = StageTimer::start(key, "catalog_ensure_connection");
        let conn = self.connections.ensure_connection(&remote).await?;
        connect_timer.finish();
        let buffers_timer = StageTimer::start(key, "catalog_lease_buffers");
        let mut send_buf = self.lease().await?;
        let recv_buf = self.lease().await?;
        buffers_timer.finish();

        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();
        self.pending.lock().unwrap().insert(request_id, response_tx);
        let pending_request = PendingCatalogRequest {
            request_id,
            pending: Arc::clone(&self.pending),
        };

        let result = async {
            let post_timer = StageTimer::start(key, "catalog_encode_post");
            let send_len = send_buf.write_json(&CatalogRequest {
                request_id,
                key: key.clone(),
                requester: jetty_descriptor_address(&conn.local_descriptor),
            })?;

            // Pre-post the response landing buffer before the request goes
            // out so the peer's SEND cannot race past it.
            let recv_wr_id = self.context.alloc_wr_id();
            let recv_rx = self.context.subscribe(recv_wr_id);
            self.context
                .ops()
                .post_recv(
                    conn.jetty,
                    &MsgWr {
                        wr_id: recv_wr_id,
                        tjetty: conn.tjetty,
                        local_tseg: recv_buf.registered.tseg,
                        local_va: recv_buf.registered.local_va,
                        len: CATALOG_BUF_SIZE as u32,
                    },
                )
                .map_err(|e| Error::internal_message("urma post_recv", e))?;

            // Responses to concurrent requests may land in any posted RECV.
            // A detached receiver dispatches each response by request_id, so
            // the query does not assume that its own buffer receives its reply.
            tokio::spawn(receive_catalog_response(
                recv_rx,
                recv_buf,
                Arc::clone(&self.pool),
                Arc::clone(&self.pending),
                self.timeout,
            ));

            let send_wr_id = self.context.alloc_wr_id();
            let send_rx = self.context.subscribe(send_wr_id);
            self.context
                .ops()
                .post_send(
                    conn.jetty,
                    &MsgWr {
                        wr_id: send_wr_id,
                        tjetty: conn.tjetty,
                        local_tseg: send_buf.registered.tseg,
                        local_va: send_buf.registered.local_va,
                        len: send_len as u32,
                    },
                )
                .map_err(|e| Error::internal_message("urma post_send", e))?;

            post_timer.finish();
            let send_timer = StageTimer::start(key, "catalog_send_completion_wait");
            let send_cqe = tokio::time::timeout(self.timeout, send_rx)
                .await
                .map_err(|_| {
                    Error::Internal(anyhow::anyhow!(
                        "urma: catalog request send timed out after {:?}",
                        self.timeout
                    ))
                })?
                .map_err(|_| {
                    Error::Internal(anyhow::anyhow!(
                        "urma: catalog send completion channel closed"
                    ))
                })?;
            if send_cqe.status != 0 {
                return Err(Error::Internal(anyhow::anyhow!(
                    "urma: catalog send completed with status {}",
                    send_cqe.status
                )));
            }

            send_timer.finish();
            let recv_timer = StageTimer::start(key, "catalog_response_wait");
            let descriptor = tokio::time::timeout(self.timeout, response_rx)
                .await
                .map_err(|_| {
                    Error::Internal(anyhow::anyhow!(
                        "urma: catalog response {request_id} timed out after {:?}",
                        self.timeout
                    ))
                })?
                .map_err(|_| {
                    Error::Internal(anyhow::anyhow!(
                        "urma: catalog response dispatch channel closed"
                    ))
                })?;
            recv_timer.finish();
            Ok(descriptor)
        }
        .await;

        drop(pending_request);

        if result.is_err() {
            self.connections.invalidate(&conn.remote_eid);
        } else {
            conn.touch();
        }

        self.release(send_buf).await;
        if result.is_ok() {
            total_timer.finish();
        }
        result
    }
}

/// Number of RECV buffers pre-posted on the serve jetty. Incoming SENDs
/// land in any posted buffer; keeping several in flight at all times
/// avoids RNR (receiver-not-ready) NAKs while earlier requests are being
/// processed. Must stay below the JFR depth.
const SERVER_RECV_POOL_SIZE: usize = 16;

/// Server side of the catalog protocol: pre-posts a pool of RECV buffers
/// on the serve jetty, resolves requests against the local registry and
/// SENDs back the descriptor (or `null`). Each request is answered in its
/// own task, and a RECV buffer is re-posted as soon as its message has
/// been extracted, so the jetty never runs out of posted RECVs while a
/// response is in flight.
pub struct CatalogServer;

impl CatalogServer {
    /// Spawn the catalog server task. `resolve` maps an artifact key to the
    /// local descriptor (if published). The task runs until aborted by the
    /// transport's shutdown.
    pub fn spawn(
        context: Arc<UrmaContext>,
        serve_jetty: super::ops::JettyHandle,
        resolve: Arc<dyn Fn(&str) -> Option<P2pArtifactDescriptor> + Send + Sync>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            // Imported requester jettys, cached so repeat queries from the
            // same peer do not re-import. Shared with the per-request
            // handler tasks; entries live until shutdown (the whole context
            // is torn down then).
            let client_jetties: Arc<std::sync::Mutex<HashMap<JettyId, TargetJettyHandle>>> =
                Arc::new(std::sync::Mutex::new(HashMap::new()));
            // Response buffers, reused across requests (segment registration
            // is not free; pooling avoids per-request register churn).
            let send_pool: Arc<tokio::sync::Mutex<Vec<ControlBuffer>>> =
                Arc::new(tokio::sync::Mutex::new(Vec::new()));

            // Pre-post the whole RECV pool so concurrent requests always
            // find a landing buffer.
            let mut recvs: Vec<RecvFuture> = Vec::with_capacity(SERVER_RECV_POOL_SIZE);
            for _ in 0..SERVER_RECV_POOL_SIZE {
                let buf = match ControlBuffer::new(&context) {
                    Ok(buf) => buf,
                    Err(err) => {
                        warn!(error = %err, "urma: catalog server failed to allocate buffer");
                        return;
                    }
                };
                match post_recv_buf(&context, serve_jetty, buf) {
                    Ok(fut) => recvs.push(fut),
                    Err(err) => {
                        warn!(error = %err, "urma: catalog server post_recv failed");
                        return;
                    }
                }
            }

            debug!(
                buffers = SERVER_RECV_POOL_SIZE,
                "urma: catalog server listening on serve jetty"
            );

            loop {
                // 1. Wait for any outstanding RECV to complete; the rest
                // stay posted, absorbing concurrent requests.
                let ((buf, cqe_res), _idx, rest) = futures::future::select_all(recvs).await;
                recvs = rest;

                let cqe = match cqe_res {
                    Ok(cqe) => cqe,
                    Err(_) => {
                        // Completion channel closed: context is shutting down.
                        debug!("urma: catalog server shutting down (channel closed)");
                        return;
                    }
                };
                if cqe.status != 0 {
                    // One failed RECV must not take the server down; put
                    // the buffer back into rotation.
                    warn!(status = cqe.status, "urma: catalog server recv failed");
                    match post_recv_buf(&context, serve_jetty, buf) {
                        Ok(fut) => recvs.push(fut),
                        Err(err) => {
                            warn!(error = %err, "urma: catalog server post_recv failed");
                            return;
                        }
                    }
                    continue;
                }

                // 2. Extract the request before reposting: the next
                // incoming message overwrites the buffer as soon as it is
                // reposted.
                let request: CatalogRequest =
                    match serde_json::from_slice(&buf.as_slice()[..cqe.len as usize]) {
                        Ok(req) => req,
                        Err(err) => {
                            warn!(error = %err, "urma: catalog server got malformed request");
                            match post_recv_buf(&context, serve_jetty, buf) {
                                Ok(fut) => recvs.push(fut),
                                Err(err) => {
                                    warn!(error = %err, "urma: catalog server post_recv failed");
                                    return;
                                }
                            }
                            continue;
                        }
                    };
                // The requester's jetty (from the RECV completion) is the
                // target the response SEND must address (RM is
                // connectionless, every SEND carries its target).
                let Some(client) = cqe.from else {
                    warn!("urma: catalog request without a sender jetty id");
                    match post_recv_buf(&context, serve_jetty, buf) {
                        Ok(fut) => recvs.push(fut),
                        Err(err) => {
                            warn!(error = %err, "urma: catalog server post_recv failed");
                            return;
                        }
                    }
                    continue;
                };

                // 3. Repost the buffer immediately: handling this request
                // must never leave the jetty without posted RECVs.
                match post_recv_buf(&context, serve_jetty, buf) {
                    Ok(fut) => recvs.push(fut),
                    Err(err) => {
                        warn!(error = %err, "urma: catalog server post_recv failed");
                        return;
                    }
                }

                // 4. Answer in a dedicated task so a slow response SEND
                // never stalls the RECV loop.
                let scheduled = std::time::Instant::now();
                tokio::spawn(handle_request(
                    context.clone(),
                    serve_jetty,
                    client_jetties.clone(),
                    send_pool.clone(),
                    resolve.clone(),
                    client,
                    (request, scheduled),
                ));
            }
        })
    }
}

/// A posted RECV buffer as a future: resolves with the buffer back plus
/// its completion. The buffer must stay untouched until the future
/// resolves (the hardware may be writing into it).
type RecvFuture = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = (
                    ControlBuffer,
                    std::result::Result<Completion, tokio::sync::oneshot::error::RecvError>,
                ),
            > + Send,
    >,
>;

/// Post `buf` as a RECV on the jetty and return a future that hands the
/// buffer back together with its completion. Fails if the post itself is
/// rejected.
fn post_recv_buf(
    context: &Arc<UrmaContext>,
    jetty: super::ops::JettyHandle,
    buf: ControlBuffer,
) -> Result<RecvFuture> {
    let wr_id = context.alloc_wr_id();
    let rx = context.subscribe(wr_id);
    context
        .ops()
        .post_recv(
            jetty,
            &MsgWr {
                wr_id,
                // RECV ignores the target; fill a placeholder.
                tjetty: TargetJettyHandle(0),
                local_tseg: buf.registered.tseg,
                local_va: buf.registered.local_va,
                len: CATALOG_BUF_SIZE as u32,
            },
        )
        .map_err(|e| Error::internal_message("urma post_recv", e))?;
    Ok(Box::pin(async move {
        let cqe = rx.await;
        (buf, cqe)
    }))
}

/// Resolve one catalog request and SEND the response back to `client`.
async fn handle_request(
    context: Arc<UrmaContext>,
    serve_jetty: super::ops::JettyHandle,
    client_jetties: Arc<std::sync::Mutex<HashMap<JettyId, TargetJettyHandle>>>,
    send_pool: Arc<tokio::sync::Mutex<Vec<ControlBuffer>>>,
    resolve: Arc<dyn Fn(&str) -> Option<P2pArtifactDescriptor> + Send + Sync>,
    client: JettyId,
    request_and_scheduled: (CatalogRequest, std::time::Instant),
) {
    let (request, scheduled) = request_and_scheduled;
    tracing::debug!(key = %request.key, stage = "catalog_server_spawn_wait", duration_ms = scheduled.elapsed().as_secs_f64() * 1000.0, "urma stage timing");
    let import_timer = StageTimer::start(&request.key, "catalog_server_import_client");
    // Import the requester's jetty once per client (RM is connectionless,
    // every SEND carries its target).
    let tjetty = {
        let mut jetties = client_jetties.lock().unwrap();
        if let Some(handle) = jetties.get(&client) {
            *handle
        } else {
            let Some(descriptor) = jetty_descriptor_from_address(&request.requester) else {
                warn!("urma: catalog request carried malformed requester descriptor");
                return;
            };
            if descriptor.id != client {
                warn!("urma: catalog requester descriptor does not match receive completion");
                return;
            }
            match context.ops().import_jetty(context.handle(), &descriptor) {
                Ok(handle) => {
                    jetties.insert(client, handle);
                    handle
                }
                Err(err) => {
                    warn!(error = %err, "urma: catalog server failed to import client jetty");
                    return;
                }
            }
        }
    };

    import_timer.finish();
    let buffer_timer = StageTimer::start(&request.key, "catalog_server_lease_buffer");
    // Lease a response buffer (pool grows on demand, reuses thereafter).
    let mut send_buf = {
        let mut pool = send_pool.lock().await;
        match pool.pop() {
            Some(buf) => buf,
            None => match ControlBuffer::new(&context) {
                Ok(buf) => buf,
                Err(err) => {
                    warn!(error = %err, "urma: catalog server failed to allocate send buffer");
                    return;
                }
            },
        }
    };

    buffer_timer.finish();
    let response_timer = StageTimer::start(&request.key, "catalog_server_resolve_encode_post");
    let response = CatalogResponse {
        request_id: request.request_id,
        descriptor: resolve(&request.key),
    };
    let send_len = match send_buf.write_json(&response) {
        Ok(len) => len,
        Err(err) => {
            warn!(error = %err, "urma: catalog server response encode failed");
            send_pool.lock().await.push(send_buf);
            return;
        }
    };
    let send_wr_id = context.alloc_wr_id();
    let send_rx = context.subscribe(send_wr_id);
    if let Err(err) = context.ops().post_send(
        serve_jetty,
        &MsgWr {
            wr_id: send_wr_id,
            tjetty,
            local_tseg: send_buf.registered.tseg,
            local_va: send_buf.registered.local_va,
            len: send_len as u32,
        },
    ) {
        warn!(error = %err, "urma: catalog server post_send failed");
        send_pool.lock().await.push(send_buf);
        return;
    }
    response_timer.finish();
    let send_timer = StageTimer::start(&request.key, "catalog_server_send_completion_wait");
    // The WR references `send_buf` until its completion arrives (the
    // transport's error timeout guarantees one); only then may the buffer
    // be reused.
    match send_rx.await {
        Ok(cqe) if cqe.status == 0 => send_timer.finish(),
        Ok(cqe) => warn!(status = cqe.status, "urma: catalog server send failed"),
        Err(_) => debug!("urma: catalog server send completion channel closed"),
    }
    send_pool.lock().await.push(send_buf);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn catalog_client_preregisters_first_query_buffers() {
        let ops = super::super::ops::MockUrmaOps::new();
        let context = Arc::new(UrmaContext::mock(ops.clone()).unwrap());
        let connections = Arc::new(PeerConnectionManager::new(
            context.clone(),
            Duration::from_secs(1),
            Duration::from_secs(3600),
        ));

        let catalog = UrmaCatalog::new(context, connections, Duration::from_secs(1)).unwrap();

        assert_eq!(catalog.pool.lock().await.len(), CLIENT_BUFFER_POOL_SIZE);
        let status = ops.status.lock().unwrap();
        assert_eq!(status.registered.len(), CLIENT_BUFFER_POOL_SIZE);
        assert!(status
            .registered
            .iter()
            .all(|(_, len)| *len == CATALOG_BUF_SIZE as u64));
    }

    #[test]
    fn jetty_id_address_roundtrip() {
        let id = jetty_id_from_address("11223344556677889900aabbccddeeff:4096:42");
        assert_eq!(id.map(|i| i.id), Some(42));
        assert_eq!(id.map(|i| i.uasid), Some(4096));
        assert!(jetty_id_from_address("no-colon").is_none());
        assert!(jetty_id_from_address("zz:1:2").is_none());
        assert!(jetty_id_from_address("1122:not-a-number:4").is_none());
        assert!(jetty_id_from_address("1122:4096").is_none());
    }

    #[test]
    fn provider_jetty_descriptor_roundtrip() {
        let descriptor = JettyDescriptor {
            id: JettyId {
                eid: super::super::ops::Eid([0x42; 16]),
                uasid: 17,
                id: 1030,
            },
            opaque: (0..64).collect(),
        };
        let address = jetty_descriptor_address(&descriptor);
        assert!(address.starts_with("urma2:"));
        assert_eq!(jetty_descriptor_from_address(&address), Some(descriptor));
    }

    #[test]
    fn catalog_message_codec_roundtrip() {
        let ops = super::super::ops::MockUrmaOps::new();
        let context = UrmaContext::mock(ops).unwrap();
        let mut buf = ControlBuffer::new(&context).unwrap();

        let descriptor = CatalogResponse {
            request_id: 42,
            descriptor: Some(P2pArtifactDescriptor {
                key: "k1".to_string(),
                providers: vec![],
                backend_locator: Some("urma1:abc".to_string()),
                metadata: serde_json::Value::Null,
            }),
        };
        let len = buf.write_json(&descriptor).unwrap();
        assert!(len <= CATALOG_BUF_SIZE);
        let parsed = buf.read_json(len).unwrap();
        assert_eq!(parsed.request_id, 42);
        assert_eq!(parsed.descriptor.as_ref().unwrap().key, "k1");

        // Miss case: descriptor is null.
        let len = buf
            .write_json(&CatalogResponse {
                request_id: 43,
                descriptor: None,
            })
            .unwrap();
        let parsed = buf.read_json(len).unwrap();
        assert_eq!(parsed.request_id, 43);
        assert!(parsed.descriptor.is_none());
    }

    #[tokio::test]
    async fn catalog_responses_are_dispatched_by_request_id() {
        let pending = PendingCatalogRequests::default();
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        pending.lock().unwrap().insert(1, first_tx);
        pending.lock().unwrap().insert(2, second_tx);

        let descriptor = |key: &str| P2pArtifactDescriptor {
            key: key.to_string(),
            providers: vec![],
            backend_locator: None,
            metadata: serde_json::Value::Null,
        };
        assert!(dispatch_catalog_response(
            &pending,
            CatalogResponse {
                request_id: 2,
                descriptor: Some(descriptor("second")),
            },
        ));
        assert!(dispatch_catalog_response(
            &pending,
            CatalogResponse {
                request_id: 1,
                descriptor: Some(descriptor("first")),
            },
        ));

        assert_eq!(first_rx.await.unwrap().unwrap().key, "first");
        assert_eq!(second_rx.await.unwrap().unwrap().key, "second");
        assert!(pending.lock().unwrap().is_empty());
    }

    #[test]
    fn oversize_payload_rejected() {
        let ops = super::super::ops::MockUrmaOps::new();
        let context = UrmaContext::mock(ops).unwrap();
        let mut buf = ControlBuffer::new(&context).unwrap();
        let big = "x".repeat(CATALOG_BUF_SIZE * 2);
        assert!(buf
            .write_json(&CatalogRequest {
                request_id: 1,
                key: big,
                requester: "urma2:test".to_string(),
            })
            .is_err());
    }
}
