//! Loopback WebSocket server for the notifications SDK.
//!
//! Owns the network surface: a per-session `ws://127.0.0.1:<port>` endpoint with
//! token auth, a connection registry, fan-out broadcast, replay of the buffered
//! ask to late clients, and reply routing into the [`ActionRegistry`].
//!
//! Lifecycle matches the planned N-API contract:
//! - [`start`] binds the loopback socket and returns the **bound** address before
//!   resolving; the accept loop runs in the background and is never awaited by the
//!   caller.
//! - [`ServerHandle::stop`] is idempotent: it cancels the accept loop and all
//!   per-connection tasks and may be called any number of times.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_util::sync::CancellationToken;

use crate::actions::{ActionRegistry, ReplyOutcome};
use crate::protocol::{ActionNeeded, ClientMessage, ReplyAnswer, ReplyRejected, ServerMessage};
use crate::discovery::EndpointRecord;

/// Configuration for a per-session notification server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// The session this endpoint belongs to.
    pub session_id: String,
    /// The per-session token clients must present (as `?token=` on connect).
    pub token: String,
    /// Bind host. Defaults to loopback via [`ServerConfig::new`].
    pub host: IpAddr,
    /// Bind port. `0` selects an ephemeral port; the bound port is read back.
    pub port: u16,
    /// Whether an unattended/RPC gate resolver is available for ask round-trips.
    /// When `false`, asks are notify-only and replies are rejected.
    pub resolver_available: bool,
    /// Optional GJC state root. When set, the server writes/removes the endpoint
    /// discovery file at `<state_root>/notifications/<session_id>.json`.
    pub state_root: Option<PathBuf>,
}

impl ServerConfig {
    /// Loopback config with an ephemeral port.
    #[must_use]
    pub fn new(session_id: impl Into<String>, token: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            token: token.into(),
            host: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: 0,
            resolver_available: true,
            state_root: None,
        }
    }
}

/// Shared server state behind the handle and every connection task.
#[derive(Debug)]
struct ServerState {
    token: String,
    registry: Mutex<ActionRegistry>,
    tx: broadcast::Sender<ServerMessage>,
    resolver_available: AtomicBool,
}

/// Handle to a running server. Dropping it does not stop the server; call
/// [`ServerHandle::stop`] (idempotent) for deterministic shutdown.
#[derive(Debug)]
pub struct ServerHandle {
    addr: SocketAddr,
    state: Arc<ServerState>,
    cancel: CancellationToken,
    accept_task: tokio::task::JoinHandle<()>,
    session_id: String,
    state_root: Option<PathBuf>,
}

impl ServerHandle {
    /// The bound socket address (with the real port when `0` was requested).
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The `ws://host:port` URL clients connect to (token passed as `?token=`).
    #[must_use]
    pub fn url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    /// Register an `ask` action and broadcast it to connected clients.
    ///
    /// `repliable` should be `true` only in unattended/RPC mode where the gate
    /// resolver can actually answer the ask.
    pub fn register_ask(&self, needed: ActionNeeded, repliable: bool) {
        self.state.registry.lock().register_ask(needed.clone(), repliable);
        let _ = self.state.tx.send(ServerMessage::ActionNeeded(needed));
    }

    /// Broadcast an ephemeral idle ping (not buffered, not repliable).
    pub fn note_idle(&self, needed: ActionNeeded) {
        let msg = self.state.registry.lock().note_idle(needed);
        let _ = self.state.tx.send(ServerMessage::ActionNeeded(msg));
    }

    /// Resolve a pending action locally (e.g. the CLI/TUI answered it).
    ///
    /// Broadcasts `action_resolved` so clients mark it non-repliable. A no-op if
    /// the action was already resolved.
    pub fn resolve_local(&self, id: &str, answer: Option<ReplyAnswer>) {
        let resolved = self.state.registry.lock().resolve_local(id, answer);
        if let Some(resolved) = resolved {
            let _ = self.state.tx.send(ServerMessage::ActionResolved(resolved));
        }
    }

    /// Update whether the unattended gate resolver is currently available.
    pub fn set_resolver_available(&self, available: bool) {
        self.state.resolver_available.store(available, Ordering::SeqCst);
    }

    /// Number of clients currently subscribed to the broadcast channel.
    #[must_use]
    pub fn client_count(&self) -> usize {
        self.state.tx.receiver_count()
    }

    /// Stop the server. Idempotent: cancels the accept loop and all connection
    /// tasks; safe to call multiple times.
    pub fn stop(&self) {
        self.cancel.cancel();
        self.accept_task.abort();
        if let Some(root) = self.state_root.as_deref() {
            let _ = crate::discovery::remove_endpoint(root, &self.session_id);
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        // Best-effort: ensure the accept loop does not outlive the handle's intent
        // when the caller forgot to stop. Connection tasks observe the same token.
        self.cancel.cancel();
    }
}

/// Bind the loopback endpoint and spawn the accept loop in the background.
///
/// Resolves only after the socket is bound; the returned [`ServerHandle::addr`]
/// reflects the real (possibly ephemeral) port.
///
/// # Errors
/// Returns the bind error if the loopback socket cannot be acquired.
pub async fn start(config: ServerConfig) -> std::io::Result<ServerHandle> {
    let listener = TcpListener::bind(SocketAddr::new(config.host, config.port)).await?;
    let addr = listener.local_addr()?;
    let (tx, _rx) = broadcast::channel(256);

    if let Some(state_root) = config.state_root.as_deref() {
        let record = EndpointRecord::new(
            config.session_id.as_str(),
            &addr.ip().to_string(),
            addr.port(),
            config.token.as_str(),
        );
        crate::discovery::write_endpoint(state_root, &record)?;
    }

    let state = Arc::new(ServerState {
        token: config.token,
        registry: Mutex::new(ActionRegistry::new()),
        tx,
        resolver_available: AtomicBool::new(config.resolver_available),
    });
    let cancel = CancellationToken::new();
    let accept_task = tokio::spawn(accept_loop(listener, Arc::clone(&state), cancel.clone()));
    Ok(ServerHandle {
        addr,
        state,
        cancel,
        accept_task,
        session_id: config.session_id,
        state_root: config.state_root,
    })
}

async fn accept_loop(listener: TcpListener, state: Arc<ServerState>, cancel: CancellationToken) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            accepted = listener.accept() => {
                let Ok((stream, _peer)) = accepted else { continue };
                tokio::spawn(handle_conn(stream, Arc::clone(&state), cancel.clone()));
            }
        }
    }
}

#[allow(
    clippy::result_large_err,
    reason = "ErrorResponse is the type mandated by tokio-tungstenite's accept_hdr_async callback"
)]
async fn handle_conn(stream: TcpStream, state: Arc<ServerState>, cancel: CancellationToken) {
    let expected = state.token.clone();
    let auth = move |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
        if token_from_query(req.uri().query()).is_some_and(|t| tokens_match(&t, &expected)) {
            Ok(resp)
        } else {
            let body = ErrorResponse::new(Some("unauthorized".to_owned()));
            let (mut parts, body) = body.into_parts();
            parts.status = StatusCode::UNAUTHORIZED;
            Err(ErrorResponse::from_parts(parts, body))
        }
    };

    let Ok(ws) = tokio_tungstenite::accept_hdr_async(stream, auth).await else {
        return;
    };

    let mut rx = state.tx.subscribe();
    let (mut write, mut read) = ws.split();

    // Replay the buffered ask (if any) to this freshly-connected client.
    let replay = state.registry.lock().replay_for_new_client().cloned();
    if let Some(replay) = replay
        && send_msg(&mut write, &ServerMessage::ActionNeeded(replay)).await.is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            incoming = read.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        if !handle_text(text.as_str(), &state, &mut write).await {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if write.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            broadcasted = rx.recv() => {
                match broadcasted {
                    Ok(msg) => {
                        if send_msg(&mut write, &msg).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

/// Returns `false` when the connection should close.
async fn handle_text<S>(text: &str, state: &Arc<ServerState>, write: &mut S) -> bool
where
    S: SinkExt<Message> + Unpin,
{
    let Ok(ClientMessage::Reply(reply)) = serde_json::from_str::<ClientMessage>(text) else {
        // Ignore malformed frames without tearing down the connection.
        return true;
    };

    let authorized = tokens_match(&reply.token, &state.token);
    let resolver = state.resolver_available.load(Ordering::SeqCst);
    let outcome = state.registry.lock().apply_reply(&reply, authorized, resolver);

    match outcome {
        ReplyOutcome::Resolved(resolved) => {
            // Broadcast so every client (including this one) marks it non-repliable.
            let _ = state.tx.send(ServerMessage::ActionResolved(resolved));
            true
        }
        ReplyOutcome::DuplicateAccepted => true,
        ReplyOutcome::Rejected(reason) => {
            // Reply rejections go only to the offending client.
            send_msg(write, &ServerMessage::ReplyRejected(ReplyRejected { id: reply.id, reason }))
                .await
                .is_ok()
        }
    }
}

async fn send_msg<S>(write: &mut S, msg: &ServerMessage) -> Result<(), ()>
where
    S: SinkExt<Message> + Unpin,
{
    let json = serde_json::to_string(msg).map_err(|_| ())?;
    write.send(Message::Text(json)).await.map_err(|_| ())
}

/// Extract the `token` query parameter value (no percent-decoding; tokens are
/// generated URL-safe).
fn token_from_query(query: Option<&str>) -> Option<String> {
    let query = query?;
    query.split('&').find_map(|pair| {
        let mut it = pair.splitn(2, '=');
        (it.next() == Some("token")).then(|| it.next().unwrap_or("").to_owned())
    })
}

/// Constant-time-ish token comparison (length is allowed to leak).
fn tokens_match(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ActionKind, Reply};
    use futures_util::SinkExt;
    use tokio_tungstenite::connect_async;

    fn ask(id: &str) -> ActionNeeded {
        ActionNeeded {
            id: id.into(),
            kind: ActionKind::Ask,
            session_id: "s".into(),
            question: Some("Proceed?".into()),
            options: Some(vec!["Yes".into(), "No".into()]),
            summary: None,
        }
    }

    async fn next_server_msg<S>(read: &mut S) -> ServerMessage
    where
        S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
    {
        loop {
            let msg = tokio::time::timeout(std::time::Duration::from_secs(2), read.next())
                .await
                .expect("timed out waiting for server message")
                .expect("stream closed")
                .expect("ws error");
            if let Message::Text(t) = msg {
                return serde_json::from_str(t.as_str()).expect("valid server message");
            }
        }
    }

    async fn connect(handle: &ServerHandle, token: &str) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>> {
        let url = format!("ws://{}/?token={}", handle.addr(), token);
        let (ws, _resp) = connect_async(url).await.expect("connect");
        ws
    }

    #[tokio::test]
    async fn start_binds_ephemeral_port() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        assert_ne!(handle.addr().port(), 0);
        assert!(handle.addr().ip().is_loopback());
        handle.stop();
    }

    #[tokio::test]
    async fn wrong_token_is_rejected() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        let url = format!("ws://{}/?token=wrong", handle.addr());
        assert!(connect_async(url).await.is_err());
        handle.stop();
    }

    #[tokio::test]
    async fn ask_broadcast_then_reply_resolves() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        let mut ws = connect(&handle, "secret").await;
        // wait for the client to be subscribed before broadcasting
        wait_for_clients(&handle, 1).await;

        handle.register_ask(ask("a1"), true);
        let got = next_server_msg(&mut ws).await;
        assert!(matches!(got, ServerMessage::ActionNeeded(a) if a.id == "a1" && a.kind == ActionKind::Ask));

        let reply = Reply { id: "a1".into(), answer: ReplyAnswer::Index(0), token: "secret".into(), idempotency_key: None };
        ws.send(Message::Text(serde_json::to_string(&ClientMessage::Reply(reply)).unwrap())).await.unwrap();

        let resolved = next_server_msg(&mut ws).await;
        match resolved {
            ServerMessage::ActionResolved(r) => {
                assert_eq!(r.id, "a1");
                assert_eq!(r.resolved_by, crate::protocol::ResolvedBy::Client);
            }
            other => panic!("expected action_resolved, got {other:?}"),
        }
        handle.stop();
    }

    #[tokio::test]
    async fn unknown_action_reply_is_rejected_to_sender() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        let mut ws = connect(&handle, "secret").await;
        wait_for_clients(&handle, 1).await;

        let reply = Reply { id: "ghost".into(), answer: ReplyAnswer::Index(0), token: "secret".into(), idempotency_key: None };
        ws.send(Message::Text(serde_json::to_string(&ClientMessage::Reply(reply)).unwrap())).await.unwrap();

        let rejected = next_server_msg(&mut ws).await;
        match rejected {
            ServerMessage::ReplyRejected(r) => {
                assert_eq!(r.id, "ghost");
                assert_eq!(r.reason, crate::protocol::RejectReason::UnknownAction);
            }
            other => panic!("expected reply_rejected, got {other:?}"),
        }
        handle.stop();
    }

    #[tokio::test]
    async fn late_client_gets_buffered_ask_replay() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        // register before any client connects
        handle.register_ask(ask("a1"), true);
        // connect afterwards: should receive the buffered ask on connect
        let mut ws = connect(&handle, "secret").await;
        let got = next_server_msg(&mut ws).await;
        assert!(matches!(got, ServerMessage::ActionNeeded(a) if a.id == "a1"));
        handle.stop();
    }

    #[tokio::test]
    async fn resolve_local_broadcasts_resolved() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        let mut ws = connect(&handle, "secret").await;
        wait_for_clients(&handle, 1).await;
        handle.register_ask(ask("a1"), true);
        let _needed = next_server_msg(&mut ws).await;

        handle.resolve_local("a1", None);
        let resolved = next_server_msg(&mut ws).await;
        match resolved {
            ServerMessage::ActionResolved(r) => {
                assert_eq!(r.id, "a1");
                assert_eq!(r.resolved_by, crate::protocol::ResolvedBy::Local);
            }
            other => panic!("expected action_resolved local, got {other:?}"),
        }
        handle.stop();
    }

    #[tokio::test]
    async fn stop_is_idempotent() {
        let handle = start(ServerConfig::new("s", "secret")).await.unwrap();
        handle.stop();
        handle.stop();
        handle.stop();
    }

    #[tokio::test]
    async fn writes_and_removes_endpoint_discovery_file() {
        let root = std::env::temp_dir().join(format!(
            "gjc-notif-srv-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();

        let mut config = ServerConfig::new("sess-disc", "secret");
        config.state_root = Some(root.clone());
        let handle = start(config).await.unwrap();

        let path = crate::discovery::endpoint_path(&root, "sess-disc");
        let record = crate::discovery::read_endpoint(&path).expect("endpoint file written");
        assert_eq!(record.port, handle.addr().port());
        assert_eq!(record.token, "secret");
        assert!(record.url.starts_with("ws://127.0.0.1:"));

        handle.stop();
        assert!(crate::discovery::read_endpoint(&path).is_none(), "endpoint removed on stop");
        std::fs::remove_dir_all(&root).ok();
    }

    async fn wait_for_clients(handle: &ServerHandle, n: usize) {
        for _ in 0..200 {
            if handle.client_count() >= n {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("clients did not subscribe in time");
    }
}
