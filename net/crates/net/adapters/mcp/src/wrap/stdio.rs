//! [`StdioMcpClient`] — spawn a stdio MCP server and speak JSON-RPC 2.0 to
//! it over its stdin/stdout (`wrap/stdio.rs` in `MCP_BRIDGE_PLAN.md`).
//!
//! The transport is newline-delimited JSON: each request/notification is one
//! line written to the child's stdin; each response/notification is one line
//! read from its stdout. A background reader task demultiplexes stdout —
//! routing responses to the awaiting caller by JSON-RPC `id`, forwarding
//! `tools/list_changed` notifications to subscribers, and politely rejecting
//! any (unsupported) server-initiated request. A background writer task is
//! the only writer of stdin, so every line goes out whole.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use super::invoke::CallHold;
use super::McpError;
use crate::spec::{
    self, CallToolParams, CallToolResult, Implementation, InitializeParams, InitializeResult,
    JsonRpcError, JsonRpcNotification, JsonRpcRequest, ListToolsResult, Tool, METHOD_NOT_FOUND,
};

/// Depth of the `tools/list_changed` broadcast. Small: subscribers only need
/// "something changed, re-read `tools/list`", not a lossless event log.
const LIST_CHANGED_CAP: usize = 16;

/// A running, connected stdio MCP server. Dropping it, or calling
/// [`shutdown`](Self::shutdown), kills the child process and ends the reader
/// and writer tasks.
pub struct StdioMcpClient {
    inner: Arc<Inner>,
    client_info: Implementation,
    /// Reader task handle. Aborted by [`Self::shutdown`]; otherwise it ends
    /// on stdout EOF.
    reader: JoinHandle<()>,
    /// Writer task handle. Aborted by [`Self::shutdown`]; otherwise it ends
    /// when the last frame sender (held by [`Inner`]) is gone, or on a write
    /// error.
    writer: JoinHandle<()>,
    /// Kept so the child lives as long as the client, and killed by
    /// [`Self::shutdown`] (and by `kill_on_drop` with this struct). `None`
    /// only for a client built over in-memory pipes in tests.
    child: parking_lot::Mutex<Option<Child>>,
}

/// One framed message for the writer task, and where it reports the write.
struct Frame {
    line: String,
    /// `None`: nobody waits for it, and it is written all the same.
    written: Option<oneshot::Sender<std::io::Result<()>>>,
}

/// Frames queued ahead of the writer. Small: each caller waits for its own
/// frame's write anyway, so this only bounds what cancelled callers leave.
const FRAME_QUEUE: usize = 32;

/// In-flight requests, and whether any more can be answered.
#[derive(Default)]
struct Pending {
    /// Set when the reader exits. No response can arrive after that, so a
    /// request is refused instead of registered (MCP-07). Under the same
    /// lock as `waiting`, so no request registers after the reader's final
    /// clear.
    closed: bool,
    /// Keyed by the id we assigned, awaiting a response.
    waiting: HashMap<i64, oneshot::Sender<Result<Value, JsonRpcError>>>,
    /// What to let go of when the server answers a call that nobody waits for
    /// any more. It was told to stop, and may not have.
    given_up: HashMap<i64, CallHold>,
}

type PendingTable = parking_lot::Mutex<Pending>;

/// Shared state the client methods and the reader task both touch.
struct Inner {
    /// The writer task's queue: the only way to the server's stdin.
    frames: mpsc::Sender<Frame>,
    /// In-flight requests. A synchronous lock, never held across an await,
    /// so a [`PendingSlot`] can release its entry from `Drop`.
    pending: PendingTable,
    next_id: AtomicI64,
    /// Fires once per `notifications/tools/list_changed` from the server.
    list_changed_tx: broadcast::Sender<()>,
    /// Flips to `true` when the reader task ends (server stdout closed — a
    /// clean exit or a crash). Backs [`StdioMcpClient::closed`].
    closed_tx: watch::Sender<bool>,
}

impl Inner {
    /// The connection is over: fail every outstanding request (dropping the
    /// senders resolves each awaiting `rx` to a transport error rather than
    /// hanging forever), refuse new ones, and signal closure.
    ///
    /// The table is closed in the same critical section as it is cleared,
    /// so a request that has not registered yet is refused rather than left
    /// waiting (MCP-07).
    fn close(&self) {
        {
            let mut pending = self.pending.lock();
            pending.closed = true;
            pending.waiting.clear();
            pending.given_up.clear();
        }
        // Signal closure so a driver can withdraw the wrapped tools. Use
        // `send_replace`, not `send`: `send` drops the value when there are no
        // receivers, so if the server exits before anyone calls `closed()` the
        // stored value would stay `false` and a later `closed()` would wait on
        // `changed()` forever (the sender lives as long as the client, so it
        // never resolves). `send_replace` always stores `true`, so a later
        // `subscribe()` observes it immediately.
        self.closed_tx.send_replace(true);
    }

    /// Write one framed JSON message (line + `\n`) to the server's stdin.
    ///
    /// The writer task performs the write (MCP-04). A caller cancelled while
    /// waiting here no longer cancels a half-written frame: the writer
    /// finishes every frame it starts, so the next message never lands on
    /// an unterminated fragment.
    async fn write_line(&self, line: String) -> Result<(), McpError> {
        let (written, outcome) = oneshot::channel();
        self.frames
            .send(Frame {
                line,
                written: Some(written),
            })
            .await
            .map_err(|_| stdin_closed())?;
        match outcome.await {
            Ok(result) => result.map_err(McpError::Io),
            Err(_) => Err(stdin_closed()),
        }
    }
}

/// Whether a program needs this variable to start, wherever it runs.
fn is_basic_env(name: &str) -> bool {
    const BASIC: &[&str] = &[
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "SHELL",
        "LANG",
        "TZ",
        "TMPDIR",
        "TEMP",
        "TMP",
        // Windows.
        "SYSTEMROOT",
        "SYSTEMDRIVE",
        "WINDIR",
        "COMSPEC",
        "PATHEXT",
        "USERPROFILE",
        "USERNAME",
        "APPDATA",
        "LOCALAPPDATA",
        "PROGRAMDATA",
        "PROGRAMFILES",
        "PROGRAMFILES(X86)",
        "NUMBER_OF_PROCESSORS",
        "PROCESSOR_ARCHITECTURE",
    ];
    let name = name.to_ascii_uppercase();
    BASIC.contains(&name.as_str()) || name.starts_with("LC_")
}

impl StdioMcpClient {
    /// Spawn `program args…` as a stdio MCP server and connect. `envs` are
    /// added to the child's environment — this is where a wrapped tool's
    /// credentials live, on the owning machine, never transiting the mesh.
    ///
    /// The returned client is connected but **not** initialized; call
    /// [`initialize`](Self::initialize) before any `tools/*` call.
    pub async fn spawn(
        program: &str,
        args: &[String],
        envs: &[(String, String)],
        client_info: Implementation,
    ) -> Result<Self, McpError> {
        Self::spawn_command(Command::new(program), args, envs, client_info)
    }

    /// [`Self::spawn`], but of this process's environment the server gets
    /// only what programs need to start. A shell often holds secrets that
    /// have nothing to do with the server.
    pub async fn spawn_with_minimal_env(
        program: &str,
        args: &[String],
        envs: &[(String, String)],
        client_info: Implementation,
    ) -> Result<Self, McpError> {
        let mut cmd = Command::new(program);
        cmd.env_clear();
        cmd.envs(std::env::vars_os().filter(|(name, _)| name.to_str().is_some_and(is_basic_env)));
        Self::spawn_command(cmd, args, envs, client_info)
    }

    fn spawn_command(
        mut cmd: Command,
        args: &[String],
        envs: &[(String, String)],
        client_info: Implementation,
    ) -> Result<Self, McpError> {
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // The server's own logs go to our stderr. Credentials stay in
            // the child on this machine; nothing here transits the mesh.
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().map_err(McpError::Spawn)?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| McpError::Transport("child stdin pipe missing".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| McpError::Transport("child stdout pipe missing".into()))?;

        Ok(Self::from_transport(
            stdout,
            stdin,
            Some(child),
            client_info,
        ))
    }

    /// Connect over an already-open transport: `stdout` is what the server
    /// writes, `stdin` what it reads. [`spawn`](Self::spawn) passes a child's
    /// pipes; tests pass in-memory ones.
    fn from_transport<R, W>(
        stdout: R,
        stdin: W,
        child: Option<Child>,
        client_info: Implementation,
    ) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let (frames, queue) = mpsc::channel(FRAME_QUEUE);
        let writer = tokio::spawn(write_loop(stdin, queue));
        let inner = Arc::new(Inner {
            frames,
            pending: parking_lot::Mutex::new(Pending::default()),
            next_id: AtomicI64::new(1),
            list_changed_tx: broadcast::channel(LIST_CHANGED_CAP).0,
            closed_tx: watch::channel(false).0,
        });
        let reader = tokio::spawn(read_loop(Arc::clone(&inner), stdout));

        Self {
            inner,
            client_info,
            reader,
            writer,
            child: parking_lot::Mutex::new(child),
        }
    }

    /// Perform the MCP `initialize` handshake: send our identity + the pinned
    /// protocol version, then the required `notifications/initialized`. Must
    /// be called once before any tool call.
    pub async fn initialize(&self) -> Result<InitializeResult, McpError> {
        let params = InitializeParams::new(self.client_info.clone());
        let result: InitializeResult = self
            .request(spec::method::INITIALIZE, Some(to_value(&params)?))
            .await?;
        // The spec requires the client to notify the server once ready.
        self.notify(spec::method::INITIALIZED, None).await?;
        Ok(result)
    }

    /// Read the server's advertised tools (`tools/list`).
    ///
    /// v0 reads a single page; `next_cursor` pagination lands with the
    /// descriptor-lowering slice (Phase 1). A conforming small-mesh server
    /// returns everything in one page.
    pub async fn list_tools(&self) -> Result<Vec<Tool>, McpError> {
        let result: ListToolsResult = self.request(spec::method::TOOLS_LIST, None).await?;
        Ok(result.tools)
    }

    /// Invoke a tool (`tools/call`). A returned `Ok(result)` with
    /// `result.is_error == true` is a **tool-level** failure the tool
    /// reported in-band; an `Err(McpError::Protocol(..))` is a JSON-RPC
    /// protocol failure. Callers (and the nRPC bridge) must keep them apart.
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
    ) -> Result<CallToolResult, McpError> {
        self.call_tool_with(name, arguments, None).await
    }

    /// [`Self::call_tool`], keeping `hold` until the server has answered.
    pub(super) async fn call_tool_with(
        &self,
        name: &str,
        arguments: Value,
        hold: Option<CallHold>,
    ) -> Result<CallToolResult, McpError> {
        let params = CallToolParams {
            name: name.to_string(),
            arguments,
        };
        let params = Some(to_value(&params)?);
        let value = self
            .request_raw(spec::method::TOOLS_CALL, params, hold)
            .await?;
        serde_json::from_value(value).map_err(McpError::Decode)
    }

    /// Subscribe to `tools/list_changed` notifications — each recv means
    /// "the tool set changed, re-read `list_tools`". Backed by a broadcast
    /// channel, so a lagging subscriber may miss intermediate signals but
    /// always learns that *a* change occurred.
    pub fn subscribe_list_changed(&self) -> broadcast::Receiver<()> {
        self.inner.list_changed_tx.subscribe()
    }

    /// Resolve when the wrapped server's stdout closes — a clean exit or a
    /// crash. A driver can `select!` on this to withdraw the wrapped tools the
    /// moment the server dies, rather than leaving stale capabilities up.
    /// Returns immediately if it has already closed.
    pub async fn closed(&self) {
        let mut rx = self.inner.closed_tx.subscribe();
        if *rx.borrow() {
            return;
        }
        // Resolves when the reader sends `true` on exit, or (defensively) if
        // the sender is dropped.
        let _ = rx.changed().await;
    }

    /// Stop the wrapped server now, however many references to this client
    /// remain (MCP-03): kill the child, fail every outstanding request with
    /// a transport error, refuse new ones, and end the reader and writer
    /// tasks. [`closed`](Self::closed) resolves. Idempotent.
    ///
    /// Dropping the last reference does the same. A publication's tool
    /// handlers, and any clone a caller took through
    /// [`PublicationHandle::client`](super::PublicationHandle::client), keep
    /// the client alive, so withdrawing or dropping the publication calls
    /// this rather than relying on the last reference: a hung call held one
    /// for as long as it hung.
    pub fn shutdown(&self) {
        if let Some(child) = self.child.lock().as_mut() {
            // Best effort: an error means the child has already exited.
            let _ = child.start_kill();
        }
        self.reader.abort();
        self.writer.abort();
        self.inner.close();
    }

    /// Send a fire-and-forget notification (no response expected).
    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), McpError> {
        let note = JsonRpcNotification::new(method, params);
        let line = serde_json::to_string(&note).map_err(McpError::Decode)?;
        self.inner.write_line(line).await
    }

    /// Send a request and await its typed result.
    async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<T, McpError> {
        let value = self.request_raw(method, params, None).await?;
        serde_json::from_value(value).map_err(McpError::Decode)
    }

    /// Send a request and await the raw JSON `result` value (or the mapped
    /// JSON-RPC error).
    async fn request_raw(
        &self,
        method: &str,
        params: Option<Value>,
        hold: Option<CallHold>,
    ) -> Result<Value, McpError> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.inner.pending.lock();
            // MCP-07: once the reader has gone, nothing can answer. A
            // request written to a server that closed its stdout but
            // still reads its stdin used to wait forever.
            if pending.closed {
                return Err(McpError::Transport(
                    "connection closed: the server's stdout has ended".into(),
                ));
            }
            pending.waiting.insert(id, tx);
        }
        // MCP-05: the slot owns the entry from here on, so every way out of
        // this future releases it: an error, an answer, and a caller that
        // times out or drops the call before or after it was written. Only
        // a reply or the connection's end used to.
        let _slot = PendingSlot {
            inner: &self.inner,
            id,
            cancellable: method == spec::method::TOOLS_CALL,
            hold,
        };

        let req = JsonRpcRequest::new(id, method, params);
        let line = serde_json::to_string(&req).map_err(McpError::Decode)?;
        self.inner.write_line(line).await?;

        match rx.await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(rpc_err)) => Err(McpError::Protocol(rpc_err)),
            // Sender dropped without sending → the reader tore down (server
            // exited / stdout closed) before this request was answered.
            Err(_) => Err(McpError::Transport(
                "connection closed before response".into(),
            )),
        }
    }
}

/// One request's entry in the pending table, removed when the request's
/// future ends, however it ends (MCP-05). The reader removes an answered
/// entry first; removing an absent id is a no-op.
struct PendingSlot<'a> {
    inner: &'a Arc<Inner>,
    id: i64,
    /// Tell the server when the request is given up unanswered, so it can
    /// stop the work. Tool calls only: `initialize` may not be cancelled,
    /// and the rest are short.
    cancellable: bool,
    /// Kept until the server has answered.
    hold: Option<CallHold>,
}

impl PendingSlot<'_> {
    /// Keep the hold of a call that was given up until the server answers it, or
    /// for as long as the hold says.
    fn keep_hold(&mut self) {
        let Some(hold) = self.hold.take() else { return };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (inner, id, at_most) = (Arc::downgrade(self.inner), self.id, hold.at_most);
        {
            let mut pending = self.inner.pending.lock();
            if pending.closed {
                return;
            }
            pending.given_up.insert(id, hold);
        }
        runtime.spawn(async move {
            tokio::time::sleep(at_most).await;
            if let Some(inner) = inner.upgrade() {
                inner.pending.lock().given_up.remove(&id);
            }
        });
    }
}

impl Drop for PendingSlot<'_> {
    fn drop(&mut self) {
        let unanswered = self.inner.pending.lock().waiting.remove(&self.id).is_some();
        if !(unanswered && self.cancellable) {
            return;
        }
        // Before the server hears of it, or its answer could come first.
        self.keep_hold();
        let params = serde_json::json!({ "requestId": self.id });
        let note = JsonRpcNotification::new(spec::method::CANCELLED, Some(params));
        if let Ok(line) = serde_json::to_string(&note) {
            // Best effort: a full queue means the server is not reading.
            let _ = self.inner.frames.try_send(Frame {
                line,
                written: None,
            });
        }
    }
}

/// Serialize a value into JSON, mapping the error into [`McpError::Decode`].
fn to_value<T: serde::Serialize>(v: &T) -> Result<Value, McpError> {
    serde_json::to_value(v).map_err(McpError::Decode)
}

impl Drop for StdioMcpClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The error for a frame the writer will never write: its task has ended,
/// after a write error or with the client.
fn stdin_closed() -> McpError {
    McpError::Transport("the server's stdin is closed".into())
}

/// The writer task: the only writer of the server's stdin (MCP-04).
///
/// Writes each queued frame whole: line, newline, flush. A frame is written
/// to the end once started, whether or not its caller is still waiting, so a
/// cancelled request cannot leave a fragment for the next message to land
/// on. A frame whose caller left before it was started is never sent. After
/// a failed write the framing of the stream is unknown, so the writer stops
/// for good and every later write fails.
async fn write_loop<W: AsyncWrite + Unpin>(mut stdin: W, mut frames: mpsc::Receiver<Frame>) {
    while let Some(Frame { line, written }) = frames.recv().await {
        if written.as_ref().is_some_and(oneshot::Sender::is_closed) {
            continue;
        }
        let result = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await
        }
        .await;
        let failed = result.is_err();
        if let Some(written) = written {
            let _ = written.send(result);
        }
        if failed {
            break;
        }
    }
}

/// Upper bound on a single stdout line (one JSON-RPC message) from the wrapped
/// server. A well-behaved MCP server's messages are far smaller; the cap exists
/// only so a malicious or buggy server that streams an unbounded line *without*
/// a newline can't grow the read buffer until the wrapping node runs out of
/// memory. An over-length line is drained and discarded, not buffered.
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;

/// The background reader: demultiplex the server's stdout until EOF.
async fn read_loop<R: AsyncRead + Unpin>(inner: Arc<Inner>, stdout: R) {
    let mut reader = BufReader::new(stdout);
    let mut buf: Vec<u8> = Vec::new();
    loop {
        // Bounded line read: `next_line()` would accumulate an unbounded String
        // for a newline-less flood, so frame lines ourselves with a byte cap.
        match read_capped_line(&mut reader, &mut buf, MAX_LINE_BYTES).await {
            // A complete line within the cap.
            Ok(Some(true)) => {
                let Ok(line) = std::str::from_utf8(&buf) else {
                    continue; // non-UTF-8 stdout noise — ignore, don't tear down
                };
                if line.trim().is_empty() {
                    continue;
                }
                dispatch_line(&inner, line).await;
            }
            // A line that exceeded the cap — discard it (its awaiting call, if
            // any, times out) and keep the connection up rather than OOM.
            Ok(Some(false)) => continue,
            // EOF (`None`) or a read error — either way the server is gone.
            Ok(None) | Err(_) => break,
        }
    }
    inner.close();
}

/// Read one `\n`-terminated line (newline stripped) into `buf`, buffering at
/// most `max` bytes. Bytes of a line that exceeds `max` are drained and
/// discarded up to its terminating newline (or EOF), so memory stays bounded
/// regardless of what the wrapped server emits.
///
/// Returns `Ok(Some(true))` for a line within the cap (`buf` holds it),
/// `Ok(Some(false))` for an over-length line (`buf` holds only its capped
/// prefix, meant to be ignored), or `Ok(None)` at EOF with nothing pending.
async fn read_capped_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max: usize,
) -> std::io::Result<Option<bool>> {
    buf.clear();
    let mut within_cap = true;
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            // EOF: emit a trailing unterminated line if we accumulated one.
            return if buf.is_empty() && within_cap {
                Ok(None)
            } else {
                Ok(Some(within_cap))
            };
        }
        // How many bytes of this chunk belong to the current line, how many to
        // consume from the reader, and whether the line terminates here.
        let (line_bytes, consume, done) = match chunk.iter().position(|&b| b == b'\n') {
            Some(nl) => (nl, nl + 1, true),
            None => (chunk.len(), chunk.len(), false),
        };
        // Copy up to `max` bytes; once over the cap, keep draining the rest of
        // the line (advancing the reader) but stop growing `buf`.
        if within_cap {
            let room = max.saturating_sub(buf.len());
            if line_bytes > room {
                buf.extend_from_slice(&chunk[..room]);
                within_cap = false;
            } else {
                buf.extend_from_slice(&chunk[..line_bytes]);
            }
        }
        reader.consume(consume);
        if done {
            return Ok(Some(within_cap));
        }
    }
}

/// A loosely-typed inbound message, classified by which fields are present.
#[derive(serde::Deserialize)]
struct Incoming {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<JsonRpcError>,
}

/// Classify and act on one inbound line.
async fn dispatch_line(inner: &Arc<Inner>, line: &str) {
    let msg: Incoming = match serde_json::from_str(line) {
        Ok(m) => m,
        // Not JSON-RPC (e.g. a server that prints stray text to stdout) —
        // ignore rather than tearing the connection down.
        Err(_) => return,
    };

    match (msg.method, msg.id) {
        // Server-initiated request (method + id). The bridge is a pure
        // request/response client; reject sampling / elicitation politely so
        // the server isn't left waiting.
        //
        // Reply OFF the read path. The reader is the *sole* drainer of the
        // child's stdout; if it blocked here writing to a full stdin (while the
        // child is itself blocked writing a full stdout, not reading stdin),
        // both pipes would wedge — a two-pipe deadlock hanging every in-flight
        // request. Spawning keeps the reader draining; `write_line` still
        // goes through the one writer task, so replies and client requests can't
        // interleave mid-line.
        (Some(_method), Some(id)) => {
            let inner = Arc::clone(inner);
            tokio::spawn(async move { reply_method_not_found(&inner, id).await });
        }
        // Notification (method, no id).
        (Some(method), None) => {
            if method == spec::method::TOOLS_LIST_CHANGED {
                let _ = inner.list_changed_tx.send(());
            }
            // Other notifications are not part of the compat tier — ignore.
        }
        // Response to one of our requests (id, no method).
        (None, Some(id)) => match id.as_i64() {
            Some(id) => {
                let answered = {
                    let mut pending = inner.pending.lock();
                    pending.given_up.remove(&id);
                    pending.waiting.remove(&id)
                };
                if let Some(tx) = answered {
                    let payload = match msg.error {
                        Some(err) => Err(err),
                        None => Ok(msg.result.unwrap_or(Value::Null)),
                    };
                    let _ = tx.send(payload);
                }
                // An unmatched integer id (a duplicate or already-resolved
                // response) is benign — ignore it.
            }
            // We only ever send integer ids, so a non-integer response id is a
            // protocol violation. It can never match a pending call, so that
            // call would hang forever waiting for its real reply — fail every
            // in-flight call instead (each `rx` resolves to a transport error).
            None => inner.pending.lock().waiting.clear(),
        },
        // Neither method nor id — malformed; ignore.
        (None, None) => {}
    }
}

/// Reply to an unsupported server-initiated request with JSON-RPC
/// `method not found`, echoing the request id verbatim.
async fn reply_method_not_found(inner: &Arc<Inner>, id: Value) {
    let reply = serde_json::json!({
        "jsonrpc": spec::JSONRPC_VERSION,
        "id": id,
        "error": {
            "code": METHOD_NOT_FOUND,
            "message": "server-initiated requests are not supported by the Net MCP bridge",
        }
    });
    // Best-effort: if the pipe is gone the connection is ending anyway.
    if let Ok(line) = serde_json::to_string(&reply) {
        let _ = inner.write_line(line).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read_line(reader: &mut (impl AsyncBufReadExt + Unpin), max: usize) -> Option<String> {
        let mut buf = Vec::new();
        match read_capped_line(reader, &mut buf, max).await.unwrap() {
            Some(true) => Some(String::from_utf8(buf).unwrap()),
            Some(false) => None, // over-length line: caller discards it
            None => Some("<EOF>".to_string()),
        }
    }

    #[tokio::test]
    async fn capped_reader_frames_lines_within_the_cap() {
        let data = b"hello\nworld\n".to_vec();
        let mut r = BufReader::new(&data[..]);
        assert_eq!(read_line(&mut r, 64).await.as_deref(), Some("hello"));
        assert_eq!(read_line(&mut r, 64).await.as_deref(), Some("world"));
        assert_eq!(read_line(&mut r, 64).await.as_deref(), Some("<EOF>"));
    }

    #[tokio::test]
    async fn capped_reader_discards_an_overlong_line_and_recovers() {
        // F7: an over-length line (no attacker can grow the buffer past `max`)
        // is dropped, and the *next* line still frames correctly — proving the
        // overlong line's terminating newline was consumed, not left to corrupt
        // the following message.
        let data = b"ok\nTHIS-LINE-IS-WAY-TOO-LONG\nnext\n".to_vec();
        let mut r = BufReader::new(&data[..]);
        assert_eq!(read_line(&mut r, 8).await.as_deref(), Some("ok"));
        // "THIS-LINE-IS-WAY-TOO-LONG" is 25 bytes > 8 → discarded (None here).
        assert_eq!(read_line(&mut r, 8).await, None);
        assert_eq!(read_line(&mut r, 8).await.as_deref(), Some("next"));
        assert_eq!(read_line(&mut r, 8).await.as_deref(), Some("<EOF>"));
    }

    #[tokio::test]
    async fn capped_reader_emits_a_trailing_unterminated_line() {
        // A final line with no newline is still delivered (within the cap).
        let data = b"tail-no-newline".to_vec();
        let mut r = BufReader::new(&data[..]);
        assert_eq!(
            read_line(&mut r, 64).await.as_deref(),
            Some("tail-no-newline")
        );
        assert_eq!(read_line(&mut r, 64).await.as_deref(), Some("<EOF>"));
    }

    #[tokio::test]
    async fn capped_reader_bounds_a_newlineless_flood() {
        // The core property: a long run of bytes with NO newline is bounded to
        // `max`, never buffered whole (an OOM without the cap).
        let data = vec![b'x'; 10_000];
        let mut r = BufReader::new(&data[..]);
        // Over the cap → discarded, reported as an over-length line.
        assert_eq!(read_line(&mut r, 16).await, None);
        assert_eq!(read_line(&mut r, 16).await.as_deref(), Some("<EOF>"));
    }
}

/// The client against an in-memory "server": the test holds the server's end
/// of both pipes and decides what it reads and answers.
#[cfg(test)]
mod transport_tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::DuplexStream;

    /// What the test holds: the server's stdin (what the client wrote) and
    /// its stdout (what the client reads).
    struct Server {
        stdin: BufReader<DuplexStream>,
        stdout: DuplexStream,
    }

    impl Server {
        /// The next line the client wrote, as JSON.
        async fn read_request(&mut self) -> Value {
            let mut line = String::new();
            let n = tokio::time::timeout(Duration::from_secs(5), self.stdin.read_line(&mut line))
                .await
                .expect("the client wrote a line")
                .expect("read the server's stdin");
            assert!(n > 0, "the client closed the server's stdin");
            serde_json::from_str(&line).expect("each line the client writes is one JSON message")
        }

        /// Answer request `request` with an empty result.
        async fn answer(&mut self, request: &Value) {
            let reply = serde_json::json!({
                "jsonrpc": spec::JSONRPC_VERSION,
                "id": request["id"],
                "result": { "tools": [] },
            });
            self.stdout
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .expect("write the server's stdout");
        }
    }

    /// A connected client whose stdin pipe holds `stdin_capacity` bytes.
    fn connect(stdin_capacity: usize) -> (StdioMcpClient, Server) {
        let (client_stdin, server_stdin) = tokio::io::duplex(stdin_capacity);
        let (server_stdout, client_stdout) = tokio::io::duplex(64 * 1024);
        let client = StdioMcpClient::from_transport(
            client_stdout,
            client_stdin,
            None,
            Implementation {
                name: "transport-test".to_string(),
                version: "0.0.0".to_string(),
            },
        );
        let server = Server {
            stdin: BufReader::new(server_stdin),
            stdout: server_stdout,
        };
        (client, server)
    }

    fn pending(client: &StdioMcpClient) -> usize {
        client.inner.pending.lock().waiting.len()
    }

    /// MCP-05: a request whose caller gives up leaves nothing behind, whether
    /// it was abandoned before its line was written or while waiting for an
    /// answer that never comes. Each used to stay in the pending table until
    /// the connection ended.
    #[tokio::test]
    async fn an_abandoned_request_releases_its_pending_entry() {
        // A pipe too small for the request: the write blocks, the server is
        // not reading, and the caller gives up mid-write.
        let (client, _server) = connect(8);
        let abandoned = tokio::time::timeout(Duration::from_millis(100), client.list_tools()).await;
        assert!(abandoned.is_err(), "the premise: the write cannot finish");
        assert_eq!(pending(&client), 0, "a request abandoned mid-write");

        // The request reaches the server, which never answers it.
        let (client, mut server) = connect(64 * 1024);
        let waiting = tokio::spawn(async move {
            let abandoned =
                tokio::time::timeout(Duration::from_millis(200), client.list_tools()).await;
            (client, abandoned.is_err())
        });
        let request = server.read_request().await;
        assert_eq!(request["method"], spec::method::TOOLS_LIST);
        let (client, timed_out) = waiting.await.expect("the caller ran");
        assert!(timed_out, "the premise: no answer came");
        assert_eq!(pending(&client), 0, "a request abandoned unanswered");

        // The connection still works: the next request is answered.
        let next = tokio::spawn(async move {
            let tools = client.list_tools().await;
            (client, tools)
        });
        let request = server.read_request().await;
        server.answer(&request).await;
        let (client, tools) = next.await.expect("the caller ran");
        assert!(tools.expect("answered").is_empty());
        assert_eq!(pending(&client), 0);
    }

    /// MCP-07: a request made after the server's stdout ended fails at once.
    /// A server that closes stdout but keeps reading stdin used to accept
    /// the request and leave its caller waiting forever: the only reader had
    /// exited, and its final clear had already run.
    #[tokio::test]
    async fn a_request_after_stdout_closed_fails_instead_of_hanging() {
        let (client, server) = connect(64 * 1024);
        let Server { stdin, stdout } = server;
        // Still reading: the request's write would succeed.
        let _draining = tokio::spawn(async move {
            let mut lines = stdin.lines();
            while let Ok(Some(_)) = lines.next_line().await {}
        });
        drop(stdout);
        tokio::time::timeout(Duration::from_secs(5), client.closed())
            .await
            .expect("the client saw stdout close");

        let outcome = tokio::time::timeout(Duration::from_secs(2), client.list_tools())
            .await
            .expect("a request after stdout closed must not hang");
        assert!(
            matches!(outcome, Err(McpError::Transport(_))),
            "expected a transport error, got {:?}",
            outcome.map(|tools| tools.len())
        );
        assert_eq!(pending(&client), 0);
    }

    /// MCP-04: a request cancelled part way through its write does not
    /// corrupt the framing of the next one. The write ran in the caller's
    /// future, so a timeout dropped it mid-frame, and the next message was
    /// appended to the unterminated fragment: one malformed line the server
    /// could not parse, and a request it never answered.
    #[tokio::test]
    async fn a_request_cancelled_mid_write_leaves_the_framing_intact() {
        // A pipe far smaller than the request, and a server not reading yet.
        let (client, mut server) = connect(64);
        let big = serde_json::json!({ "message": "x".repeat(64 * 1024) });
        let cut =
            tokio::time::timeout(Duration::from_millis(100), client.call_tool("echo", big)).await;
        assert!(cut.is_err(), "the premise: the write is still under way");

        let next = tokio::spawn(async move {
            let tools = client.list_tools().await;
            (client, tools)
        });
        // Every line the server reads is one whole JSON message.
        let first = server.read_request().await;
        assert_eq!(first["method"], spec::method::TOOLS_CALL);
        // The server is told that the call it was cut off from is off.
        let cancelled = server.read_request().await;
        assert_eq!(cancelled["method"], spec::method::CANCELLED);
        assert_eq!(cancelled["params"]["requestId"], first["id"]);
        let second = server.read_request().await;
        assert_eq!(second["method"], spec::method::TOOLS_LIST);
        server.answer(&second).await;
        let (_client, tools) = tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .expect("the next request is answered")
            .expect("the caller ran");
        assert!(tools.expect("answered").is_empty());
    }

    /// A call that its caller gave up counts as running until the server is done
    /// with it, or the calls that run at once would have no limit: a server may
    /// go on with one that was cancelled.
    #[tokio::test]
    async fn a_call_that_was_given_up_is_held_until_the_server_answers() {
        let (client, mut server) = connect(64 * 1024);
        let client = Arc::new(client);
        let held = Arc::new(());
        let give_up = async |at_most| {
            let hold = CallHold::new(Arc::clone(&held), at_most);
            let call = client.call_tool_with("slow", Value::Null, Some(hold));
            let given_up = tokio::time::timeout(Duration::from_millis(50), call).await;
            assert!(given_up.is_err(), "the premise: no answer came");
        };
        let until_free = async || {
            let free = async {
                while Arc::strong_count(&held) > 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), free).await
        };
        give_up(Duration::from_secs(60)).await;
        let call = server.read_request().await;
        assert_eq!(
            server.read_request().await["method"],
            spec::method::CANCELLED
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(Arc::strong_count(&held), 2, "the server still works on it");
        server.answer(&call).await;
        until_free().await.expect("answered");

        // One that stops says nothing, and one that ends answers nothing.
        give_up(Duration::from_millis(100)).await;
        until_free().await.expect("long enough");
        give_up(Duration::from_secs(60)).await;
        client.shutdown();
        until_free().await.expect("the server is gone");
    }

    /// MCP-03: `shutdown` ends the connection whatever else holds the
    /// client: a call waiting on a server that never answers (and never
    /// closes its stdout) fails at once, and later calls are refused.
    #[tokio::test]
    async fn shutdown_fails_a_hung_call_and_refuses_new_ones() {
        let (client, mut server) = connect(64 * 1024);
        let client = Arc::new(client);
        let hung = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.call_tool("slow", serde_json::json!({})).await }
        });
        let request = server.read_request().await;
        assert_eq!(request["method"], spec::method::TOOLS_CALL);

        client.shutdown();
        let outcome = tokio::time::timeout(Duration::from_secs(5), hung)
            .await
            .expect("the hung call ends with the shutdown")
            .expect("the caller ran");
        assert!(matches!(outcome, Err(McpError::Transport(_))));
        tokio::time::timeout(Duration::from_secs(5), client.closed())
            .await
            .expect("closed() resolves");
        assert!(matches!(
            client.list_tools().await,
            Err(McpError::Transport(_))
        ));
        assert_eq!(pending(&client), 0);
    }
}
