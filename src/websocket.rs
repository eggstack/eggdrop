use super::*;
use eggserve_primitives::header_block::HeaderBlock;
use eggserve_primitives::Scheme;
use eggserve_server::tunnel::{TunnelCapability, TunnelIo, TunnelKind};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{
    handshake::derive_accept_key,
    protocol::{frame::coding::CloseCode, CloseFrame, Role, WebSocketConfig},
    Message,
};
use tokio_tungstenite::WebSocketStream;

type Callback = Py<PyAny>;
enum Handshake {
    Accept(HeaderBlock, Callback),
    Deny,
    DenyStatus(u16),
    HttpDenial(AppResponse),
    HttpDenialFailed,
    Failed,
}
type CloseInfo = Arc<Mutex<(u16, String, bool)>>;

struct WriteCommand {
    message: Message,
    callback: Callback,
}

#[pyclass]
pub(super) struct WebSocketResponder {
    handshake: Mutex<Option<oneshot::Sender<Handshake>>>,
    writes: Mutex<Option<mpsc::Sender<WriteCommand>>>,
    reads: Mutex<Option<mpsc::Sender<Callback>>>,
    signal: Arc<Disconnect>,
    close_info: CloseInfo,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
    limits: RuntimeLimits,
    accept_key: String,
    protocols: Vec<String>,
}

impl WebSocketResponder {
    fn handshake(&self, result: Handshake) -> PyResult<()> {
        self.handshake
            .lock()
            .map_err(|_| PyRuntimeError::new_err("handshake state"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("handshake already decided"))?
            .send(result)
            .map_err(|_| PyRuntimeError::new_err("handshake closed"))
    }
}

fn value_error() -> PyErr {
    PyValueError::new_err("invalid WebSocket event")
}
fn closed_error() -> PyErr {
    PyRuntimeError::new_err("WebSocket closed")
}

#[pymethods]
impl WebSocketResponder {
    #[getter]
    fn closed(&self) -> bool {
        self.signal.cancelled()
    }

    fn register_disconnect(&self, callback: Callback) -> PyResult<bool> {
        self.signal.register(callback)
    }

    fn close_info(&self) -> PyResult<(u16, String)> {
        self.close_info
            .lock()
            .map(|v| (v.0, v.1.clone()))
            .map_err(|_| closed_error())
    }

    #[getter]
    fn peer_closed(&self) -> PyResult<bool> {
        self.close_info
            .lock()
            .map(|v| v.2)
            .map_err(|_| closed_error())
    }

    fn accept(
        &self,
        subprotocol: Option<String>,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        callback: Callback,
    ) -> PyResult<()> {
        let mut block = HeaderBlock::new();
        block
            .push_bytes("sec-websocket-accept", self.accept_key.as_bytes().to_vec())
            .map_err(|_| value_error())?;
        if let Some(protocol) = subprotocol {
            if !self.protocols.contains(&protocol) {
                return Err(value_error());
            }
            block
                .push_bytes("sec-websocket-protocol", protocol.into_bytes())
                .map_err(|_| value_error())?;
        }
        let mut count = block.iter().count();
        let mut size = block
            .iter()
            .map(|h| h.name.as_str().len() + h.value.as_bytes().len())
            .sum::<usize>();
        for (name, value) in headers {
            let name = String::from_utf8(name).map_err(|_| value_error())?;
            let lower = name.to_ascii_lowercase();
            if name != lower
                || lower.starts_with("sec-websocket-")
                || matches!(
                    lower.as_str(),
                    "upgrade"
                        | "connection"
                        | "content-length"
                        | "transfer-encoding"
                        | "host"
                        | "te"
                        | "trailer"
                        | "keep-alive"
                        | "proxy-connection"
                )
            {
                return Err(value_error());
            }
            count += 1;
            size += name.len() + value.len();
            if count > 32 || size > 8192 {
                return Err(value_error());
            }
            block.push_bytes(name, value).map_err(|_| value_error())?;
        }
        self.handshake(Handshake::Accept(block, callback))
    }

    fn deny(&self) -> PyResult<()> {
        self.handshake(Handshake::Deny)
    }

    fn deny_status(&self, status: u16) -> PyResult<()> {
        if !(200..=599).contains(&status) {
            return Err(value_error());
        }
        self.handshake(Handshake::DenyStatus(status))
    }

    fn denial_response(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        body: &Bound<'_, PyBytes>,
        streaming: bool,
    ) -> PyResult<Option<Py<Responder>>> {
        if headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(name, value)| name.len().saturating_add(value.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
        {
            return Err(value_error());
        }
        let mut block = HeaderBlock::new();
        let mut declared = None;
        for (name, value) in &headers {
            let name = std::str::from_utf8(name).map_err(|_| value_error())?;
            if name != name.to_ascii_lowercase()
                || name.starts_with("sec-websocket-")
                || matches!(
                    name,
                    "upgrade"
                        | "connection"
                        | "transfer-encoding"
                        | "host"
                        | "te"
                        | "trailer"
                        | "keep-alive"
                        | "proxy-connection"
                )
            {
                return Err(value_error());
            }
            block
                .push_bytes(name, value.clone())
                .map_err(|_| value_error())?;
            if name == "content-length" {
                if declared.is_some() || value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
                    return Err(value_error());
                }
                declared = Some(
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .ok_or_else(value_error)?,
                );
            }
        }
        if matches!(status, 204 | 205 | 304) && (streaming || !body.as_bytes().is_empty())
            || !streaming && declared.is_some_and(|n| n != body.as_bytes().len() as u64)
        {
            return Err(value_error());
        }
        let (sender, mut receiver) = oneshot::channel();
        let (read_requests, _) = mpsc::channel(1);
        let responder = Responder {
            is_head: false,
            trailer_capable: false,
            trailers: Mutex::new(None),
            limits: self.limits,
            sender: Mutex::new(Some(sender)),
            disconnect: Arc::clone(&self.signal),
            stream: Mutex::new(None),
            read_requests,
            permit: Mutex::new(None),
        };
        if streaming {
            responder.start_stream(status, headers)?;
        } else {
            responder.complete(status, headers, body)?;
        }
        let response = receiver
            .try_recv()
            .map_err(|_| closed_error())?
            .map_err(|_| closed_error())?;
        let stream = if streaming {
            Some(Py::new(py, responder)?)
        } else {
            None
        };
        self.handshake(Handshake::HttpDenial(response))?;
        Ok(stream)
    }

    fn fail_denial(&self) -> PyResult<()> {
        self.handshake(Handshake::HttpDenialFailed)
    }

    fn request_read(&self, callback: Callback) -> PyResult<bool> {
        if self.closed() {
            return Ok(false);
        }
        let slot = self.reads.lock().map_err(|_| closed_error())?;
        let Some(tx) = slot.as_ref() else {
            return Ok(false);
        };
        match tx.try_send(callback) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(false),
            Err(_) => Err(PyRuntimeError::new_err("WebSocket receive already pending")),
        }
    }

    fn send_message(
        &self,
        kind: &str,
        data: &Bound<'_, PyBytes>,
        code: u16,
        reason: String,
        callback: Callback,
    ) -> PyResult<()> {
        if self.closed() {
            return Err(closed_error());
        }
        let data = data.as_bytes();
        if data.len() > self.limits.max_websocket_message_bytes {
            return Err(value_error());
        }
        let message = match kind {
            "text" => Message::Text(std::str::from_utf8(data).map_err(|_| value_error())?.into()),
            "bytes" => Message::Binary(Bytes::copy_from_slice(data)),
            "close_empty" if data.is_empty() && reason.is_empty() => Message::Close(None),
            "close" => {
                if !(matches!(code, 1000..=1003 | 1007..=1009 | 1011..=1014 | 3000..=4999))
                    || reason.len() > 123
                    || !data.is_empty()
                {
                    return Err(value_error());
                }
                Message::Close(Some(CloseFrame {
                    code: CloseCode::from(code),
                    reason: reason.into(),
                }))
            }
            _ => return Err(value_error()),
        };
        let slot = self.writes.lock().map_err(|_| closed_error())?;
        slot.as_ref()
            .ok_or_else(closed_error)?
            .try_send(WriteCommand { message, callback })
            .map_err(|_| closed_error())
    }

    fn fail(&self) -> PyResult<()> {
        if self.handshake.lock().map_err(|_| closed_error())?.is_some() {
            self.handshake(Handshake::Failed)
        } else {
            self.writes.lock().map_err(|_| closed_error())?.take();
            Ok(())
        }
    }

    fn release_app(&self) -> PyResult<()> {
        self.handshake.lock().map_err(|_| closed_error())?.take();
        self.writes.lock().map_err(|_| closed_error())?.take();
        self.reads.lock().map_err(|_| closed_error())?.take();
        self.permit.lock().map_err(|_| closed_error())?.take();
        Ok(())
    }
}

fn token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn handshake_fields(head: &RequestHead) -> Result<(String, Vec<String>), ServiceError> {
    let bad = || ServiceError::rejected(400, "invalid WebSocket handshake");
    if head.method().as_str() != "GET" || head.version().as_str() != "HTTP/1.1" {
        return Err(bad());
    }
    let mut key = None;
    let mut version = None;
    let mut protocols = Vec::new();
    for h in head.headers().iter() {
        match h.name.as_str().to_ascii_lowercase().as_str() {
            "sec-websocket-key" => {
                let v = h.value.as_bytes();
                if key.is_some()
                    || data_encoding::BASE64
                        .decode(v)
                        .map_or(true, |b| b.len() != 16)
                {
                    return Err(bad());
                }
                key = Some(derive_accept_key(v));
            }
            "sec-websocket-version" => {
                if version.is_some() || h.value.as_bytes() != b"13" {
                    return Err(bad());
                }
                version = Some(());
            }
            "sec-websocket-protocol" => {
                let value = std::str::from_utf8(h.value.as_bytes()).map_err(|_| bad())?;
                for item in value.split(',').map(str::trim) {
                    if !token(item) || protocols.iter().any(|p| p == item) || protocols.len() >= 64
                    {
                        return Err(bad());
                    }
                    protocols.push(item.to_owned());
                }
            }
            "content-length" if h.value.as_bytes() != b"0" => return Err(bad()),
            "transfer-encoding" => return Err(bad()),
            _ => (),
        }
    }
    if version.is_none() {
        return Err(bad());
    }
    Ok((key.ok_or_else(bad)?, protocols))
}

pub(super) fn is_websocket(tunnel: &TunnelCapability) -> bool {
    tunnel.request().kind() == TunnelKind::Http1Upgrade
        && tunnel
            .request()
            .protocol()
            .is_some_and(|p| p.as_str().eq_ignore_ascii_case("websocket"))
}

impl Bridge {
    pub(super) async fn websocket(
        &self,
        request: Request,
        capability: TunnelCapability,
    ) -> Result<Response, ServiceError> {
        let (permit, _dispatch) = self.admission.acquire_websocket()?;
        let (head, body, connection, lifecycle) = request.into_parts_with_lifecycle();
        let (accept_key, protocols) = handshake_fields(&head)?;
        drop(body);
        let (sender, receiver) = oneshot::channel();
        let (writes, write_rx) = mpsc::channel(1);
        let (reads, read_rx) = mpsc::channel(1);
        let signal = Arc::new(Disconnect::default());
        let close_info = Arc::new(Mutex::new((1006, String::new(), false)));
        let info = Arc::clone(&close_info);
        let guard = DisconnectGuard {
            signal: Arc::clone(&signal),
            runtime: tokio::runtime::Handle::current(),
            armed: true,
        };
        let dispatcher = Arc::clone(&self.dispatcher);
        let limits = self.limits;
        let schedule = tokio::task::spawn_blocking(move || {
            Python::attach(|py| -> PyResult<()> {
                let scope = PyDict::new(py);
                scope.set_item("type", "websocket")?;
                scope.set_item("http_version", "1.1")?;
                scope.set_item("raw_path", PyBytes::new(py, head.target().path_bytes()))?;
                scope.set_item(
                    "query_string",
                    PyBytes::new(py, head.target().query_bytes().unwrap_or_default()),
                )?;
                scope.set_item(
                    "scheme",
                    match connection.scheme {
                        Scheme::Http => "ws",
                        Scheme::Https => "wss",
                    },
                )?;
                scope.set_item("client", address(connection.remote_addr))?;
                scope.set_item("server", address(connection.local_addr))?;
                let headers = PyList::empty(py);
                for entry in head.headers().iter() {
                    headers.append((
                        PyBytes::new(py, entry.name.as_str().to_ascii_lowercase().as_bytes()),
                        PyBytes::new(py, entry.value.as_bytes()),
                    ))?;
                }
                scope.set_item("headers", headers)?;
                scope.set_item("subprotocols", protocols.clone())?;
                let responder = Py::new(
                    py,
                    WebSocketResponder {
                        handshake: Mutex::new(Some(sender)),
                        writes: Mutex::new(Some(writes)),
                        reads: Mutex::new(Some(reads)),
                        signal,
                        close_info: info,
                        permit: Mutex::new(Some(permit)),
                        limits,
                        accept_key,
                        protocols,
                    },
                )?;
                dispatcher.call1(py, (scope, responder))?;
                Ok(())
            })
        });
        tokio::select! {
            _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
            result = schedule => result.map_err(|_| ServiceError::internal("dispatcher task failed"))?
                .map_err(|_| ServiceError::internal("dispatcher unavailable"))?,
        }
        let result = tokio::select! {
            _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
            result = receiver => result.map_err(|_| ServiceError::internal("application dropped handshake"))?,
        };
        match result {
            Handshake::Accept(headers, ready) => capability
                .accept(headers, move |io| async move {
                    run_socket(io, guard, close_info, write_rx, read_rx, ready, limits).await;
                })
                .map_err(|_| ServiceError::internal("WebSocket handshake failed")),
            Handshake::Deny => Err(ServiceError::rejected(403, "WebSocket denied")),
            Handshake::DenyStatus(status) => Response::builder()
                .status(
                    StatusCode::new(status)
                        .map_err(|_| ServiceError::internal("invalid denial"))?,
                )
                .body(ResponseBody::Bytes(Vec::new()))
                .map_err(|_| ServiceError::internal("response construction")),
            Handshake::HttpDenial(response) => {
                capability
                    .close_after_denial()
                    .map_err(|_| ServiceError::internal("WebSocket denial failed"))?;
                response_from_app(response, guard)
            }
            Handshake::HttpDenialFailed => {
                capability
                    .close_after_denial()
                    .map_err(|_| ServiceError::internal("WebSocket denial failed"))?;
                Err(ServiceError::internal("application failed"))
            }
            Handshake::Failed => Err(ServiceError::internal("application failed")),
        }
    }
}

type SocketStream = WebSocketStream<TunnelIo>;
type ReadHalf = futures_util::stream::SplitStream<SocketStream>;
type WriteHalf = futures_util::stream::SplitSink<SocketStream, Message>;

enum ReadEnd {
    Peer(u16, String),
    Invalid(u16),
    Lost,
}

async fn read_socket(
    socket: &mut ReadHalf,
    reads: &mut mpsc::Receiver<Callback>,
    runtime: &tokio::runtime::Handle,
) -> ReadEnd {
    let mut pending: Option<(&'static str, Bytes)> = None;
    let mut callback = None;
    let mut reads_open = true;
    loop {
        if callback.is_some() && pending.is_some() {
            let (kind, data) = pending.take().unwrap();
            let _ = deliver_read_task(runtime, callback.take().unwrap(), kind, data).await;
        }
        tokio::select! {
            request = reads.recv(), if reads_open && callback.is_none() => match request {
                Some(request) => callback = Some(request),
                None => { reads_open = false; pending = None; },
            },
            message = socket.next(), if pending.is_none() => match message {
                Some(Ok(Message::Text(text))) if reads_open => pending = Some(("text", Bytes::copy_from_slice(text.as_bytes()))),
                Some(Ok(Message::Binary(data))) if reads_open => pending = Some(("bytes", data)),
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => (),
                Some(Ok(Message::Close(frame))) => {
                    let (code, reason) = frame.map(|f| (u16::from(f.code), f.reason.to_string()))
                        .unwrap_or((1005, String::new()));
                    return ReadEnd::Peer(code, reason);
                }
                Some(Ok(_)) => (),
                Some(Err(error)) => {
                    use tokio_tungstenite::tungstenite::Error;
                    return match error {
                        Error::Capacity(_) => ReadEnd::Invalid(1009),
                        Error::Protocol(_) => ReadEnd::Invalid(1002),
                        Error::Utf8(_) => ReadEnd::Invalid(1007),
                        _ => ReadEnd::Lost,
                    };
                }
                None => return ReadEnd::Lost,
            },
        }
    }
}

async fn write_socket(
    socket: &mut WriteHalf,
    writes: &mut mpsc::Receiver<WriteCommand>,
    runtime: &tokio::runtime::Handle,
    timeout: Duration,
) -> bool {
    while let Some(command) = writes.recv().await {
        let closing = matches!(command.message, Message::Close(_));
        let ok = matches!(
            tokio::time::timeout(timeout, socket.send(command.message)).await,
            Ok(Ok(()))
        );
        deliver_read(
            runtime,
            command.callback,
            if ok { "ok" } else { "disconnect" },
            Bytes::new(),
        );
        if !ok || closing {
            return ok && closing;
        }
    }
    false
}

async fn run_socket(
    io: TunnelIo,
    guard: DisconnectGuard,
    close_info: CloseInfo,
    mut writes: mpsc::Receiver<WriteCommand>,
    mut reads: mpsc::Receiver<Callback>,
    ready: Callback,
    limits: RuntimeLimits,
) {
    let runtime = guard.runtime.clone();
    let config = WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(2 * limits.max_websocket_message_bytes)
        .max_message_size(Some(limits.max_websocket_message_bytes))
        .max_frame_size(Some(limits.max_websocket_message_bytes))
        .accept_unmasked_frames(false);
    let socket = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
    let (mut sink, mut stream) = socket.split();
    enqueue_callback(&runtime, ready);
    let end = {
        let reader = read_socket(&mut stream, &mut reads, &runtime);
        tokio::pin!(reader);
        tokio::select! {
            end = &mut reader => end,
            sent_close = write_socket(&mut sink, &mut writes, &runtime, Duration::from_secs_f64(limits.response_write_timeout)) => {
                if sent_close {
                    tokio::time::timeout(Duration::from_secs(1), reader).await.unwrap_or(ReadEnd::Lost)
                } else {
                    ReadEnd::Lost
                }
            }
        }
    };
    let close = match end {
        ReadEnd::Peer(code, reason) => {
            let _ = tokio::time::timeout(Duration::from_secs(1), sink.flush()).await;
            (code, reason, true)
        }
        ReadEnd::Invalid(code) => {
            let _ = tokio::time::timeout(
                Duration::from_secs(1),
                sink.send(Message::Close(Some(CloseFrame {
                    code: CloseCode::from(code),
                    reason: "".into(),
                }))),
            )
            .await;
            (code, String::new(), false)
        }
        ReadEnd::Lost => (1006, String::new(), false),
    };
    if let Ok(mut info) = close_info.lock() {
        *info = close;
    }
    drop(guard);
}
