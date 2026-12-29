//! Bounded H1 ASGI proof with demand-driven request and streamed response bodies.
use bytes::Bytes;
use eggserve_primitives::canonical::{
    Response, ResponseBody, ResponseStream, ResponseStreamError, StatusCode,
};
use eggserve_primitives::request_body_error::RequestBodyError;
use eggserve_primitives::{RequestBodyPolicy, RequestHead};
use eggserve_server::{Request, RuntimeConfig, Server, Service, ServiceError, ServiceFuture};
use futures_core::Stream;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

const MAX_HEADER_FIELDS: usize = 100;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BUFFER: usize = 1024 * 1024;

struct AppResponse {
    status: u16,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    body: AppBody,
}

enum AppBody {
    Buffered(Vec<u8>),
    Head(u64),
    Streaming(StreamConsumer, Option<u64>),
}

const STREAM_CHUNK: usize = 64 * 1024;
const STREAM_SLOTS: usize = 4;

#[derive(Default)]
struct StreamState {
    complete: AtomicBool,
    declared_exhausted: AtomicBool,
    writable: Mutex<Option<Py<PyAny>>>,
}

struct StreamProducer {
    tx: mpsc::Sender<Bytes>,
    state: Arc<StreamState>,
    expected: Option<u64>,
    accepted: u64,
}

struct StreamConsumer {
    rx: mpsc::Receiver<Bytes>,
    state: Arc<StreamState>,
    guard: Option<DisconnectGuard>,
    terminal: bool,
    expected: Option<u64>,
    emitted: u64,
}

impl Stream for StreamConsumer {
    type Item = Result<Bytes, ResponseStreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.terminal {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => {
                self.emitted += chunk.len() as u64;
                // A fixed-length transport may stop polling after precisely
                // the declared payload is handed to it, without polling EOF.
                // That is not an early-abort signal. This records transport
                // acceptance, not actual receipt by the peer.
                if self.expected == Some(self.emitted) {
                    self.state.declared_exhausted.store(true, Ordering::Release);
                    if let Some(guard) = &mut self.guard {
                        guard.armed = false;
                    }
                }
                let callback = self
                    .state
                    .writable
                    .lock()
                    .ok()
                    .and_then(|mut slot| slot.take());
                if let (Some(callback), Some(guard)) = (callback, &self.guard) {
                    enqueue_callback(&guard.runtime, callback);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(None) => {
                self.terminal = true;
                if self.state.complete.load(Ordering::Acquire) {
                    if let Some(guard) = &mut self.guard {
                        guard.armed = false;
                    }
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Err(ResponseStreamError::new("application failed"))))
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

fn enqueue_callback(runtime: &tokio::runtime::Handle, callback: Py<PyAny>) {
    runtime.spawn_blocking(move || {
        Python::attach(|py| {
            let _ = callback.call0(py);
        });
    });
}

fn deliver_read(
    runtime: &tokio::runtime::Handle,
    callback: Py<PyAny>,
    kind: &'static str,
    bytes: Bytes,
) {
    runtime.spawn_blocking(move || {
        Python::attach(|py| {
            let _ = callback.call1(py, (kind, PyBytes::new(py, &bytes)));
        });
    });
}

fn request_read_error(error: RequestBodyError) -> ServiceError {
    match error {
        RequestBodyError::LimitExceeded { .. }
        | RequestBodyError::DeclaredLengthTooLarge { .. } => {
            ServiceError::rejected(413, "request body limit")
        }
        RequestBodyError::ReadTimeout => ServiceError::rejected(408, "request body timeout"),
        _ => ServiceError::rejected(400, "invalid request body"),
    }
}

type Reply = Result<AppResponse, ()>;

// A single native cancellation notification. The callback is registered on
// the owning Python loop and invoked at most once, off Tokio I/O workers.
// Registration and firing use the same short mutex, with no Python code
// executed under the lock; firing before registration is observable.
#[derive(Default)]
struct DisconnectState {
    cancelled: bool,
    registered: bool,
    callback: Option<Py<PyAny>>,
}

#[derive(Default)]
struct Disconnect {
    state: Mutex<DisconnectState>,
}

impl Disconnect {
    fn register(&self, callback: Py<PyAny>) -> PyResult<bool> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| PyRuntimeError::new_err("disconnect state poisoned"))?;
        if state.registered {
            return Err(PyRuntimeError::new_err(
                "disconnect callback already registered",
            ));
        }
        state.registered = true;
        if state.cancelled {
            return Ok(false);
        }
        state.callback = Some(callback);
        Ok(true)
    }

    fn cancelled(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.cancelled)
            .unwrap_or(true)
    }

    fn cancel(&self, runtime: &tokio::runtime::Handle) {
        let callback = {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            if state.cancelled {
                return;
            }
            state.cancelled = true;
            state.callback.take()
        };
        if let Some(callback) = callback {
            // The callback merely enqueues Event.set on the designated loop.
            // It captures no Responder and never waits for application work.
            enqueue_callback(runtime, callback);
        }
    }
}

// Covers lifecycle cancellation, timeout, dropped service futures, and
// dispatcher failure, even when Python has not registered its callback yet.
struct DisconnectGuard {
    signal: Arc<Disconnect>,
    runtime: tokio::runtime::Handle,
    armed: bool,
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        if self.armed {
            self.signal.cancel(&self.runtime);
        }
    }
}

#[pyclass]
struct Responder {
    is_head: bool,
    sender: Mutex<Option<oneshot::Sender<Reply>>>,
    disconnect: Arc<Disconnect>,
    stream: Mutex<Option<StreamProducer>>,
    read_requests: mpsc::Sender<Py<PyAny>>,
    // Held while Python owns the request, even when the HTTP waiter is gone.
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}

impl Responder {
    fn finish(&self, result: Reply) -> PyResult<()> {
        let sender = self
            .sender
            .lock()
            .map_err(|_| PyRuntimeError::new_err("response state poisoned"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("response already completed"))?;
        sender
            .send(result)
            .map_err(|_| PyRuntimeError::new_err("request no longer active"))
    }
}

#[pymethods]
impl Responder {
    #[getter]
    fn closed(&self) -> bool {
        if self.disconnect.cancelled() {
            return true;
        }
        if let Ok(stream) = self.stream.lock() {
            if let Some(producer) = stream.as_ref() {
                return producer.tx.is_closed()
                    && !producer.state.declared_exhausted.load(Ordering::Acquire);
            }
        }
        self.sender
            .lock()
            .map(|s| s.as_ref().is_none_or(|s| s.is_closed()))
            .unwrap_or(true)
    }

    fn register_disconnect(&self, callback: Py<PyAny>) -> PyResult<bool> {
        self.disconnect.register(callback)
    }

    /// Request one bounded chunk. The loop owns the callback and never
    /// blocks waiting for a network read on a Python or Tokio worker.
    fn request_read(&self, callback: Py<PyAny>) -> PyResult<bool> {
        match self.read_requests.try_send(callback) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(false),
            Err(mpsc::error::TrySendError::Full(_)) => {
                Err(PyRuntimeError::new_err("request read already pending"))
            }
        }
    }

    fn complete(
        &self,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        body: &Bound<'_, PyBytes>,
    ) -> PyResult<()> {
        if !(200..=599).contains(&status)
            || headers.len() > MAX_HEADER_FIELDS
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > MAX_HEADER_BYTES
            || body.as_bytes().len() > MAX_BUFFER
        {
            return Err(PyValueError::new_err("response exceeds supported bounds"));
        }
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::Buffered(body.as_bytes().to_vec()),
        }))
    }

    // HEAD is an adapter boundary: preserve equivalent-GET representation
    // length without fabricating payload bytes or exposing this on GET.
    fn complete_head(
        &self,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        length: u64,
    ) -> PyResult<()> {
        if !self.is_head
            || !(200..=599).contains(&status)
            || headers.len() > MAX_HEADER_FIELDS
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > MAX_HEADER_BYTES
        {
            return Err(PyValueError::new_err("invalid HEAD response"));
        }
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::Head(length),
        }))
    }

    fn start_stream(&self, status: u16, headers: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
        if !(200..=599).contains(&status)
            || headers.len() > MAX_HEADER_FIELDS
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > MAX_HEADER_BYTES
        {
            return Err(PyValueError::new_err("response exceeds supported bounds"));
        }
        // The canonical runtime owns framing. Honor one valid declared length,
        // but never accept ambiguous or caller-supplied transfer coding.
        let mut known_length = None;
        for (name, value) in &headers {
            if name.eq_ignore_ascii_case(b"transfer-encoding") {
                return Err(PyValueError::new_err("transfer coding is runtime-owned"));
            }
            if name.eq_ignore_ascii_case(b"content-length") {
                if known_length.is_some()
                    || value.is_empty()
                    || !value.iter().all(u8::is_ascii_digit)
                {
                    return Err(PyValueError::new_err("invalid stream content length"));
                }
                known_length = Some(
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|v| v.parse::<u64>().ok())
                        .ok_or_else(|| PyValueError::new_err("invalid stream content length"))?,
                );
            }
        }
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?;
        if stream.is_some() {
            return Err(PyRuntimeError::new_err("stream already started"));
        }
        let (tx, rx) = mpsc::channel(STREAM_SLOTS);
        let state = Arc::new(StreamState::default());
        if known_length == Some(0) {
            state.declared_exhausted.store(true, Ordering::Release);
        }
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::Streaming(
                StreamConsumer {
                    rx,
                    state: Arc::clone(&state),
                    guard: None,
                    terminal: false,
                    expected: known_length,
                    emitted: 0,
                },
                known_length,
            ),
        }))?;
        *stream = Some(StreamProducer {
            tx,
            state,
            expected: known_length,
            accepted: 0,
        });
        Ok(())
    }

    // On a full bounded channel arm one one-shot notification, not a blocking
    // thread. Dequeue and registration serialize the callback slot, preventing
    // a lost capacity notification between the failed reservation and arming.
    fn try_chunk(&self, chunk: &Bound<'_, PyBytes>, writable: Py<PyAny>) -> PyResult<bool> {
        if chunk.as_bytes().len() > STREAM_CHUNK {
            return Err(PyValueError::new_err("stream chunk exceeds bound"));
        }
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?;
        let producer = stream
            .as_mut()
            .ok_or_else(|| PyRuntimeError::new_err("stream not active"))?;
        let next = producer
            .accepted
            .checked_add(chunk.as_bytes().len() as u64)
            .ok_or_else(|| PyValueError::new_err("stream size overflow"))?;
        if producer.expected.is_some_and(|expected| next > expected) {
            return Err(PyValueError::new_err("stream exceeds declared length"));
        }
        let mut slot = producer
            .state
            .writable
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream wake state poisoned"))?;
        let result = match producer.tx.try_reserve() {
            Ok(permit) => {
                *slot = None;
                permit.send(Bytes::copy_from_slice(chunk.as_bytes()));
                producer.accepted = next;
                Ok(true)
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                *slot = Some(writable);
                Ok(false)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(PyRuntimeError::new_err("request no longer active"))
            }
        };
        result
    }

    fn finish_stream(&self) -> PyResult<()> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?;
        let producer = stream
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("stream not active"))?;
        if producer
            .expected
            .is_some_and(|expected| expected != producer.accepted)
        {
            return Err(PyValueError::new_err("stream shorter than declared length"));
        }
        if producer.tx.is_closed() && !producer.state.declared_exhausted.load(Ordering::Acquire) {
            return Err(PyRuntimeError::new_err("request no longer active"));
        }
        producer.state.complete.store(true, Ordering::Release);
        drop(stream.take()); // Terminal ASGI body accepted, not application task exit.
        Ok(())
    }

    // Only the owning Python supervisor calls this, after the app and its
    // cancellation cleanup have exited. Do not tie admission release to
    // Python GC: a saved send closure or exception traceback may retain us.
    fn release_app(&self) -> PyResult<()> {
        let stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?
            .take();
        let sender = self
            .sender
            .lock()
            .map_err(|_| PyRuntimeError::new_err("response state poisoned"))?
            .take();
        drop(stream);
        drop(sender);
        let permit = self
            .permit
            .lock()
            .map_err(|_| PyRuntimeError::new_err("application permit poisoned"))?
            .take();
        drop(permit);
        Ok(())
    }

    fn fail(&self) -> PyResult<()> {
        if self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?
            .take()
            .is_some()
        {
            // Closing an incomplete producer delivers one stream error, not a
            // second response. An abandoned producer behaves the same way.
            return Ok(());
        }
        self.finish(Err(()))
    }
}

struct Bridge {
    dispatcher: Arc<Py<PyAny>>,
    permits: Arc<Semaphore>,
}

fn response_from_app(
    app: AppResponse,
    mut guard: DisconnectGuard,
) -> Result<Response, ServiceError> {
    let status =
        StatusCode::new(app.status).map_err(|_| ServiceError::internal("invalid app status"))?;
    let body = match app.body {
        AppBody::Buffered(bytes) => {
            guard.armed = false;
            ResponseBody::Bytes(bytes)
        }
        AppBody::Head(length) => {
            guard.armed = false;
            ResponseBody::EmptyWithLength(length)
        }
        AppBody::Streaming(mut stream, length) => {
            if length == Some(0) {
                guard.armed = false;
            }
            stream.guard = Some(guard);
            ResponseBody::Stream(match length {
                Some(n) => ResponseStream::with_known_length(stream, n),
                None => ResponseStream::new(stream),
            })
        }
    };
    let mut response = Response::builder()
        .status(status)
        .body(body)
        .map_err(|_| ServiceError::internal("response construction"))?;
    // Never map through a dictionary or decode opaque values as UTF-8.
    for (name, value) in app.headers {
        let name =
            String::from_utf8(name).map_err(|_| ServiceError::internal("invalid header name"))?;
        response
            .head_mut()
            .headers_mut()
            .push_bytes(name, value)
            .map_err(|_| ServiceError::internal("invalid response header"))?;
    }
    Ok(response)
}

fn address(addr: Option<SocketAddr>) -> Option<(String, u16)> {
    addr.map(|a| (a.ip().to_string(), a.port()))
}

impl Service for Bridge {
    fn request_body_policy(&self, _: &RequestHead) -> RequestBodyPolicy {
        RequestBodyPolicy::Stream {
            max_bytes: MAX_BUFFER as u64,
        }
    }

    fn call(&self, request: Request) -> ServiceFuture<'_> {
        Box::pin(async move {
            let permit = Arc::clone(&self.permits)
                .try_acquire_owned()
                .map_err(|_| ServiceError::rejected(503, "application capacity"))?;
            let (head, mut body, connection, lifecycle) = request.into_parts_with_lifecycle();
            let (read_requests, mut reads) = mpsc::channel(1);
            let dispatcher = Arc::clone(&self.dispatcher);
            let (sender, mut receiver) = oneshot::channel();
            let disconnect = Arc::new(Disconnect::default());
            let guard = DisconnectGuard {
                signal: Arc::clone(&disconnect),
                runtime: tokio::runtime::Handle::current(),
                armed: true,
            };
            // Attach only to schedule work, never wait on a Python coroutine from a Tokio worker.
            let schedule = tokio::task::spawn_blocking(move || {
                Python::attach(|py| -> PyResult<()> {
                    let spec = PyDict::new(py);
                    spec.set_item("method", head.method().as_str())?;
                    spec.set_item(
                        "http_version",
                        head.version().as_str().trim_start_matches("HTTP/"),
                    )?;
                    spec.set_item("raw_path", PyBytes::new(py, head.target().path_bytes()))?;
                    spec.set_item(
                        "query_string",
                        PyBytes::new(py, head.target().query_bytes().unwrap_or_default()),
                    )?;
                    spec.set_item("scheme", connection.scheme.as_str())?;
                    spec.set_item("client", address(connection.remote_addr))?;
                    spec.set_item("server", address(connection.local_addr))?;
                    let headers = PyList::empty(py);
                    for entry in head.headers().iter() {
                        headers.append((
                            PyBytes::new(py, entry.name.as_str().to_ascii_lowercase().as_bytes()),
                            PyBytes::new(py, entry.value.as_bytes()),
                        ))?;
                    }
                    spec.set_item("headers", headers)?;
                    let responder = Py::new(
                        py,
                        Responder {
                            is_head: head.method().is_head(),
                            sender: Mutex::new(Some(sender)),
                            disconnect,
                            stream: Mutex::new(None),
                            read_requests,
                            permit: Mutex::new(Some(permit)),
                        },
                    )?;
                    dispatcher.call1(py, (spec, responder))?;
                    Ok(())
                })
            });
            let reply = tokio::select! {
                _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
                result = schedule => result.map_err(|_| ServiceError::internal("dispatcher task failed"))?
                    .map_err(|_| ServiceError::internal("dispatcher unavailable")),
            };
            reply?;
            // No prefetch: only a Python receive() demand polls the canonical
            // request body. Retain at most the remainder of one transport
            // frame, itself bounded by the canonical cumulative body limit.
            let mut remainder = Bytes::new();
            let response = loop {
                let callback = tokio::select! {
                    biased;
                    _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
                    result = &mut receiver => break result,
                    callback = reads.recv() => match callback {
                        Some(callback) => callback,
                        None => break receiver.await,
                    },
                };
                if remainder.is_empty() {
                    let result = tokio::select! {
                        biased;
                        _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
                        result = &mut receiver => {
                            deliver_read(&guard.runtime, callback, "disconnect", Bytes::new());
                            break result;
                        },
                        result = body.next_chunk() => result,
                    };
                    match result {
                        Ok(Some(chunk)) => remainder = chunk,
                        Ok(None) => {
                            deliver_read(&guard.runtime, callback, "eof", Bytes::new());
                            continue;
                        }
                        Err(error) => {
                            // No fabricated successful EOF. The canonical
                            // failed body state forces connection closure.
                            return Err(request_read_error(error));
                        }
                    }
                }
                let size = remainder.len().min(STREAM_CHUNK);
                let chunk = remainder.split_to(size);
                deliver_read(&guard.runtime, callback, "chunk", chunk);
            };
            // An early response abandons any unread input; EggServe owns
            // deciding whether the connection may safely be reused.
            // Full-duplex upload/download is not supported by this bridge.
            reads.close();
            while let Ok(callback) = reads.try_recv() {
                deliver_read(&guard.runtime, callback, "disconnect", Bytes::new());
            }
            drop(body);
            let response = response
                .map_err(|_| ServiceError::internal("application dropped response"))?
                .map_err(|_| ServiceError::internal("application failed"))?;
            response_from_app(response, guard)
        })
    }
}

#[pyclass]
struct NativeServer {
    control: eggserve_server::ServerControl,
    thread: Mutex<Option<JoinHandle<Result<(), String>>>>,
}

#[pymethods]
impl NativeServer {
    #[getter]
    fn address(&self) -> (String, u16) {
        let a = self.control.local_addr();
        (a.ip().to_string(), a.port())
    }

    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        self.control.shutdown();
        let join = self
            .thread
            .lock()
            .map_err(|_| PyRuntimeError::new_err("server state poisoned"))?
            .take();
        if let Some(thread) = join {
            py.detach(|| thread.join())
                .map_err(|_| PyRuntimeError::new_err("server thread panicked"))?
                .map_err(PyRuntimeError::new_err)?;
        }
        Ok(())
    }
}

impl Drop for NativeServer {
    fn drop(&mut self) {
        self.control.shutdown();
    }
}

#[pyfunction]
fn start_native(
    py: Python<'_>,
    dispatcher: Py<PyAny>,
    host: String,
    port: u16,
    max_tasks: usize,
) -> PyResult<NativeServer> {
    let ip = host
        .parse::<std::net::IpAddr>()
        .map_err(|_| PyValueError::new_err("host must be a numeric IP address"))?;
    if !ip.is_loopback() || !(1..=256).contains(&max_tasks) {
        return Err(PyValueError::new_err(
            "prototype requires loopback and 1..=256 app tasks",
        ));
    }
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let thread = std::thread::Builder::new()
        .name("eggdrop-io".into())
        .spawn(move || {
            let result = (|| -> Result<(), String> {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .max_blocking_threads(max_tasks)
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?;
                runtime.block_on(async {
                    let cfg = RuntimeConfig::builder()
                        .bind(SocketAddr::new(ip, port))
                        .max_connections(64)
                        .max_in_flight_requests(max_tasks)
                        .max_request_body_bytes(MAX_BUFFER as u64)
                        .handler_timeout(Duration::from_secs(10))
                        .response_write_timeout(Duration::from_secs(10))
                        .stream_chunk_size(STREAM_CHUNK)
                        .graceful_shutdown_timeout(Duration::from_secs(3))
                        .build()
                        .map_err(|e| e.to_string())?;
                    let handle = Server::builder()
                        .runtime(cfg)
                        .build()
                        .map_err(|e| e.to_string())?
                        .start_with_service(Bridge {
                            dispatcher: Arc::new(dispatcher),
                            permits: Arc::new(Semaphore::new(max_tasks)),
                        })
                        .await
                        .map_err(|e| e.to_string())?;
                    let (control, mut completion) = handle.into_parts();
                    ready_tx
                        .send(Ok(control))
                        .map_err(|_| "caller dropped startup".to_owned())?;
                    completion.wait().await.map_err(|e| e.to_string())?;
                    Ok(())
                })
            })();
            if let Err(error) = &result {
                let _ = ready_tx.try_send(Err(error.clone()));
            }
            result
        })
        .map_err(|_| PyRuntimeError::new_err("cannot start server thread"))?;
    match py.detach(move || ready_rx.recv()) {
        Ok(Ok(control)) => Ok(NativeServer {
            control,
            thread: Mutex::new(Some(thread)),
        }),
        Ok(Err(error)) => {
            let _ = py.detach(|| thread.join());
            Err(PyRuntimeError::new_err(error))
        }
        Err(_) => {
            let _ = py.detach(|| thread.join());
            Err(PyRuntimeError::new_err("server exited before readiness"))
        }
    }
}

#[pymodule(gil_used = false)]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Responder>()?;
    m.add_class::<NativeServer>()?;
    m.add_function(wrap_pyfunction!(start_native, m)?)?;
    Ok(())
}
