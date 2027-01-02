//! Bounded HTTP/1.1 application bridge.
mod admission;
mod authority;
mod limits;
mod listener;
mod stream_terminal;
mod trailers;
mod websocket;

use admission::{Admission, AdmissionSnapshot};
use authority::HeaderProjection;
use limits::RuntimeLimits;
use listener::PreboundListener;
use stream_terminal::StreamTerminal;
use trailers::{TrailerProducer, TrailerReceiver};

use bytes::Bytes;
use eggserve_primitives::canonical::{
    Response, ResponseBody, ResponseStream, ResponseStreamError, StatusCode,
};
use eggserve_primitives::request_body_error::RequestBodyError;
use eggserve_primitives::{BodySource, FileRange, RequestBody, RequestBodyPolicy, RequestHead};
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
use tokio::sync::{mpsc, oneshot, Notify, OwnedSemaphorePermit};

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
    File(BodySource),
    Streaming(StreamConsumer, Option<u64>),
}

const STREAM_CHUNK: usize = 64 * 1024;
const STREAM_SLOTS: usize = 4;

#[derive(Default)]
struct StreamState {
    complete: AtomicBool,
    declared_exhausted: AtomicBool,
    writable: Mutex<Option<Py<PyAny>>>,
    stop_reading: Notify,
    abortable: Option<StreamTerminal>,
}

impl StreamState {
    fn aborted(&self) -> bool {
        self.abortable.as_ref().is_some_and(StreamTerminal::aborted)
    }
}

struct StreamProducer {
    tx: mpsc::Sender<Bytes>,
    state: Arc<StreamState>,
    expected: Option<u64>,
    accepted: u64,
}

impl Drop for StreamProducer {
    fn drop(&mut self) {
        self.state.stop_reading.notify_one();
    }
}

struct StreamConsumer {
    rx: mpsc::Receiver<Bytes>,
    state: Arc<StreamState>,
    guard: Option<DisconnectGuard>,
    terminal: bool,
    expected: Option<u64>,
    emitted: u64,
    trailers: Option<TrailerReceiver>,
}

impl StreamConsumer {
    fn aborted_result(&mut self) -> Poll<Option<Result<Bytes, ResponseStreamError>>> {
        self.terminal = true;
        self.rx.close();
        if let Some(guard) = &mut self.guard {
            guard.armed = false;
        }
        Poll::Ready(Some(Err(ResponseStreamError::new(
            "application aborted response",
        ))))
    }
}

impl Drop for StreamConsumer {
    fn drop(&mut self) {
        if let Some(terminal) = &self.state.abortable {
            terminal.consumer_gone();
        }
        if self.state.aborted() {
            if let Some(guard) = &mut self.guard {
                guard.armed = false;
            }
        }
    }
}

impl Stream for StreamConsumer {
    type Item = Result<Bytes, ResponseStreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.terminal {
            return Poll::Ready(None);
        }
        if self.state.aborted() {
            return self.aborted_result();
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => {
                self.emitted += chunk.len() as u64;
                // Fixed-length transports may stop polling at the declared length, not EOF.
                if self.expected == Some(self.emitted) {
                    if let Some(terminal) = &self.state.abortable {
                        terminal.final_handoff();
                    }
                    if self.state.aborted() {
                        return self.aborted_result();
                    }
                    self.state.declared_exhausted.store(true, Ordering::Release);
                    if let Some(guard) = &mut self.guard {
                        guard.armed = false;
                    }
                }
                if self.state.aborted() {
                    return self.aborted_result();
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
                if self.state.aborted() {
                    return self.aborted_result();
                }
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
    let _ = deliver_read_task(runtime, callback, kind, bytes);
}

fn deliver_read_task(
    runtime: &tokio::runtime::Handle,
    callback: Py<PyAny>,
    kind: &'static str,
    bytes: Bytes,
) -> tokio::task::JoinHandle<()> {
    runtime.spawn_blocking(move || {
        Python::attach(|py| {
            let _ = callback.call1(py, (kind, PyBytes::new(py, &bytes)));
        });
    })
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

struct RequestReader {
    body: RequestBody,
    requests: mpsc::Receiver<Py<PyAny>>,
    pending: Option<Py<PyAny>>,
    remainder: Bytes,
    runtime: tokio::runtime::Handle,
}

impl RequestReader {
    async fn next(&mut self) -> Result<bool, RequestBodyError> {
        if self.pending.is_none() {
            self.pending = self.requests.recv().await;
        }
        if self.pending.is_none() {
            return Ok(false);
        }
        if self.remainder.is_empty() {
            match self.body.next_chunk().await? {
                Some(chunk) => self.remainder = chunk,
                None => {
                    if let Some(callback) = self.pending.take() {
                        deliver_read(&self.runtime, callback, "eof", Bytes::new());
                    }
                    return Ok(false);
                }
            }
        }
        let size = self.remainder.len().min(STREAM_CHUNK);
        let chunk = self.remainder.split_to(size);
        if let Some(callback) = self.pending.take() {
            deliver_read(&self.runtime, callback, "chunk", chunk);
        }
        Ok(true)
    }
}

impl Drop for RequestReader {
    fn drop(&mut self) {
        self.requests.close();
        if let Some(callback) = self.pending.take() {
            deliver_read(&self.runtime, callback, "abandoned", Bytes::new());
        }
        while let Ok(callback) = self.requests.try_recv() {
            deliver_read(&self.runtime, callback, "abandoned", Bytes::new());
        }
    }
}

type Reply = Result<AppResponse, ()>;

// Register/fire serialize so cancellation before registration is observable.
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
            // The callback enqueues on the owner loop without retaining the responder.
            enqueue_callback(runtime, callback);
        }
    }
}

// Dropping the service future signals disconnect even before registration.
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
    trailer_capable: bool,
    trailers: Mutex<Option<TrailerProducer>>,
    limits: RuntimeLimits,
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

impl Responder {
    fn start_stream_inner(
        &self,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        abortable: bool,
        with_trailers: Option<(TrailerProducer, TrailerReceiver)>,
    ) -> PyResult<()> {
        if !(200..=599).contains(&status)
            || headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
        {
            return Err(PyValueError::new_err("response exceeds supported bounds"));
        }
        // Reject ambiguous length and caller-supplied transfer coding.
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
        let mut trailer_slot = self
            .trailers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("trailer state poisoned"))?;
        if trailer_slot.is_some() {
            return Err(PyRuntimeError::new_err("trailers already started"));
        }
        let (trailer_producer, trailer_receiver) = match with_trailers {
            Some((producer, receiver)) => (Some(producer), Some(receiver)),
            None => (None, None),
        };
        let (tx, rx) = mpsc::channel(STREAM_SLOTS);
        let state = Arc::new(StreamState {
            abortable: abortable.then(|| StreamTerminal::new(known_length == Some(0))),
            ..StreamState::default()
        });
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
                    trailers: trailer_receiver,
                },
                known_length,
            ),
        }))?;
        *trailer_slot = trailer_producer;
        *stream = Some(StreamProducer {
            tx,
            state,
            expected: known_length,
            accepted: 0,
        });
        Ok(())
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
        if let Ok(trailers) = self.trailers.lock() {
            if let Some(producer) = trailers.as_ref() {
                return producer.closed();
            }
        }
        self.sender
            .lock()
            .map(|s| s.as_ref().is_none_or(|s| s.is_closed()))
            .unwrap_or(true)
    }

    #[getter]
    fn trailer_capable(&self) -> bool {
        self.trailer_capable
    }

    fn register_disconnect(&self, callback: Py<PyAny>) -> PyResult<bool> {
        self.disconnect.register(callback)
    }

    /// Request one bounded chunk without blocking an I/O worker.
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
            || headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
            || body.as_bytes().len() > self.limits.max_buffered_response_bytes
        {
            return Err(PyValueError::new_err("response exceeds supported bounds"));
        }
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::Buffered(body.as_bytes().to_vec()),
        }))
    }

    // HEAD preserves equivalent-GET length without allocating payload.
    fn complete_head(
        &self,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        length: u64,
    ) -> PyResult<()> {
        if !self.is_head
            || !(200..=599).contains(&status)
            || headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
        {
            return Err(PyValueError::new_err("invalid HEAD response"));
        }
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::Head(length),
        }))
    }

    #[pyo3(signature = (status, headers, path, start, end, declared))]
    fn complete_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        path: String,
        start: Option<u64>,
        end: Option<u64>,
        declared: Option<u64>,
    ) -> PyResult<()> {
        if !(200..=599).contains(&status)
            || headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(n, v)| n.len().saturating_add(v.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
        {
            return Err(PyValueError::new_err("invalid file response"));
        }
        let source = py.detach(move || -> PyResult<BodySource> {
            if !std::fs::metadata(&path)?.is_file() {
                return Err(PyValueError::new_err("response requires a regular file"));
            }
            let mut options = std::fs::OpenOptions::new();
            options.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                // A file replaced by a FIFO must not block an open indefinitely.
                options.custom_flags(libc::O_NONBLOCK);
            }
            let file = options.open(path)?;
            let metadata = file.metadata()?;
            if !metadata.is_file() {
                return Err(PyValueError::new_err("response requires a regular file"));
            }
            let len = metadata.len();
            let mime = "application/octet-stream";
            let source = match (start, end) {
                (None, None) => BodySource::FileFull { file, len, mime },
                (Some(start), Some(end)) if start < end && end <= len => {
                    let range = FileRange::try_new(start, end - 1)
                        .ok_or_else(|| PyValueError::new_err("invalid file range"))?;
                    BodySource::FileRange {
                        file,
                        range,
                        total_len: len,
                        mime,
                    }
                }
                _ => return Err(PyValueError::new_err("invalid file range")),
            };
            if declared.is_some_and(|n| n != source.len()) {
                return Err(PyValueError::new_err("file response length mismatch"));
            }
            Ok(source)
        })?;
        self.finish(Ok(AppResponse {
            status,
            headers,
            body: AppBody::File(source),
        }))
    }

    fn start_stream(&self, status: u16, headers: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
        self.start_stream_inner(status, headers, false, None)
    }

    fn start_abortable_stream(
        &self,
        status: u16,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> PyResult<()> {
        self.start_stream_inner(status, headers, true, None)
    }

    fn start_trailer_stream(
        &self,
        status: u16,
        mut headers: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> PyResult<()> {
        if !self.trailer_capable
            || !StatusCode::new(status).is_ok_and(|code| code.permits_payload_body())
            || headers.len() > self.limits.max_response_header_fields
            || headers
                .iter()
                .map(|(name, value)| name.len().saturating_add(value.len()))
                .sum::<usize>()
                > self.limits.max_response_header_bytes
        {
            return Err(PyValueError::new_err("response trailers unavailable"));
        }
        let declaration = trailers::declaration(&mut headers)?;
        let pair = TrailerProducer::pair(
            declaration,
            Duration::from_secs_f64(self.limits.response_write_timeout),
        );
        self.start_stream_inner(status, headers, false, Some(pair))
    }

    fn finish_trailers(&self, headers: Vec<(Vec<u8>, Vec<u8>)>) -> PyResult<()> {
        let stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?;
        if stream.is_some() {
            return Err(PyRuntimeError::new_err(
                "complete response body before trailers",
            ));
        }
        let producer = self
            .trailers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("trailer state poisoned"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("response trailers not active"))?;
        producer.finish(headers)
    }

    fn abort_stream(&self) -> PyResult<bool> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?;
        let Some(producer) = stream.as_ref() else {
            return Ok(false);
        };
        let mut writable = producer
            .state
            .writable
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream wake state poisoned"))?;
        if !producer
            .state
            .abortable
            .as_ref()
            .is_some_and(StreamTerminal::abort)
        {
            return Ok(false);
        }
        let callback = writable.take();
        drop(writable);
        let producer = stream.take();
        drop(stream);
        drop(callback);
        drop(producer);
        Ok(true)
    }

    // Serialize dequeue and callback registration to avoid a lost capacity wake.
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
        if let Some(terminal) = &producer.state.abortable {
            terminal.finish();
        }
        producer.state.complete.store(true, Ordering::Release);
        drop(stream.take()); // Terminal ASGI body accepted, not application task exit.
        Ok(())
    }

    // Release explicitly after application cleanup; Python closures may outlive it.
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
        self.trailers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("trailer state poisoned"))?
            .take();
        let permit = self
            .permit
            .lock()
            .map_err(|_| PyRuntimeError::new_err("application permit poisoned"))?
            .take();
        drop(permit);
        Ok(())
    }

    fn fail(&self) -> PyResult<()> {
        let trailers = self
            .trailers
            .lock()
            .map_err(|_| PyRuntimeError::new_err("trailer state poisoned"))?
            .take();
        if self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("stream state poisoned"))?
            .take()
            .is_some()
            || trailers.is_some()
        {
            // Incomplete committed streams fail without a second response.
            return Ok(());
        }
        self.finish(Err(()))
    }
}

struct Bridge {
    dispatcher: Arc<Py<PyAny>>,
    admission: Arc<Admission>,
    websockets: bool,
    http_duplex: bool,
    limits: RuntimeLimits,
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
        AppBody::File(source) => {
            guard.armed = false;
            ResponseBody::File(source)
        }
        AppBody::Streaming(mut stream, length) => {
            if length == Some(0) {
                guard.armed = false;
            }
            let trailers = stream.trailers.take();
            let trailer_guard = trailers.as_ref().map(|_| DisconnectGuard {
                signal: Arc::clone(&guard.signal),
                runtime: guard.runtime.clone(),
                armed: true,
            });
            stream.guard = Some(guard);
            ResponseBody::Stream(match (length, trailers.zip(trailer_guard)) {
                (Some(n), Some((trailers, guard))) => {
                    let declaration = trailers.declaration.clone();
                    ResponseStream::with_known_length_and_declared_trailers(
                        stream,
                        n,
                        declaration,
                        trailers.receive(guard),
                    )
                }
                (None, Some((trailers, guard))) => {
                    let declaration = trailers.declaration.clone();
                    ResponseStream::with_declared_trailers(
                        stream,
                        declaration,
                        trailers.receive(guard),
                    )
                }
                (Some(n), None) => ResponseStream::with_known_length(stream, n),
                (None, None) => ResponseStream::new(stream),
            })
        }
    };
    let mut response = Response::builder()
        .status(status)
        .body(body)
        .map_err(|_| ServiceError::internal("response construction"))?;
    // Preserve duplicate headers and opaque value bytes.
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
    fn call_with_tunnel(
        &self,
        request: Request,
        tunnel: Option<eggserve_server::tunnel::TunnelCapability>,
    ) -> ServiceFuture<'_> {
        if self.websockets {
            if let Some(capability) = tunnel {
                if websocket::is_websocket(&capability) {
                    return Box::pin(self.websocket(request, capability));
                }
            }
        }
        self.call(request)
    }

    fn request_body_policy(&self, _: &RequestHead) -> RequestBodyPolicy {
        RequestBodyPolicy::Stream {
            max_bytes: self.limits.max_request_body_bytes,
        }
    }

    fn call(&self, request: Request) -> ServiceFuture<'_> {
        Box::pin(async move {
            let projection = HeaderProjection::new(
                request.head(),
                self.limits.max_request_header_fields,
                self.limits.max_request_header_bytes,
            )
            .map_err(|(status, message)| ServiceError::rejected(status, message))?;
            let (permit, _dispatch) = self.admission.acquire_http()?;
            let (head, body, connection, lifecycle) = request.into_parts_with_lifecycle();
            let (read_requests, reads) = mpsc::channel(1);
            let dispatcher = Arc::clone(&self.dispatcher);
            let (sender, mut receiver) = oneshot::channel();
            let disconnect = Arc::new(Disconnect::default());
            let guard = DisconnectGuard {
                signal: Arc::clone(&disconnect),
                runtime: tokio::runtime::Handle::current(),
                armed: true,
            };
            // Attach to schedule Python work, not wait for it.
            let limits = self.limits;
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
                    for (name, value) in projection.iter(&head) {
                        headers.append((
                            PyBytes::new(py, name.to_ascii_lowercase().as_bytes()),
                            PyBytes::new(py, value),
                        ))?;
                    }
                    spec.set_item("headers", headers)?;
                    let responder = Py::new(
                        py,
                        Responder {
                            is_head: head.method().is_head(),
                            trailer_capable: trailers::capable(&head),
                            trailers: Mutex::new(None),
                            limits,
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
            let mut reader = RequestReader {
                body,
                requests: reads,
                pending: None,
                remainder: Bytes::new(),
                runtime: guard.runtime.clone(),
            };
            let mut reading = true;
            let response = loop {
                tokio::select! {
                    biased;
                    _ = lifecycle.cancelled() => return Err(ServiceError::internal("request cancelled")),
                    result = &mut receiver => break result,
                    result = reader.next(), if reading => {
                        reading = result.map_err(request_read_error)?;
                    }
                }
            };
            let response = response
                .map_err(|_| ServiceError::internal("application dropped response"))?
                .map_err(|_| ServiceError::internal("application failed"))?;
            // ASGI streaming can delegate the body past service return. WSGI/RSGI
            // and buffered responses retain the immediate abandonment contract.
            if self.http_duplex && reading {
                if let AppBody::Streaming(stream, _) = &response.body {
                    let state = Arc::clone(&stream.state);
                    let disconnect = Arc::clone(&guard.signal);
                    let runtime = guard.runtime.clone();
                    tokio::spawn(async move {
                        loop {
                            tokio::select! {
                                biased;
                                _ = state.stop_reading.notified() => break,
                                _ = lifecycle.cancelled() => {
                                    disconnect.cancel(&runtime);
                                    break;
                                },
                                result = reader.next() => match result {
                                    Ok(true) => {},
                                    Ok(false) => break,
                                    Err(_) => {
                                        disconnect.cancel(&runtime);
                                        break;
                                    }
                                }
                            }
                        }
                    });
                } else {
                    drop(reader);
                }
            } else {
                drop(reader);
            }
            response_from_app(response, guard)
        })
    }
}

#[pyclass]
struct NativeServer {
    control: eggserve_server::ServerControl,
    admission: Arc<Admission>,
    thread: Mutex<Option<JoinHandle<Result<(), String>>>>,
}

#[pymethods]
impl NativeServer {
    #[getter]
    fn address(&self) -> (String, u16) {
        let a = self.control.local_addr();
        (a.ip().to_string(), a.port())
    }

    #[getter]
    fn admission(&self) -> AdmissionSnapshot {
        self.admission.snapshot()
    }

    fn seal_admission(&self) {
        self.admission.seal();
    }

    #[getter]
    fn application_drained(&self) -> bool {
        self.admission.drained()
    }

    #[getter]
    fn finished(&self) -> PyResult<bool> {
        self.thread
            .lock()
            .map(|slot| slot.as_ref().is_none_or(|thread| thread.is_finished()))
            .map_err(|_| PyRuntimeError::new_err("server state poisoned"))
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
#[pyo3(signature = (dispatcher, host, port, max_tasks, websockets=true, http_duplex=None, limits=None, listener=None))]
fn start_native(
    py: Python<'_>,
    dispatcher: Py<PyAny>,
    host: String,
    port: u16,
    max_tasks: usize,
    websockets: bool,
    http_duplex: Option<bool>,
    limits: Option<RuntimeLimits>,
    listener: Option<PyRef<'_, PreboundListener>>,
) -> PyResult<NativeServer> {
    let ip = host
        .parse::<std::net::IpAddr>()
        .map_err(|_| PyValueError::new_err("host must be a numeric IP address"))?;
    if !ip.is_loopback() || !(1..=256).contains(&max_tasks) {
        return Err(PyValueError::new_err(
            "host must be loopback; max_tasks must be in 1..=256",
        ));
    }
    let limits = limits.unwrap_or_default();
    limits.validate()?;
    let listener = listener
        .map(|listener| listener.take(SocketAddr::new(ip, port)))
        .transpose()?;
    let admission = Arc::new(Admission::new(max_tasks));
    let bridge_admission = Arc::clone(&admission);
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
                        .max_connections(limits.max_connections)
                        .max_in_flight_requests(max_tasks)
                        .max_active_tunnels(max_tasks)
                        .max_request_body_bytes(limits.max_request_body_bytes)
                        .max_headers(limits.max_request_header_fields)
                        .max_header_bytes(limits.max_request_header_bytes)
                        .header_read_timeout(Duration::from_secs_f64(limits.header_read_timeout))
                        .body_read_timeout(Duration::from_secs_f64(limits.body_read_timeout))
                        .handler_timeout(Duration::from_secs_f64(limits.handler_timeout))
                        .response_write_timeout(Duration::from_secs_f64(
                            limits.response_write_timeout,
                        ))
                        .stream_chunk_size(STREAM_CHUNK)
                        .graceful_shutdown_timeout(Duration::from_secs(3))
                        .build()
                        .map_err(|e| e.to_string())?;
                    let builder = Server::builder().runtime(cfg);
                    let builder = match listener {
                        Some(listener) => builder
                            .from_std_listener(listener)
                            .map_err(|e| e.to_string())?,
                        None => builder,
                    };
                    let handle = builder
                        .build()
                        .map_err(|e| e.to_string())?
                        .start_with_service(Bridge {
                            dispatcher: Arc::new(dispatcher),
                            admission: bridge_admission,
                            websockets,
                            http_duplex: http_duplex.unwrap_or(websockets),
                            limits,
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
            admission,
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
    m.add_class::<AdmissionSnapshot>()?;
    m.add_class::<PreboundListener>()?;
    m.add_class::<Responder>()?;
    m.add_class::<websocket::WebSocketResponder>()?;
    m.add_class::<NativeServer>()?;
    m.add_function(wrap_pyfunction!(start_native, m)?)?;
    Ok(())
}
