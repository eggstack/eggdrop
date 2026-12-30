use pyo3::exceptions::{PyOSError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::sync::Mutex;

#[pyclass(frozen, module = "eggdrop")]
pub(crate) struct PreboundListener {
    address: SocketAddr,
    listener: Mutex<Option<TcpListener>>,
}

#[pymethods]
impl PreboundListener {
    #[new]
    #[pyo3(signature = (host="127.0.0.1", port=0))]
    fn new(host: &str, port: u16) -> PyResult<Self> {
        let ip = host
            .parse::<IpAddr>()
            .map_err(|_| PyValueError::new_err("host must be a numeric loopback address"))?;
        if !ip.is_loopback() {
            return Err(PyValueError::new_err("host must be loopback"));
        }
        let listener = TcpListener::bind(SocketAddr::new(ip, port))
            .map_err(|error| PyOSError::new_err(error.to_string()))?;
        let address = listener
            .local_addr()
            .map_err(|error| PyOSError::new_err(error.to_string()))?;
        Ok(Self {
            address,
            listener: Mutex::new(Some(listener)),
        })
    }

    #[getter]
    fn address(&self) -> (String, u16) {
        (self.address.ip().to_string(), self.address.port())
    }

    #[getter]
    fn available(&self) -> PyResult<bool> {
        self.listener
            .lock()
            .map(|listener| listener.is_some())
            .map_err(|_| PyRuntimeError::new_err("listener state poisoned"))
    }

    fn close(&self) -> PyResult<()> {
        drop(
            self.listener
                .lock()
                .map_err(|_| PyRuntimeError::new_err("listener state poisoned"))?
                .take(),
        );
        Ok(())
    }
}

impl PreboundListener {
    pub(crate) fn take(&self, expected: SocketAddr) -> PyResult<TcpListener> {
        if expected != self.address || !self.address.ip().is_loopback() {
            return Err(PyValueError::new_err("prebound listener address mismatch"));
        }
        self.listener
            .lock()
            .map_err(|_| PyRuntimeError::new_err("listener state poisoned"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("listener is closed or already transferred"))
    }
}
