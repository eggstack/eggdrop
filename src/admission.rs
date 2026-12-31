use eggserve_server::ServiceError;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[pyclass(frozen, get_all, module = "eggdrop")]
pub(crate) struct AdmissionSnapshot {
    capacity: usize,
    available: usize,
    owned: usize,
    http_admitted: u64,
    http_rejected: u64,
    websocket_admitted: u64,
    websocket_rejected: u64,
}

#[derive(Default)]
struct Counts {
    admitted: AtomicU64,
    rejected: AtomicU64,
}

impl Counts {
    fn increment(counter: &AtomicU64) {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            Some(value.saturating_add(1))
        });
    }
}

pub(crate) struct Admission {
    capacity: usize,
    permits: Arc<Semaphore>,
    http: Counts,
    websocket: Counts,
}

impl Admission {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            permits: Arc::new(Semaphore::new(capacity)),
            http: Counts::default(),
            websocket: Counts::default(),
        }
    }

    pub(crate) fn acquire_http(&self) -> Result<OwnedSemaphorePermit, ServiceError> {
        self.acquire(&self.http)
    }

    pub(crate) fn acquire_websocket(&self) -> Result<OwnedSemaphorePermit, ServiceError> {
        self.acquire(&self.websocket)
    }

    fn acquire(&self, counts: &Counts) -> Result<OwnedSemaphorePermit, ServiceError> {
        match Arc::clone(&self.permits).try_acquire_owned() {
            Ok(permit) => {
                Counts::increment(&counts.admitted);
                Ok(permit)
            }
            Err(_) => {
                Counts::increment(&counts.rejected);
                Err(ServiceError::rejected(503, "application capacity"))
            }
        }
    }

    pub(crate) fn snapshot(&self) -> AdmissionSnapshot {
        let available = self.permits.available_permits();
        AdmissionSnapshot {
            capacity: self.capacity,
            available,
            owned: self.capacity - available,
            http_admitted: self.http.admitted.load(Ordering::Relaxed),
            http_rejected: self.http.rejected.load(Ordering::Relaxed),
            websocket_admitted: self.websocket.admitted.load(Ordering::Relaxed),
            websocket_rejected: self.websocket.rejected.load(Ordering::Relaxed),
        }
    }
}
