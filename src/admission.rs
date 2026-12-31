use eggserve_server::ServiceError;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

#[pyclass(frozen, get_all, module = "eggdrop")]
pub(crate) struct AdmissionSnapshot {
    capacity: usize,
    available: usize,
    owned: usize,
    accepting: bool,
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

pub(crate) struct DispatchGuard(Arc<AtomicUsize>);

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) struct Admission {
    capacity: usize,
    permits: Arc<Semaphore>,
    dispatches: Arc<AtomicUsize>,
    http: Counts,
    websocket: Counts,
}

impl Admission {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            permits: Arc::new(Semaphore::new(capacity)),
            dispatches: Arc::new(AtomicUsize::new(0)),
            http: Counts::default(),
            websocket: Counts::default(),
        }
    }

    pub(crate) fn acquire_http(
        &self,
    ) -> Result<(OwnedSemaphorePermit, DispatchGuard), ServiceError> {
        self.acquire(&self.http)
    }

    pub(crate) fn acquire_websocket(
        &self,
    ) -> Result<(OwnedSemaphorePermit, DispatchGuard), ServiceError> {
        self.acquire(&self.websocket)
    }

    fn acquire(
        &self,
        counts: &Counts,
    ) -> Result<(OwnedSemaphorePermit, DispatchGuard), ServiceError> {
        match Arc::clone(&self.permits).try_acquire_owned() {
            Ok(permit) => {
                Counts::increment(&counts.admitted);
                self.dispatches.fetch_add(1, Ordering::Relaxed);
                Ok((permit, DispatchGuard(Arc::clone(&self.dispatches))))
            }
            Err(TryAcquireError::Closed) => {
                Err(ServiceError::rejected(503, "application draining"))
            }
            Err(_) => {
                Counts::increment(&counts.rejected);
                Err(ServiceError::rejected(503, "application capacity"))
            }
        }
    }

    pub(crate) fn seal(&self) {
        self.permits.close();
    }

    pub(crate) fn drained(&self) -> bool {
        self.permits.is_closed()
            && self.permits.available_permits() == self.capacity
            && self.dispatches.load(Ordering::Acquire) == 0
    }

    pub(crate) fn snapshot(&self) -> AdmissionSnapshot {
        let available = self.permits.available_permits();
        AdmissionSnapshot {
            capacity: self.capacity,
            available,
            owned: self.capacity - available,
            accepting: !self.permits.is_closed(),
            http_admitted: self.http.admitted.load(Ordering::Relaxed),
            http_rejected: self.http.rejected.load(Ordering::Relaxed),
            websocket_admitted: self.websocket.admitted.load(Ordering::Relaxed),
            websocket_rejected: self.websocket.rejected.load(Ordering::Relaxed),
        }
    }
}
