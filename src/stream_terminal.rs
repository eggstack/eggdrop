use std::sync::atomic::{AtomicU8, Ordering};

const OPEN: u8 = 0;
const ABORTED: u8 = 1;
const FINAL_HANDED_OFF: u8 = 2;
const FINISHED: u8 = 3;
const CONSUMER_GONE: u8 = 4;

pub(crate) struct StreamTerminal(AtomicU8);

impl StreamTerminal {
    pub(crate) fn new(exhausted: bool) -> Self {
        Self(AtomicU8::new(if exhausted {
            FINAL_HANDED_OFF
        } else {
            OPEN
        }))
    }

    fn transition(&self, next: u8) -> bool {
        self.0
            .compare_exchange(OPEN, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn abort(&self) -> bool {
        self.transition(ABORTED)
    }

    pub(crate) fn aborted(&self) -> bool {
        self.0.load(Ordering::Acquire) == ABORTED
    }

    pub(crate) fn final_handoff(&self) {
        self.transition(FINAL_HANDED_OFF);
    }

    pub(crate) fn finish(&self) {
        self.transition(FINISHED);
    }

    pub(crate) fn consumer_gone(&self) {
        self.transition(CONSUMER_GONE);
    }
}
