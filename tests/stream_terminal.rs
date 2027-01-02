#[path = "../src/stream_terminal.rs"]
mod stream_terminal;

use std::sync::{Arc, Barrier};
use stream_terminal::StreamTerminal;

#[test]
fn abort_is_single_winner_and_cannot_be_replaced() {
    let state = StreamTerminal::new(false);
    assert!(state.abort());
    state.final_handoff();
    state.finish();
    state.consumer_gone();
    assert!(state.aborted());
    assert!(!state.abort());
}

#[test]
fn exhausted_finished_and_gone_refuse_abort() {
    let zero = StreamTerminal::new(true);
    assert!(!zero.abort());
    for close in [
        StreamTerminal::final_handoff,
        StreamTerminal::finish,
        StreamTerminal::consumer_gone,
    ] {
        let state = StreamTerminal::new(false);
        close(&state);
        assert!(!state.abort());
        assert!(!state.aborted());
    }
}

#[test]
fn race_final_handoff_and_abort_has_exactly_one_terminal_winner() {
    for _ in 0..64 {
        let state = Arc::new(StreamTerminal::new(false));
        let barrier = Arc::new(Barrier::new(2));
        let winner = std::thread::scope(|scope| {
            let task = scope.spawn(|| {
                barrier.wait();
                state.abort()
            });
            barrier.wait();
            state.final_handoff();
            task.join().unwrap()
        });
        assert_eq!(state.aborted(), winner);
        assert!(!state.abort());
    }
}
