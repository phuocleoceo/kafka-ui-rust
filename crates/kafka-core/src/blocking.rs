//! Run blocking librdkafka calls (metadata, ListOffsets, OffsetFetch, poll) without starving
//! the async runtime that also serves every other Tauri command.

use tokio::runtime::{Handle, RuntimeFlavor};

/// Run a blocking closure.
///
/// On a multi-thread Tokio worker this uses `block_in_place`, so the scheduler hands this
/// worker's queued tasks to other workers while we block. Anywhere else (a `spawn_blocking`
/// thread, a plain OS thread, or a current-thread runtime in tests) it just runs the closure.
pub fn run_blocking<R>(f: impl FnOnce() -> R) -> R {
    match Handle::try_current() {
        Ok(h) if h.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}
