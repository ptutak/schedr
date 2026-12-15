//! Ending a process without glibc's `exit` (decision 553, B359).
//!
//! The postman's Kafka bus closes librdkafka's clients on threads of its own, never waited for
//! (decision note 112: the postman's stop never waits for the broker). glibc's `exit` runs the
//! `atexit` handlers and tears the C library down, which isn't safe while those threads are
//! still inside it: the process can die with `SIGSEGV` after its work is done. `_exit` ends the
//! process at once, with none of that. Rust has no safe way to call it and the rest of the
//! workspace forbids `unsafe`; this crate holds the single block.

use std::io::Write;

#[cfg(test)]
mod tests;

/// Ends the process with `code` at once: stdout and stderr flushed first, then no destructor,
/// `atexit` handler or C library teardown runs. For a process whose work is done but whose own
/// threads may still be inside a C library.
pub fn exit_now(code: u8) -> ! {
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    #[expect(
        unsafe_code,
        reason = "the only way to end a process without glibc's teardown (decision 553)"
    )]
    // SAFETY: `_exit` takes a plain integer and never returns; it ends every thread of the
    // process without running destructors or `atexit` handlers, which is its purpose here, not a
    // hazard: what the process wrote is flushed just above, and nothing after this point owes
    // the outside world a cleanup (files are closed by the kernel, sockets reset).
    unsafe {
        libc::_exit(i32::from(code))
    }
}
