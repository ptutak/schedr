use std::process::Command;

use pretty_assertions::assert_eq;

/// Says so when dropped: a destructor `exit_now` must not run.
struct Noisy;

impl Drop for Noisy {
    fn drop(&mut self) {
        println!("a destructor ran");
    }
}

thread_local! {
    /// Dropped by glibc's `exit` (its thread-local destructors run there), never by `_exit`: a
    /// stack value can't tell them apart, neither runs it (agy's second review).
    static AT_EXIT: Noisy = const { Noisy };
}

/// Run as a child of [`a_process_ends_with_its_code_and_its_output_flushed`]: prints, holds a
/// destructor glibc's exit would run, and ends through [`super::exit_now`].
#[test]
fn child_that_ends_now() {
    if std::env::var_os("SCHEDR_EXIT_CHILD").is_none() {
        return;
    }
    AT_EXIT.with(|_| ());
    print!("flushed before the end");
    super::exit_now(7);
}

#[test]
fn a_process_ends_with_its_code_and_its_output_flushed() {
    let me = std::env::current_exe().unwrap();
    let out = Command::new(me)
        .args(["--exact", "tests::child_that_ends_now", "--nocapture"])
        .env("SCHEDR_EXIT_CHILD", "1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(7));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("flushed before the end"), "{stdout}");
    assert!(!stdout.contains("a destructor ran"), "{stdout}");
}
