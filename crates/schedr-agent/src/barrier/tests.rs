use std::time::Duration;

use tokio::net::{UnixListener, UnixStream};
use tokio::sync::oneshot;

use super::*;

const WAIT: Duration = Duration::from_millis(500);
const DRAIN: Duration = Duration::from_millis(100);

/// An exchange whose process doesn't end meanwhile.
async fn exchanged(
    listener: &UnixListener,
    wait: Duration,
    ask: impl FnOnce() -> oneshot::Receiver<bool>,
) -> Word {
    let (ended, running) = watch::channel(false);
    let word = exchange(listener, (wait, DRAIN), running, ask).await;
    drop(ended);
    word
}

/// A listener on a fresh socket, and its path.
fn listening() -> (UnixListener, PathBuf) {
    let path = socket_path().unwrap();
    (UnixListener::bind(&path).unwrap(), path)
}

/// A process at the barrier: connects, reads the worker's word, replies with `reply` to a `g`.
async fn process(path: PathBuf, reply: u8) -> Option<u8> {
    let mut stream = UnixStream::connect(&path).await.unwrap();
    let mut word = [0_u8; 1];
    match stream.read(&mut word).await {
        Ok(1) => {
            if word[0] == b'g' {
                stream.write_all(&[reply]).await.unwrap();
            }
            Some(word[0])
        }
        _ => None,
    }
}

fn answered(go: bool) -> impl FnOnce() -> oneshot::Receiver<bool> {
    move || {
        let (answer, answered) = oneshot::channel();
        answer.send(go).unwrap();
        answered
    }
}

#[tokio::test]
async fn the_masters_go_lets_the_waiting_process_through() {
    let (listener, path) = listening();
    let process = tokio::spawn(process(path, b'p'));
    assert_eq!(
        exchanged(&listener, WAIT, answered(true)).await,
        Word::Passed
    );
    assert_eq!(process.await.unwrap(), Some(b'g'));
}

#[tokio::test]
async fn the_masters_no_keeps_it_shut_and_says_so() {
    let (listener, path) = listening();
    let process = tokio::spawn(process(path, b'p'));
    assert_eq!(
        exchanged(&listener, WAIT, answered(false)).await,
        Word::Refused
    );
    // The process read the connection closed: no `g`.
    assert_eq!(process.await.unwrap(), None);
}

#[tokio::test]
async fn no_word_in_time_keeps_it_shut_and_counts_no_try() {
    let (listener, path) = listening();
    let process = tokio::spawn(process(path, b'p'));
    // The agent's loop never answers (no stream): the oneshot is dropped.
    let never = || oneshot::channel::<bool>().1;
    assert_eq!(exchanged(&listener, WAIT, never).await, Word::Unanswered);
    assert_eq!(process.await.unwrap(), None);
}

#[tokio::test]
async fn a_go_the_process_got_too_late_isnt_a_pass() {
    // Its own wait over as the `g` came: it replies `l` and runs nothing.
    let (listener, path) = listening();
    let process = tokio::spawn(process(path, b'l'));
    assert_eq!(
        exchanged(&listener, WAIT, answered(true)).await,
        Word::Unanswered
    );
    assert_eq!(process.await.unwrap(), Some(b'g'));
}

#[tokio::test]
async fn a_process_that_never_waits_is_a_failed_start() {
    let (listener, _path) = listening();
    let asked = std::sync::atomic::AtomicBool::new(false);
    let word = exchanged(&listener, Duration::from_millis(50), || {
        asked.store(true, std::sync::atomic::Ordering::SeqCst);
        oneshot::channel().1
    })
    .await;
    assert_eq!(word, Word::NeverWaited);
    assert!(
        !asked.load(std::sync::atomic::Ordering::SeqCst),
        "the master is asked only once the process waits"
    );
}

/// The user, 2026-11-27: waiting at the barrier the cleanup has started, the `g` confirms it
/// started inside the window. A process that passed (its `p` written) ran, however late the
/// worker reads it: told "unanswered", the worker tried it again, twice in all.
#[tokio::test]
async fn a_pass_the_worker_reads_late_still_counts() {
    let (listener, path) = listening();
    let process = tokio::spawn(async move {
        let mut stream = UnixStream::connect(&path).await.unwrap();
        let mut word = [0_u8; 1];
        assert_eq!(stream.read(&mut word).await.unwrap(), 1);
        // Frozen after its own check passed, past the worker's wait for the reply.
        tokio::time::sleep(WAIT * 2).await;
        stream.write_all(b"p").await.unwrap();
        word[0]
    });
    assert_eq!(
        exchanged(&listener, WAIT, answered(true)).await,
        Word::Passed
    );
    assert_eq!(process.await.unwrap(), b'g');
}

/// agy's second review: a process that never reached the barrier, ended, is a failed try at
/// once, not after the wait to accept it (half the lease), nor taken for unanswered (tried again
/// without end).
#[tokio::test]
async fn a_process_ended_before_it_waited_never_waited_at_once() {
    let (listener, _path) = listening();
    let (ended, ended_rx) = watch::channel(false);
    let begun = std::time::Instant::now();
    let word = tokio::spawn(async move {
        exchange(
            &listener,
            (Duration::from_secs(30), DRAIN),
            ended_rx,
            || oneshot::channel().1,
        )
        .await
    });
    ended.send_replace(true);
    assert_eq!(word.await.unwrap(), Word::NeverWaited);
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "{:?}",
        begun.elapsed()
    );
}

/// agy's first review: once the process has ended, whatever still holds the socket after the `g`
/// (another process that reached its path) gets the drain, no longer: unanswered.
#[tokio::test]
async fn a_socket_held_after_its_process_ended_is_unanswered_within_the_drain() {
    let (listener, path) = listening();
    let held = tokio::spawn(async move {
        let mut stream = UnixStream::connect(&path).await.unwrap();
        let mut word = [0_u8; 1];
        let _ = stream.read(&mut word).await;
        std::future::pending::<()>().await;
        drop(stream);
    });
    let (ended, ended_rx) = watch::channel(false);
    let word =
        tokio::spawn(
            async move { exchange(&listener, (WAIT, DRAIN), ended_rx, answered(true)).await },
        );
    tokio::time::sleep(Duration::from_millis(200)).await;
    ended.send_replace(true);
    let word = tokio::time::timeout(Duration::from_secs(5), word)
        .await
        .expect("bounded by the drain");
    assert_eq!(word.unwrap(), Word::Unanswered);
    held.abort();
}

/// agy's third review: a `p` the process wrote before it ended is read after its end too: the
/// reply is read before the end is (biased), never lost to the drain.
#[tokio::test]
async fn a_pass_buffered_before_its_process_ended_still_counts() {
    let (listener, path) = listening();
    let (ended, ended_rx) = watch::channel(false);
    let process = tokio::spawn(async move {
        let mut stream = UnixStream::connect(&path).await.unwrap();
        let mut word = [0_u8; 1];
        assert_eq!(stream.read(&mut word).await.unwrap(), 1);
        stream.write_all(b"p").await.unwrap();
        // Ended at once, its `p` in the socket: the worker is told before it reads it.
        ended.send_replace(true);
        stream
    });
    let word = exchange(&listener, (WAIT, Duration::ZERO), ended_rx, answered(true)).await;
    assert_eq!(word, Word::Passed);
    drop(process.await.unwrap());
}
