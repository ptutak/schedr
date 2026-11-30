//! A service in Rust (decisions 518, 539): the counter extension's, speaking the service protocol
//! by hand, so Python tasks call it through the same typed shell as the Python one
//! (`examples/extensions/counter/counter_api.py`, `connect_service(CounterApi, ...)`).
//!
//! `cargo build --example counter-service -p schedr-extension`, then on a worker
//! `[extensions.counter] service = ["<target>/debug/examples/counter-service"]`. Its methods take
//! and give the stored JSON form (`python -m schedr_extension.schemas counter_api:counter`):
//! `add {"name", "by"}` and `read {"name"}`, each answering `{"name", "value"}`.
//!
//! One thread, blocking: it polls the control socket and every caller's connection together, so
//! a caller's call never holds up the next caller's `attempt_connected`.

use std::collections::BTreeMap;
use std::io::{self, IoSliceMut, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;

use rustix::event::{PollFd, PollFlags, poll};
use rustix::io::Errno;
use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
use schedr_extension::protocol::{CallMessage, SERVICE_PROTOCOL, ServiceMessage, ToService};
use schedr_extension::socket::inherited;
use schedr_extension::{SERVICE_FD_ENV, Value, json};

/// Writes one message in the protocol's framing: its length (4 bytes, big-endian), then JSON.
fn send(stream: &mut UnixStream, message: &impl serde::Serialize) -> io::Result<()> {
    let body = serde_json::to_vec(message).map_err(io::Error::other)?;
    let size = u32::try_from(body.len()).map_err(io::Error::other)?;
    stream.write_all(&size.to_be_bytes())?;
    stream.write_all(&body)
}

/// Reads one message's body, the descriptor sent with its first byte too, if any.
fn receive(stream: &mut UnixStream) -> io::Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut header = [0_u8; 4];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    // Again when a signal interrupts it, as `poll` below.
    let received = loop {
        match recvmsg(
            &*stream,
            &mut [IoSliceMut::new(&mut header)],
            &mut control,
            RecvFlags::CMSG_CLOEXEC,
        ) {
            Err(Errno::INTR) => {}
            done => break done?,
        }
    };
    if received.bytes == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    let fd = control.drain().find_map(|message| match message {
        RecvAncillaryMessage::ScmRights(mut fds) => fds.next(),
        _ => None,
    });
    stream.read_exact(&mut header[received.bytes..])?;
    let mut body = vec![0_u8; u32::from_be_bytes(header) as usize];
    stream.read_exact(&mut body)?;
    Ok((body, fd))
}

/// A call's answer: the counters it reads or adds to.
fn answer(counts: &mut BTreeMap<String, i64>, method: &str, args: &Value) -> Result<Value, String> {
    let name = args["name"]
        .as_str()
        .ok_or("`name` must be a string")?
        .to_owned();
    match method {
        "add" => {
            let by = args
                .get("by")
                .map_or(Some(1), Value::as_i64)
                .ok_or("`by` must be an integer")?;
            let value = counts.entry(name.clone()).or_default();
            *value += by;
            Ok(json!({"name": name, "value": *value}))
        }
        "read" => Ok(json!({"name": name, "value": counts.get(&name).copied().unwrap_or(0)})),
        other => Err(format!("no method `{other}`")),
    }
}

fn serve(mut control: UnixStream) -> io::Result<()> {
    send(
        &mut control,
        &ServiceMessage::ServiceHello {
            schedr_version: env!("CARGO_PKG_VERSION").to_owned(),
            mode: "service".to_owned(),
            protocol: SERVICE_PROTOCOL,
            name: "counter".to_owned(),
            versions: vec!["1.0".to_owned()],
            methods: Some(vec!["add".to_owned(), "read".to_owned()]),
            // No fingerprints: they are the Python interface's; a service may list them (the
            // `python -m schedr_extension.schemas` output), its callers then checked.
            signatures: None,
        },
    )?;
    let (welcome, _) = receive(&mut control)?;
    if !matches!(
        serde_json::from_slice(&welcome),
        Ok(ToService::ServiceWelcome { .. })
    ) {
        return Err(io::Error::other("the worker refused the service"));
    }
    send(&mut control, &ServiceMessage::Ready)?;
    let mut counts = BTreeMap::new();
    let mut callers: Vec<(String, UnixStream)> = Vec::new();
    loop {
        let mut polled: Vec<PollFd<'_>> = std::iter::once(control.as_fd())
            .chain(callers.iter().map(|(_, stream)| stream.as_fd()))
            .map(|fd| PollFd::from_borrowed_fd(fd, PollFlags::IN))
            .collect();
        loop {
            match poll(&mut polled, None) {
                Err(Errno::INTR) => {}
                done => break done.map(drop)?,
            }
        }
        let ready: Vec<bool> = polled.iter().map(|p| !p.revents().is_empty()).collect();
        drop(polled);
        // Those polled: one connected below waits for the next pass.
        let polled_callers = callers.len();
        if ready[0] {
            let (body, fd) = receive(&mut control)?;
            if let (
                Ok(ToService::AttemptConnected {
                    attempt_id, caller, ..
                }),
                Some(fd),
            ) = (serde_json::from_slice(&body), fd)
            {
                println!("caller {caller:?} of {attempt_id} connected");
                send(
                    &mut control,
                    &ServiceMessage::AttemptAccepted {
                        attempt_id: attempt_id.clone(),
                    },
                )?;
                callers.push((attempt_id, UnixStream::from(fd)));
            }
        }
        let mut closed = Vec::new();
        for (index, (attempt_id, stream)) in callers[..polled_callers].iter_mut().enumerate() {
            if !ready[index + 1] {
                continue;
            }
            let Ok((body, _)) = receive(stream) else {
                println!("caller of {attempt_id} closed");
                closed.push(index);
                continue;
            };
            if let Ok(CallMessage::Call { id, method, args }) = serde_json::from_slice(&body) {
                let reply = match answer(&mut counts, &method, &args) {
                    Ok(result) => CallMessage::Answer { id, result },
                    Err(message) => CallMessage::CallFailed { id, message },
                };
                if send(stream, &reply).is_err() {
                    closed.push(index);
                }
            }
        }
        for index in closed.into_iter().rev() {
            callers.remove(index);
        }
    }
}

fn main() -> ExitCode {
    let Some(fd) = std::env::var(SERVICE_FD_ENV)
        .ok()
        .and_then(|fd| fd.parse().ok())
    else {
        eprintln!("{SERVICE_FD_ENV} is not set: a service is started by a schedr worker");
        return ExitCode::from(2);
    };
    match inherited(fd).map_err(io::Error::other).and_then(serve) {
        Ok(()) => ExitCode::SUCCESS,
        // Its worker gone (it closed the control socket): stopped.
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("counter service: {error}");
            ExitCode::FAILURE
        }
    }
}
