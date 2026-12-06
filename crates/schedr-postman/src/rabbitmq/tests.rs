use pretty_assertions::assert_eq;

use super::*;

/// Decision note 86: the password comes from its file, never the URL.
#[test]
fn a_password_in_the_url_is_refused() {
    for (url, has) in [
        ("amqp://user:secret@host:5672/%2f", true),
        ("amqps://user:@host/vhost", true),
        ("amqp://user@host:5672/%2f", false),
        ("amqp://host", false),
        ("amqp://host/v?x=a:b@c", false),
    ] {
        assert_eq!(url_has_password(url), has, "{url}");
    }
    let refused = RabbitBus::new(
        "amqp://u:p@host",
        None,
        "schedr-",
        "q",
        10,
        Duration::from_secs(1),
    )
    .unwrap_err();
    assert!(refused.contains("password_file"), "{refused}");
    let refused = RabbitBus::new(
        "http://host",
        None,
        "schedr-",
        "q",
        10,
        Duration::from_secs(1),
    )
    .unwrap_err();
    assert!(refused.contains("isn't an AMQP url"), "{refused}");
}

/// The password from its file goes into the URI, never shown.
#[test]
fn the_password_file_goes_into_the_uri_and_isnt_shown() {
    let bus = RabbitBus::new(
        "amqp://schedr@broker:5672/%2f",
        Some("s3cret".to_owned()),
        "schedr-",
        "schedr-acme.p",
        70_000,
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(bus.uri.authority.userinfo.password, "s3cret");
    assert_eq!(bus.prefetch, u16::MAX, "capped at AMQP's most");
    assert!(!format!("{bus:?}").contains("s3cret"));
    assert_eq!(bus.topic("orders.paid"), "schedr-orders.paid");
}

/// A broker that isn't there: the call fails within the timeout, saying so, and the next one
/// tries again.
#[tokio::test]
async fn no_broker_fails_each_call_within_its_timeout() {
    let bus = RabbitBus::new(
        "amqp://u@127.0.0.1:1/%2f",
        None,
        "schedr-",
        "q",
        10,
        Duration::from_secs(2),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let error = bus.read(5).await.unwrap_err();
    assert!(
        error.contains("connecting failed") || error.contains("no answer"),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(bus.read(5).await.is_err(), "tried again");
}

/// Codex's review of M5.4m: an idle look takes what came from memory alone: with no
/// connection it gives nothing at once, connecting nowhere (the round's read connects).
#[tokio::test]
async fn an_idle_look_never_connects() {
    let bus = RabbitBus::new(
        "amqp://u@127.0.0.1:1/%2f",
        None,
        "schedr-",
        "q",
        10,
        Duration::from_secs(2),
    )
    .unwrap();
    let started = std::time::Instant::now();
    assert_eq!(bus.received(5).len(), 0);
    assert!(started.elapsed() < Duration::from_millis(100));
    assert!(bus.link.lock().await.is_none(), "nothing connected");
}

/// agy's review of M5.4e: `amqps://` has a TLS backend (rustls, the platform's roots): it gets
/// as far as connecting, never "AMQPS requires a TLS backend".
#[tokio::test]
async fn amqps_has_a_tls_backend() {
    let bus = RabbitBus::new(
        "amqps://u@127.0.0.1:1/%2f",
        None,
        "schedr-",
        "q",
        10,
        Duration::from_secs(2),
    )
    .unwrap();
    let error = bus.read(1).await.unwrap_err();
    assert!(!error.contains("requires a TLS backend"), "{error}");
}

#[tokio::test]
async fn a_confirm_that_never_comes_fails_alone() {
    // Codex's review of the batching: one deadline over the whole batch threw away the confirms
    // that had come, so what the broker took counted as refused and went out again.
    let timeout = Duration::from_millis(200);
    let deadline = tokio::time::Instant::now() + timeout;
    let came = futures_util::future::ready(Ok(lapin::Confirmation::Ack(None))).boxed();
    let never = futures_util::future::pending::<Result<lapin::Confirmation, String>>().boxed();
    let answers = confirmations(deadline, timeout, [("schedr-a", came), ("schedr-b", never)]).await;
    assert_eq!(answers.len(), 2);
    assert!(
        matches!(answers[0], Ok(bus::Published::Kept)),
        "{answers:?}"
    );
    assert!(
        answers[1]
            .as_ref()
            .is_err_and(|e| e.contains("no confirm within")),
        "{answers:?}"
    );
}
