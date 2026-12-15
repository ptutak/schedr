use rustls::pki_types::pem::PemObject;

use super::*;

/// B357: a refused handshake is a warning, one its peer left half-way a debug line.
#[test]
fn a_refused_handshake_warns_and_one_ended_half_way_doesnt() {
    let peer = SocketAddr::from(([127, 0, 0, 1], 4443));
    let refused = io::Error::new(io::ErrorKind::InvalidData, "unknown issuer");
    assert_eq!(handshake_failed(peer, &refused), tracing::Level::WARN);
    for kind in [io::ErrorKind::UnexpectedEof, io::ErrorKind::ConnectionReset] {
        assert_eq!(
            handshake_failed(peer, &io::Error::from(kind)),
            tracing::Level::DEBUG
        );
    }
}

/// B357: a handshake's outcome hands on its stream, and none when it failed or timed out.
#[test]
fn a_handshake_hands_on_its_stream_only_when_it_succeeded() {
    let peer = SocketAddr::from(([127, 0, 0, 1], 4443));
    assert_eq!(handshake_done(peer, Some(Ok("stream"))), Some("stream"));
    let refused: io::Result<&str> = Err(io::Error::new(io::ErrorKind::InvalidData, "no"));
    assert_eq!(handshake_done(peer, Some(refused)), None);
    assert_eq!(handshake_done::<&str>(peer, None), None);
}

/// B357: a handshake that succeeds hands its connection on, as TLS (the other unit tests reach
/// this only when their own handshake happens to finish before they end).
#[tokio::test]
async fn a_completed_handshake_hands_its_connection_on() {
    let dir = tempfile::TempDir::new().unwrap();
    let tls = crate::Tls::load(
        // The master's name for the server, the worker's for the client it lets in.
        crate::testing::TestCa::new("schedr test CA").write(
            dir.path(),
            "role",
            &["schedr-master", "schedr-worker"],
        ),
        &crate::RoleNames::new("schedr-worker", "schedr-ui", "schedr-postman"),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut incoming = incoming(listener, Some(tls.clone()), Protocol::Grpc, ACCEPT_RETRY).unwrap();
    let address = incoming.local_addr();
    let client = tokio::spawn(async move {
        let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("schedr-master").unwrap();
        tokio_rustls::TlsConnector::from(tls.grpc_client())
            .connect(name, tcp)
            .await
            .unwrap()
    });
    let accepted = tokio::time::timeout(
        Duration::from_secs(10),
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut incoming).poll_next(cx)),
    )
    .await
    .expect("a connection handed on")
    .expect("the listener open")
    .unwrap();
    assert!(matches!(accepted, Conn::Tls(_)), "handed on as TLS");
    drop(client.await.unwrap());
}

/// Decision 520: a peer's certificate names a worker by `<id>.<worker_name>`, exactly; a
/// wildcard names no one, nor another worker's name, nor a plain connection.
#[test]
fn a_certificate_names_its_own_worker_and_no_other() {
    let ca = crate::testing::TestCa::new("schedr CA");
    let peer = |names: &[&str]| Peer {
        remote_addr: None,
        certificate: Some(
            CertificateDer::from_pem_slice(ca.issue(names).cert.as_bytes())
                .unwrap()
                .into_owned(),
        ),
    };
    let pod = peer(&["schedr-worker", "w-7f9c.schedr-worker"]);
    assert_eq!(pod.names_worker("w-7f9c", "schedr-worker"), Ok(()));
    // DNS names ignore case and worker IDs don't: an uppercase ID is no certificate's.
    assert!(
        pod.names_worker("W-7F9C", "schedr-worker")
            .unwrap_err()
            .contains("lowercase")
    );
    let other = pod.names_worker("w-other", "schedr-worker").unwrap_err();
    assert!(
        other.contains("doesn't name `w-other.schedr-worker`"),
        "{other}"
    );
    // The shared certificate names the role only.
    assert!(
        peer(&["schedr-worker"])
            .names_worker("w-7f9c", "schedr-worker")
            .is_err()
    );
    // A wildcard would pass the usual name check for any ID.
    let wildcard = peer(&["schedr-worker", "*.schedr-worker"]);
    assert!(wildcard.names_worker("w-7f9c", "schedr-worker").is_err());
    assert!(
        pod.names_worker("w_7f9c", "schedr-worker")
            .unwrap_err()
            .contains("DNS label")
    );
    let plain = Peer {
        remote_addr: None,
        certificate: None,
    };
    assert!(
        plain
            .names_worker("w-7f9c", "schedr-worker")
            .unwrap_err()
            .contains("no certificate")
    );
}
