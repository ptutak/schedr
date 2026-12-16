use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use pretty_assertions::assert_eq;
use schedr_agent::memory::STANDALONE_RESERVE;
use schedr_config::config::Interpreter;
use tempfile::TempDir;

use super::*;

mod access;
mod database;
mod lease;
mod master;
mod settings;
mod ui;
mod webserver;
mod worker;

fn config() -> Config {
    let mut config = Config::default();
    // Roles started here bind their ops port: a free one.
    config.ops.port = 0;
    config
        .interpreters
        .insert("python".to_owned(), Interpreter::path("/usr/bin/python3"));
    config
}

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

async fn memory_db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    db.migrate().await.unwrap();
    db
}

#[tokio::test]
async fn the_roles_say_what_they_miss() {
    for error in [
        Box::pin(master(&config(), false)).await,
        webserver(&config()).await,
    ] {
        let error = error.unwrap_err().to_string();
        assert!(error.contains("needs [tls] ca"), "{error}");
    }
    let mut mesh = config();
    mesh.tls.mode = TlsMode::Mesh;
    assert!(matches!(
        Box::pin(master(&mesh, false)).await,
        Err(AppError::NoDatabase)
    ));
    assert!(matches!(webserver(&mesh).await, Err(AppError::NoDatabase)));
    let error = Box::pin(worker(&config(), &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no master to connect to: set [worker] master_url"),
        "{error}"
    );
    let mut bad_url = config();
    bad_url.worker.master_url = Some("schedr-master:8070".to_owned());
    let error = Box::pin(worker(&bad_url, &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("needs the https:// scheme"),
        "{error}"
    );
    let mut no_certificates = config();
    no_certificates.worker.master_url = Some("https://schedr-master:8070".to_owned());
    let error = Box::pin(worker(&no_certificates, &env(&[("HOME", "/h")])))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("needs [tls] ca"), "{error}");
}

#[tokio::test]
async fn until_completes_once_asked_to_stop() {
    let (stop, stopped) = watch::channel(0);
    let waiting = tokio::spawn(until(stopped));
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    stop.send(1).unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_signal_stop_starts_unstopped() {
    // The signal itself is exercised by the integration tests (a real SIGTERM).
    assert_eq!(*stop_on_signal().borrow(), 0);
}

#[tokio::test]
async fn the_ops_port_is_bound_and_logged() {
    let mut config = config();
    config.ops.bind = std::net::IpAddr::from([127, 0, 0, 1]);
    config.ops.port = 0;
    let (stop, stopped) = watch::channel(0);
    let ops = crate::ops::Ops::new(
        prometheus_client::registry::Registry::default(),
        Health::new(Duration::from_secs(120)),
    );
    let (bound, serving) = start_ops(&config, "master", ops, &stopped).await.unwrap();
    assert_ne!(bound.port(), 0);
    stop.send(1).unwrap();
    // Its task ends with the stop: waited for, so the test always sees it end (B357).
    tokio::time::timeout(Duration::from_secs(10), serving)
        .await
        .expect("the ops port stops")
        .unwrap();
}

fn ui_config(deployments: &[(&str, &str)]) -> Config {
    let mut config = config();
    config.ui.deployments = deployments
        .iter()
        .map(|(name, url)| schedr_config::config::UiDeployment {
            name: (*name).to_owned(),
            url: (*url).to_owned(),
            token_file: None,
        })
        .collect();
    config
}

/// What `f` logs at `warn`, as text.
fn warnings_of(f: impl FnOnce()) -> String {
    use std::sync::{Arc, Mutex};
    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buffer = Buffer::default();
    let writer = buffer.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, f);
    let logged = buffer.0.lock().unwrap().clone();
    String::from_utf8(logged).unwrap()
}
