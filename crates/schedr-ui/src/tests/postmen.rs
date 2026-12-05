//! The federated postman UI (decision notes 61 and 97): `schedr ui` listing postmen shows their
//! map as its one page.

use pretty_assertions::assert_eq;

use super::*;

fn view(id: &str, federation: &str, key: &str, trusts: &str) -> Value {
    json!({
        "id": id, "federation": federation, "version": "1.4.0", "copy": "c", "key": key,
        "at": "2026-12-05T12:00:00Z",
        "buses": [{"name": "main", "kind": "kafka", "brokers": ["k:9092"], "prefix": "schedr-"}],
        "peers": [{"name": trusts, "fingerprints": ["key-of-".to_owned() + trusts]}],
        "deployments": [{"name": format!("{federation}-eu"), "sender": format!("{federation}-eu"),
            "listening": [{"listened": "orders.", "messages": ["trusted"]}]}],
        "counts": [], "unverified": [], "copies": [], "counted": "copies"
    })
}

fn postman(name: &str, answer: Option<Value>) -> Postman<Scripted> {
    let mut answers = BTreeMap::new();
    if let Some(view) = answer {
        answers.insert("/view".to_owned(), (200, view));
    }
    Postman {
        name: name.to_owned(),
        transport: Scripted {
            answers,
            down: false,
            ..Scripted::default()
        },
        proof: "token",
    }
}

fn ui(postmen: Vec<Postman<Scripted>>) -> axum::Router {
    router(Ui {
        deployments: Vec::new(),
        postmen,
        docs_dir: None,
        timings: crate::live::UiTimings::default(),
        auth: schedr_api::auth::Auth::default(),
        config: json!({}),
        process_id: String::new(),
        host: String::new(),
    })
}

/// Decision note 97: listing postmen, the UI's one page is their map: both federations, the
/// broker, trust both ways; the header links to it alone; another page isn't there.
#[tokio::test]
async fn a_ui_listing_postmen_draws_their_map() {
    let app = ui(vec![
        postman(
            "acme",
            Some(view("acme-postman", "acme", "key-of-acme", "globex")),
        ),
        postman(
            "globex",
            Some(view("globex-postman", "globex", "key-of-globex", "acme")),
        ),
        postman("initech", None),
    ]);
    let (status, html) = get(&app, "/", &[]).await;
    assert_eq!(status, StatusCode::OK, "{html}");
    for drawn in [
        "acme-postman",
        "globex-postman",
        "kafka k:9092",
        "class=\"trust",
        "federation-label",
        "acme-eu",
    ] {
        assert!(html.contains(drawn), "{drawn} missing");
    }
    assert!(
        html.contains("postman `initech` doesn"),
        "the one not answering warned"
    );
    assert!(html.contains(">Postmen</a>"));
    assert!(
        !html.contains(">DAGs</a>"),
        "the header links to the map alone"
    );
    let (status, missing) = get(&app, "/runs", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        !missing.contains(">DAGs</a>") && missing.contains(">Postmen</a>"),
        "a 404 here has the postmen's header (agy's review of M5.4g)"
    );
    // The name filter.
    let (_, filtered) = get(&app, "/?prefix=people.", &[]).await;
    assert!(!filtered.contains("acme-eu"), "nothing under people.");
}

/// agy's review of M5.4g: a postman refusing the UI says why in JSON, and the page says it.
#[tokio::test]
async fn a_postman_refusing_the_ui_is_shown_with_its_reason() {
    let mut refusing = postman("acme", None);
    refusing.transport.answers.insert(
        "/view".to_owned(),
        (
            403,
            json!({"error": "the view is for `schedr ui` alone, proven by its token"}),
        ),
    );
    let app = ui(vec![refusing]);
    let (status, html) = get(&app, "/", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        html.contains("answered 403: the view is for `schedr ui` alone"),
        "{html}"
    );
}

/// agy's second review of M5.4g: asked to sign in, the federated postman UI keeps its own
/// header, linking to no deployment's page.
#[tokio::test]
async fn the_sign_in_page_keeps_the_postmen_header() {
    use schedr_config::{AuthMode, AuthSection};
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users");
    std::fs::write(
        &users,
        format!("anna:{}\n", bcrypt::hash("secret", 4).unwrap()),
    )
    .unwrap();
    let section = AuthSection {
        mode: AuthMode::Basic,
        users_file: Some(users),
        ..AuthSection::default()
    };
    let app = router(Ui {
        deployments: Vec::new(),
        postmen: vec![postman("acme", None)],
        docs_dir: None,
        timings: crate::live::UiTimings::default(),
        auth: schedr_api::auth::Auth::from_config(
            &section,
            None,
            schedr_api::auth::AuthTimings::default(),
        )
        .unwrap(),
        config: json!({}),
        process_id: String::new(),
        host: String::new(),
    });
    let (status, html) = get(&app, "/", &[]).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        html.contains(">Postmen</a>") && !html.contains(">DAGs</a>"),
        "{html}"
    );
}
