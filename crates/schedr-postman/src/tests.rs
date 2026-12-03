use pretty_assertions::assert_eq;
use schedr_config::config::{Config, PostmanDeployment, PostmanPeer};

use super::*;

fn config(f: impl FnOnce(&mut Config)) -> Config {
    let mut config = Config::default();
    config.postman.id = Some("eu-postman".to_owned());
    config.postman.federation = Some("acme".to_owned());
    config.postman.deployments = vec![PostmanDeployment {
        name: "eu".to_owned(),
        url: "http://eu:8084".to_owned(),
        token_file: None,
    }];
    f(&mut config);
    config
}

/// Decision note 80: what `schedr-postman` needs of `[postman]`, said with the key to set.
#[test]
fn a_postman_starts_only_with_its_id_federation_and_deployments() {
    let plan = Plan::of(&config(|_| {})).unwrap();
    assert_eq!(plan.id, "eu-postman");
    assert_eq!(plan.settings.federation, "acme");
    assert_eq!(plan.settings.refusals_before_out, 3);
    assert_eq!(plan.settings.seen, (100_000, Duration::from_mins(10)));
    assert_eq!(plan.round, Duration::from_secs(1));
    assert_eq!(plan.targets[0].url, "http://eu:8084");
    assert!(plan.keys.is_none());
    for (change, says) in [
        (
            Box::new(|c: &mut Config| c.postman.id = None) as Box<dyn Fn(&mut Config)>,
            "[postman] id is not set",
        ),
        (
            Box::new(|c: &mut Config| c.postman.federation = None),
            "SCHEDR_CONFIG__POSTMAN__FEDERATION",
        ),
        (
            Box::new(|c: &mut Config| c.postman.deployments.clear()),
            "[[postman.deployments]] lists none",
        ),
        (
            Box::new(|c: &mut Config| {
                c.postman.peers = vec![PostmanPeer {
                    name: "partner".to_owned(),
                    keys: vec!["c2hvcnQ=".to_owned()],
                }];
            }),
            "isn't an Ed25519 public key",
        ),
    ] {
        let refused = Plan::of(&config(change)).unwrap_err().to_string();
        assert!(refused.contains(says), "{refused}");
    }
}

/// agy's review of M5.4d: a deployment's token is its file's, followed as the webserver follows
/// its own, so a token changed there is the one sent; one too short or missing is refused.
#[test]
fn a_deployments_token_is_followed_in_its_file_and_a_bad_one_refused() {
    let dir = tempfile::tempdir().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "a-postman-token-long-enough\n").unwrap();
    let with_token = |path: &std::path::Path| {
        let path = path.to_owned();
        config(move |c| {
            c.postman.deployments[0].token_file = Some(path);
            c.timings.auth_recheck = Duration::ZERO;
        })
    };
    let plan = Plan::of(&with_token(&token)).unwrap();
    let followed = plan.targets[0].token.clone().unwrap();
    assert_eq!(followed.current().0.as_str(), "a-postman-token-long-enough");
    assert!(
        !format!("{:?}", plan.targets[0]).contains("long-enough"),
        "never shown"
    );
    std::fs::write(&token, "another-postman-token-of-a-length\n").unwrap();
    assert_eq!(
        followed.current().0.as_str(),
        "another-postman-token-of-a-length"
    );
    std::fs::write(&token, "short\n").unwrap();
    let refused = Plan::of(&with_token(&token)).unwrap_err().to_string();
    assert!(refused.contains("token_file"), "{refused}");
    let missing = Plan::of(&with_token(&dir.path().join("none")))
        .unwrap_err()
        .to_string();
    assert!(missing.contains("token_file"), "{missing}");
}

#[test]
fn its_key_is_read_when_named() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postman.key");
    let made = keys::Keys::create(&path).unwrap();
    let plan = Plan::of(&config(|c| c.postman.key_file = Some(path.clone()))).unwrap();
    assert_eq!(plan.keys.unwrap().public(), made.public());
}
