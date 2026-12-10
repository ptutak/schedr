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

/// A bus of `kind` with `kafka` properties (or a RabbitMQ URL).
fn bus(name: &str, kind: schedr_config::config::BusKind) -> schedr_config::config::PostmanBus {
    schedr_config::config::PostmanBus {
        name: name.to_owned(),
        kind,
        prefix: "schedr-".to_owned(),
        kafka: std::collections::BTreeMap::new(),
        rabbitmq: None,
    }
}

/// Decision notes 86 and 87: a bus is planned with its secrets read from their files, read in
/// `<prefix><federation>.<id>`; a postman with a bus has a key to sign with.
#[test]
fn a_bus_is_planned_with_its_secrets_read_and_needs_a_key() {
    use schedr_config::config::{BusKind, RabbitMqBus};
    let dir = tempfile::tempdir().unwrap();
    let key_file = dir.path().join("key");
    keys::Keys::create(&key_file).unwrap();
    let password = dir.path().join("password");
    std::fs::write(&password, "s3cret\n").unwrap();
    let mut kafka = bus("main", BusKind::Kafka);
    kafka.kafka = [
        ("bootstrap.servers", "kafka:9092"),
        ("sasl.password_file", password.to_str().unwrap()),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .into();
    let mut rabbit = bus("backup", BusKind::Rabbitmq);
    rabbit.prefix = "acme-".to_owned();
    rabbit.rabbitmq = Some(RabbitMqBus {
        url: "amqps://schedr@rabbit/%2f".to_owned(),
        password_file: Some(password.clone()),
    });
    let with = |key: Option<&std::path::Path>| {
        let (kafka, rabbit, key) = (kafka.clone(), rabbit.clone(), key.map(ToOwned::to_owned));
        Plan::of(&config(move |c| {
            c.postman.buses = vec![kafka, rabbit];
            c.postman.key_file = key;
        }))
    };
    let plan = with(Some(&key_file)).unwrap();
    assert_eq!(
        plan.buses,
        [
            BusPlan {
                name: "main".to_owned(),
                prefix: "schedr-".to_owned(),
                reader: "schedr-acme.eu-postman".to_owned(),
                broker: Broker::Kafka(
                    [
                        ("bootstrap.servers", "kafka:9092"),
                        ("sasl.password", "s3cret")
                    ]
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                    .into()
                ),
            },
            BusPlan {
                name: "backup".to_owned(),
                prefix: "acme-".to_owned(),
                reader: "acme-acme.eu-postman".to_owned(),
                broker: Broker::Rabbitmq(
                    "amqps://schedr@rabbit/%2f".to_owned(),
                    Some("s3cret".to_owned())
                ),
            },
        ]
    );
    assert!(
        !format!("{:?}", plan.buses).contains("s3cret"),
        "secrets never shown"
    );
    assert_eq!(plan.bus_most, (10_000, 1_000));
    assert_eq!(
        plan.bus_timing,
        (Duration::from_secs(30), Duration::from_mins(10))
    );
    let refused = with(None).unwrap_err().to_string();
    assert!(
        refused.contains("[postman] key_file is not set"),
        "{refused}"
    );
}

/// Decision note 86: what a bus can't be, said with what to do.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one case a line, the cases each a refusal"
)]
fn a_bus_that_cant_work_is_refused() {
    use schedr_config::config::{BusKind, PostmanBus, RabbitMqBus};
    let dir = tempfile::tempdir().unwrap();
    let key_file = dir.path().join("key");
    keys::Keys::create(&key_file).unwrap();
    let kafka = |properties: &[(&str, &str)]| {
        let mut b = bus("main", BusKind::Kafka);
        b.kafka = properties
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        b
    };
    let servers = ("bootstrap.servers", "k:9092");
    let cases: Vec<(Vec<PostmanBus>, &str)> = vec![
        (vec![kafka(&[])], "needs \"bootstrap.servers\""),
        (
            vec![kafka(&[servers, ("sasl.password", "x")])],
            "\"sasl.password\" is a secret: put it in a file and give \"sasl.password_file\"",
        ),
        (
            vec![kafka(&[servers, ("ssl.key.password", "x")])],
            "is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("ssl.key.pem", "-----BEGIN PRIVATE KEY-----"),
            ])],
            "\"ssl.key.pem\" is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("sasl.oauthbearer.assertion.private.key.pem", "k"),
            ])],
            "is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("sasl.oauthbearer.assertion.private.key.passphrase", "p"),
            ])],
            "is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("sasl.oauthbearer.config", "principal=x"),
            ])],
            "is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("sasl.jaas.config", "x required password=y;"),
            ])],
            "is a secret",
        ),
        (
            vec![kafka(&[
                servers,
                ("ssl.ca.pem", "x"),
                ("ssl.ca.pem_file", "/f"),
            ])],
            "both given",
        ),
        (
            vec![kafka(&[servers, ("sasl.password_file", "/no/such/file")])],
            "/no/such/file can't be read",
        ),
        (vec![kafka(&[servers]), kafka(&[servers])], "listed twice"),
        (
            vec![PostmanBus {
                prefix: "schedr/".to_owned(),
                ..kafka(&[servers])
            }],
            "prefix \"schedr/\" is ASCII letters",
        ),
        (
            vec![PostmanBus {
                rabbitmq: Some(RabbitMqBus {
                    url: "amqp://h".to_owned(),
                    password_file: None,
                }),
                ..kafka(&[servers])
            }],
            "kind = \"kafka\" takes [postman.buses.kafka]",
        ),
        (
            vec![bus("main", BusKind::Rabbitmq)],
            "needs [postman.buses.rabbitmq] url",
        ),
        (
            vec![PostmanBus {
                kind: BusKind::Rabbitmq,
                ..kafka(&[servers])
            }],
            "kind = \"rabbitmq\" takes [postman.buses.rabbitmq]",
        ),
    ];
    for (buses, says) in cases {
        let key_file = key_file.clone();
        let refused = Plan::of(&config(move |c| {
            c.postman.buses = buses;
            c.postman.key_file = Some(key_file);
        }))
        .unwrap_err()
        .to_string();
        assert!(refused.contains(says), "{refused}\nexpected: {says}");
    }
}

/// A planned bus opens as its kind's driver; librdkafka's refusal of a property is said with
/// the bus's name.
#[cfg(all(feature = "kafka", feature = "rabbitmq"))]
#[test]
fn a_planned_bus_opens_as_its_driver() {
    let kafka = BusPlan {
        name: "main".to_owned(),
        prefix: "schedr-".to_owned(),
        reader: "g".to_owned(),
        broker: Broker::Kafka([("bootstrap.servers".to_owned(), "127.0.0.1:1".to_owned())].into()),
    };
    assert!(matches!(
        kafka.open(10, (Duration::from_secs(1), Duration::from_mins(2))),
        Ok(Driver::Kafka(_))
    ));
    let bad = BusPlan {
        broker: Broker::Kafka([("no.such".to_owned(), "x".to_owned())].into()),
        ..kafka
    };
    let refused = bad
        .open(10, (Duration::from_secs(1), Duration::from_mins(2)))
        .unwrap_err()
        .to_string();
    assert!(
        refused.starts_with("[[postman.buses]] `main`: "),
        "{refused}"
    );
    let rabbit = BusPlan {
        name: "r".to_owned(),
        prefix: "schedr-".to_owned(),
        reader: "q".to_owned(),
        broker: Broker::Rabbitmq("amqp://u@h/%2f".to_owned(), None),
    };
    assert!(matches!(
        rabbit.open(10, (Duration::from_secs(1), Duration::from_mins(2))),
        Ok(Driver::Rabbitmq(_))
    ));
}

/// A build without a bus's driver says so when the bus is opened.
#[cfg(not(feature = "kafka"))]
#[test]
fn a_build_without_the_driver_says_so() {
    let kafka = BusPlan {
        name: "main".to_owned(),
        prefix: "schedr-".to_owned(),
        reader: "g".to_owned(),
        broker: Broker::Kafka([("bootstrap.servers".to_owned(), "h:1".to_owned())].into()),
    };
    let refused = kafka
        .open(10, (Duration::from_secs(1), Duration::from_mins(2)))
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("built without that bus's driver"),
        "{refused}"
    );
}
