use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pretty_assertions::assert_eq;
use rstest::rstest;

use super::*;
use crate::config::{ChannelKind, SmtpTls};
use crate::roots::Root;
use crate::sources::OverrideValue;

const FILE: &str = "/etc/schedr/config.toml";

fn env(vars: &[(&str, &str)]) -> BTreeMap<String, String> {
    vars.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn file(contents: &str) -> FileSource<'_> {
    FileSource {
        path: Path::new(FILE),
        contents,
    }
}

fn flag(key: &str, value: &str) -> Override {
    Override {
        key: key.into(),
        value: value.into(),
        flag: format!("--{key}"),
    }
}

#[test]
fn no_sources_gives_the_defaults_with_the_builtin_python() {
    let config = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(config.dags.interpreter, "python");
    assert_eq!(config.interpreters["python"], Interpreter::path("python3"));
    assert_eq!(config.builtin_python.as_deref(), Some("built-in default"));
    assert_eq!(config.dag_roots, Vec::<Root>::new());
    assert_eq!(config.script_roots, Vec::<Root>::new());
    assert_eq!(config.ops.port, 8090);
}

#[test]
fn precedence_is_flags_then_environment_then_file() {
    let contents = "[ops]\nport = 9001\n[master]\ncancel_grace = \"1m\"\n[log]\nlevel = \"warn\"\n";
    let vars = env(&[
        ("SCHEDR_CONFIG__OPS__PORT", "9002"),
        ("SCHEDR_CONFIG__LOG__LEVEL", "debug"),
    ]);
    let config = load(Some(file(contents)), &vars, &[flag("ops.port", "9003")]).unwrap();
    assert_eq!(config.ops.port, 9003);
    assert_eq!(config.log.level, "debug");
    assert_eq!(config.master.cancel_grace, Duration::from_secs(60));
    // A trigger's own, apart (the user, 2026-11-24): 5 s unless set.
    assert_eq!(config.triggers.cancel_grace, Duration::from_secs(5));
}

#[test]
fn a_list_comes_from_the_environment_as_an_array() {
    // The Helm chart's `passEnv` sets `[worker] pass_env` this way.
    let vars = env(&[(
        "SCHEDR_CONFIG__WORKER__PASS_ENV",
        r#"["MONGO_URI", "API_TOKEN"]"#,
    )]);
    let config = load(None, &vars, &[]).unwrap();
    assert_eq!(config.worker.pass_env, ["MONGO_URI", "API_TOKEN"]);
}

#[test]
fn resolves_dag_and_script_roots() {
    let contents = "[dags.roots]\netl = \"/git/dags/etl-repo\"\n";
    let vars = env(&[
        ("SCHEDR_DAG_PATH", "/git/dags/etl-repo:/git/dags/ml"),
        ("SCHEDR_SCRIPT_PATH", "/git/scripts/ops"),
    ]);
    let config = load(Some(file(contents)), &vars, &[]).unwrap();
    assert_eq!(
        config.dag_roots,
        vec![
            Root {
                name: "etl".into(),
                path: "/git/dags/etl-repo".into(),
                only: None
            },
            Root {
                name: "ml".into(),
                path: "/git/dags/ml".into(),
                only: None
            },
        ]
    );
    assert_eq!(
        config.script_roots,
        vec![Root {
            name: "ops".into(),
            path: "/git/scripts/ops".into(),
            only: None
        }]
    );
}

#[test]
fn a_configured_python_replaces_the_builtin_one() {
    let config = load(
        Some(file("[interpreters]\npython = \"/usr/bin/python3.14\"\n")),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(
        config.interpreters["python"],
        Interpreter::path("/usr/bin/python3.14")
    );
    assert_eq!(config.builtin_python, None);
}

#[test]
fn rejects_an_undefined_dag_interpreter() {
    let contents = "[dags]\ninterpreter = \"etl-venv\"\n[interpreters]\nbash = \"/bin/bash\"\n";
    let err = load(Some(file(contents)), &env(&[]), &[]).unwrap_err();
    assert_eq!(
        err,
        ConfigError::UnknownInterpreter {
            name: "etl-venv".into(),
            defined: "bash, python".into()
        }
    );
    assert_eq!(
        err.to_string(),
        "[dags] interpreter `etl-venv` is not defined in [interpreters] (defined: bash, python)"
    );
}

#[test]
fn rejects_invalid_roots() {
    let err = load(None, &env(&[("SCHEDR_DAG_PATH", "/git:/git/dags")]), &[]).unwrap_err();
    assert!(
        matches!(err, ConfigError::Roots(RootError::Nested { .. })),
        "{err:?}"
    );
    let err = load(None, &env(&[("SCHEDR_SCRIPT_PATH", "/a/x:/b/x")]), &[]).unwrap_err();
    assert!(
        matches!(err, ConfigError::Roots(RootError::DuplicateName { .. })),
        "{err:?}"
    );
}

#[test]
fn a_script_root_named_as_a_dag_root_is_an_error_until_renamed() {
    // Decision 299.
    let vars = env(&[
        ("SCHEDR_DAG_PATH", "/git/dags/etl"),
        ("SCHEDR_SCRIPT_PATH", "/git/scripts/etl"),
    ]);
    let err = load(None, &vars, &[]).unwrap_err();
    assert_eq!(
        err.to_string(),
        "SCHEDR_SCRIPT_PATH: `/git/scripts/etl` is named `etl`, as the DAG root `/git/dags/etl`; \
         rename one in [scripts.roots] or [dags.roots]"
    );
    let renamed = load(
        Some(file(
            "[scripts.roots]\netl-scripts = \"/git/scripts/etl\"\n",
        )),
        &vars,
        &[],
    )
    .unwrap();
    assert_eq!(renamed.script_roots[0].name, "etl-scripts");
}

#[test]
fn rejects_environment_errors() {
    let vars = env(&[
        ("SCHEDR_DAG_PATH", "/a"),
        ("SCHEDR_CONFIG__DAGS__PATH", "/b"),
    ]);
    let err = load(None, &vars, &[]).unwrap_err();
    assert!(
        matches!(err, ConfigError::Source(SourceError::AliasConflict { .. })),
        "{err:?}"
    );
}

#[test]
fn invalid_values_name_their_origin() {
    let err = load(Some(file("[ops]\nport = \"high\"\n")), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(err.contains("configuration file"), "{err}");
    assert!(err.contains(FILE), "{err}");

    let err = load(
        None,
        &env(&[("SCHEDR_CONFIG__DAGS__SETTLE_TIME", "soon")]),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("SCHEDR_CONFIG__DAGS__SETTLE_TIME"), "{err}");
    assert!(err.contains("is not a duration"), "{err}");
}

#[test]
fn rejects_unknown_keys_and_bad_toml() {
    let err = load(Some(file("[dags]\npoll = \"1m\"\n")), &env(&[]), &[]).unwrap_err();
    assert!(
        matches!(&err, ConfigError::Invalid(m) if m.contains("unknown field")),
        "{err:?}"
    );
    let err = load(Some(file("[dags\n")), &env(&[]), &[]).unwrap_err();
    assert!(matches!(err, ConfigError::Invalid(_)), "{err:?}");
}

#[test]
fn every_figment_error_is_kept_in_the_message() {
    let err = load(
        Some(file("[ops]\nport = \"a\"\n[master]\ncancel_grace = 5\n")),
        &env(&[]),
        &[],
    )
    .unwrap_err();
    let ConfigError::Invalid(message) = err else {
        panic!("expected Invalid, got {err:?}")
    };
    assert!(
        message.contains("port") || message.contains("cancel_grace"),
        "{message}"
    );
}

#[test]
fn a_relative_path_in_roots_is_made_absolute() {
    // B60: kept as given, a relative root broke parsing and task imports.
    let config = load(None, &env(&[("SCHEDR_DAG_PATH", "dags/local")]), &[]).unwrap();
    let here = std::env::current_dir().unwrap();
    assert_eq!(config.dag_roots[0].path, here.join("dags/local"));
}

#[test]
fn a_database_url_with_a_password_is_refused_from_the_file() {
    let contents = "[database]\nurl = \"postgres://schedr:secret@db/schedr\"\n";
    let err = load(Some(file(contents)), &env(&[]), &[]).unwrap_err();
    assert_eq!(
        err,
        ConfigError::SecretInFile {
            key: "database.url",
            env: "SCHEDR_CONFIG__DATABASE__URL"
        }
    );
    assert!(
        err.to_string().contains("never in the configuration file"),
        "{err}"
    );
}

#[test]
fn a_notifications_url_with_a_password_is_refused_from_the_file() {
    let contents = "[database]\nnotifications_url = \"postgres://schedr:secret@pg/schedr\"\n";
    let err = load(Some(file(contents)), &env(&[]), &[]).unwrap_err();
    assert_eq!(
        err,
        ConfigError::SecretInFile {
            key: "database.notifications_url",
            env: "SCHEDR_CONFIG__DATABASE__NOTIFICATIONS_URL"
        }
    );
    let vars = env(&[(
        "SCHEDR_CONFIG__DATABASE__NOTIFICATIONS_URL",
        "postgres://schedr:secret@pg/schedr",
    )]);
    let config = load(Some(file("")), &vars, &[]).unwrap();
    assert_eq!(
        config.database.notifications_url.as_deref(),
        Some("postgres://schedr:secret@pg/schedr")
    );
}

#[test]
fn a_database_url_with_a_password_is_accepted_from_the_environment() {
    let vars = env(&[(
        "SCHEDR_CONFIG__DATABASE__URL",
        "postgres://schedr:secret@db/schedr",
    )]);
    let config = load(Some(file("")), &vars, &[]).unwrap();
    assert_eq!(
        config.database.url.as_deref(),
        Some("postgres://schedr:secret@db/schedr")
    );
}

#[test]
fn a_database_url_without_a_password_may_be_in_the_file() {
    let contents = "[database]\nurl = \"postgres://schedr@db/schedr\"\n";
    let config = load(Some(file(contents)), &env(&[]), &[]).unwrap();
    assert_eq!(
        config.database.url.as_deref(),
        Some("postgres://schedr@db/schedr")
    );
}

#[test]
fn roles_take_bind_addresses_and_the_masters_url() {
    let defaults = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(defaults.master.bind.to_string(), "0.0.0.0");
    assert_eq!(defaults.webserver.bind.to_string(), "0.0.0.0");
    assert_eq!(defaults.worker.master_url, None);
    let vars = env(&[
        ("SCHEDR_CONFIG__MASTER__BIND", "127.0.0.1"),
        ("SCHEDR_CONFIG__WEBSERVER__BIND", "::1"),
        (
            "SCHEDR_CONFIG__WORKER__MASTER_URL",
            "http://schedr-master:8070",
        ),
    ]);
    let config = load(None, &vars, &[]).unwrap();
    assert_eq!(config.master.bind.to_string(), "127.0.0.1");
    assert_eq!(config.webserver.bind.to_string(), "::1");
    assert_eq!(
        config.worker.master_url.as_deref(),
        Some("http://schedr-master:8070")
    );
    let bad = load(
        None,
        &env(&[("SCHEDR_CONFIG__MASTER__BIND", "nowhere")]),
        &[],
    )
    .unwrap_err();
    assert!(
        bad.to_string()
            .contains("invalid IP address syntax for key \"SCHEDR_CONFIG__MASTER__BIND\""),
        "{bad}"
    );
}

#[test]
fn the_drain_times_must_fit_in_the_termination_grace_period() {
    // Exactly the grace period: the tasks get no time of their own, but it is allowed.
    let fits = load(
        Some(file(
            "[worker]\ntermination_grace_period = \"10s\"\n\
             drain_terminate_period = \"6s\"\n",
        )),
        &env(&[("SCHEDR_HIDDEN__WORKER__DRAIN_REPORT_PERIOD", "4s")]),
        &[],
    )
    .unwrap();
    assert_eq!(fits.worker.drain_terminate_period, Duration::from_secs(6));
    assert_eq!(fits.timings.drain_report_period, Duration::from_secs(4));
    let error = load(
        Some(file("[worker]\ntermination_grace_period = \"4s\"\n")),
        &env(&[]),
        &[],
    )
    .unwrap_err();
    assert_eq!(
        error,
        ConfigError::DrainPeriods {
            terminate_period: "3s".to_owned(),
            report_period: "2s".to_owned(),
            grace: "4s".to_owned(),
        }
    );
    assert!(
        error.to_string().starts_with(
            "[worker] drain_terminate_period (3s) + drain_report_period (2s) must not exceed"
        ),
        "{error}"
    );
}

#[test]
fn the_charts_fork_server_variables_make_an_interpreter_table() {
    // What the chart sets for its workers (`worker.forkServer`).
    let vars = env(&[
        (
            "SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH",
            "/usr/local/bin/python3",
        ),
        ("SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER", "true"),
        (
            "SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD",
            r#"["requests","pymongo"]"#,
        ),
    ]);
    let config = load(None, &vars, &[]).unwrap();
    let python = &config.interpreters["python"];
    assert_eq!(
        python.path,
        std::path::PathBuf::from("/usr/local/bin/python3")
    );
    assert!(python.fork_server);
    assert_eq!(python.preload, ["requests", "pymongo"]);
}

#[test]
fn the_grpc_message_size_is_read_from_the_file_and_env_within_its_range() {
    let from_file = load(
        Some(file("[grpc]\nmax_message_size = \"16MiB\"\n")),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(from_file.grpc.max_message_size, 16 * 1024 * 1024);
    let from_env = load(
        None,
        &env(&[("SCHEDR_CONFIG__GRPC__MAX_MESSAGE_SIZE", "1GiB")]),
        &[],
    )
    .unwrap();
    assert_eq!(from_env.grpc.max_message_size, 1024 * 1024 * 1024);
    for (size, shown) in [("4194303B", "4194303B"), ("2GiB", "2GiB")] {
        let error = load(
            None,
            &env(&[("SCHEDR_CONFIG__GRPC__MAX_MESSAGE_SIZE", size)]),
            &[],
        )
        .unwrap_err();
        assert_eq!(
            error,
            ConfigError::MessageSize {
                size: shown.to_owned()
            }
        );
        assert!(error.to_string().starts_with("[grpc] max_message_size ("));
    }
}

#[test]
fn mapping_max_instances_is_read_and_must_be_positive() {
    assert_eq!(
        load(None, &env(&[]), &[]).unwrap().mapping.max_instances,
        1024
    );
    let set = load(
        Some(file("[mapping]\nmax_instances = 50\n")),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(set.mapping.max_instances, 50);
    let zero = load(
        None,
        &env(&[("SCHEDR_CONFIG__MAPPING__MAX_INSTANCES", "0")]),
        &[],
    )
    .unwrap_err();
    assert_eq!(zero, ConfigError::NoInstances);
}

#[test]
fn backfill_max_runs_is_read_and_must_be_positive() {
    assert_eq!(load(None, &env(&[]), &[]).unwrap().backfill.max_runs, 1000);
    let set = load(Some(file("[backfill]\nmax_runs = 50\n")), &env(&[]), &[]).unwrap();
    assert_eq!(set.backfill.max_runs, 50);
    let zero = load(
        None,
        &env(&[("SCHEDR_CONFIG__BACKFILL__MAX_RUNS", "0")]),
        &[],
    )
    .unwrap_err();
    assert_eq!(zero, ConfigError::NoBackfillRuns);
}

#[test]
fn secret_storages_are_tables_by_name() {
    let toml = r#"
[secret_storage]
default = "main"
min_mask_length = 8

[secret_storage.main]
type = "db"
cache_ttl = "5s"
unmasked_prefixes = ["variables/"]

[secret_storage.other-db]
type = "db"
"#;
    let config = load(
        Some(file(toml)),
        &env(&[("SCHEDR_CONFIG__SECRET_STORAGE__MAIN__CACHE_TTL", "0s")]),
        &[],
    )
    .unwrap();
    let section = &config.secret_storage;
    assert_eq!(section.default.as_deref(), Some("main"));
    assert_eq!(section.min_mask_length, 8);
    assert_eq!(section.storages["main"].cache_ttl, Duration::ZERO);
    assert_eq!(section.storages["main"].unmasked_prefixes, ["variables/"]);
    assert_eq!(
        section.storages["other-db"].cache_ttl,
        Duration::from_secs(60)
    );
    let defaults = load(None, &env(&[]), &[]).unwrap().secret_storage;
    assert_eq!((defaults.default, defaults.min_mask_length), (None, 5));
    // `db` is standalone's own: a default without configuring it.
    let db = load(
        Some(file("[secret_storage]\ndefault = \"db\"\n")),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(db.secret_storage.default.as_deref(), Some("db"));
}

#[test]
fn a_vault_storage_takes_its_token_from_the_environment() {
    let toml = r#"
[secret_storage.vault]
type = "vault"
address = "https://vault.example.com:8200"
mount = "team/kv"
namespace = "team-x"
auth = { method = "token" }

[secret_storage.k8s]
type = "vault"
address = "https://vault.example.com:8200"
auth = { method = "kubernetes", role = "schedr-worker", mount = "k8s-prod" }

[secret_storage]
default = "vault"
"#;
    let config = load(
        Some(file(toml)),
        &env(&[("SCHEDR_CONFIG__SECRET_STORAGE__VAULT__TOKEN", "hvs.dev")]),
        &[],
    )
    .unwrap();
    let vault = &config.secret_storage.storages["vault"];
    assert_eq!(vault.token.as_deref(), Some("hvs.dev"));
    // Never printed, not even for debugging (the whole config's `Debug` holds it).
    assert!(!format!("{config:?}").contains("hvs.dev"), "{vault:?}");
    assert!(
        format!("{vault:?}").contains("token: Some(\"****\")"),
        "{vault:?}"
    );
    assert_eq!(vault.mount.as_deref(), Some("team/kv"));
    let k8s = config.secret_storage.storages["k8s"].auth.clone().unwrap();
    assert_eq!(k8s.role.as_deref(), Some("schedr-worker"));
    assert_eq!(k8s.mount.as_deref(), Some("k8s-prod"));
}

#[rstest::rstest]
#[case(
    "[secret_storage]\ndefault = \"vault\"\n",
    "default `vault` isn't a configured storage (configured: none"
)]
#[case("[secret_storage.\"a b\"]\ntype = \"db\"\n", "storage name `a b`")]
#[case(
    "[secret_storage.my__vault]\ntype = \"db\"\n",
    "storage name `my__vault`"
)]
#[case(
    "[secret_storage.default]\ntype = \"db\"\n",
    "expected a string for key \"default.secret_storage.default\""
)]
#[case(
    "[secret_storage.x]\ntype = \"file\"\n",
    "unknown variant: found `file`, expected ``db` or `vault``"
)]
#[case(
    "[secret_storage.x]\ntype = \"db\"\naddress = \"h\"\n",
    "[secret_storage.x] address: only a `type = \"vault\"` storage has it"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\nauth = { method = \"kubernetes\", role = \"r\" }\n",
    "[secret_storage.v] needs `address`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"vault:8200\"\nauth = { method = \"kubernetes\", role = \"r\" }\n",
    "address `vault:8200`: an http:// or https:// URL"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\n",
    "[secret_storage.v] needs `auth`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"kubernetes\" }\n",
    "auth method `kubernetes` needs `role`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"token\" }\n",
    "auth method `token` needs the token in SCHEDR_CONFIG__SECRET_STORAGE__V__TOKEN"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nmount = \"a//b\"\nauth = { method = \"kubernetes\", role = \"r\" }\n",
    "mount `a//b`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\ntoken = \"hvs.s3cr3t\"\nauth = { method = \"token\" }\n",
    "a token isn't written in the file; set SCHEDR_CONFIG__SECRET_STORAGE__V__TOKEN"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \" \", secret_id_file = \"/s\" }\n",
    "auth method `app_role` needs `role_id`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", secret_id_file = \"/s\" }\n",
    "auth method `app_role` needs `role_id`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\" }\n",
    "auth method `app_role` needs `secret_id_file`, a file holding the secret ID"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"\" }\n",
    "auth method `app_role` needs `secret_id_file`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"/s\", role = \"x\" }\n",
    "auth method `app_role` has no `role`, only: role_id, secret_id_file, mount"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id = \"s3cr3t\" }\n",
    "auth.secret_id: a secret ID isn't a configuration value; write it to a file and set `secret_id_file`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"token\", token = \"s3cr3t\" }\n",
    "auth.token: a token isn't written in the file; set SCHEDR_CONFIG__SECRET_STORAGE__V__TOKEN, or `token_file`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"token\", token_file = \"\" }\n",
    "auth method `token` needs a path in `token_file`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"token\", token_file = \"/t\", mount = \"m\" }\n",
    "auth method `token` has no `mount`, only: token_file"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"kubernetes\", role = \"r\", role_id = \"x\" }\n",
    "auth method `kubernetes` has no `role_id`, only: role, mount, token_file"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\ntoken = \"hvs.s3cr3t\"\nauth = { method = \"token\", token_file = \"/t\" }\n",
    "token: a token isn't written in the file"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nsecret_id = \"s3cr3t\"\nauth = { method = \"app_role\", role_id = \"r\" }\n",
    "secret_id: a secret ID isn't a configuration value"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"/s\", mount = \"approle/\" }\n",
    "mount `approle/`: a path such as `approle`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"kubernetes\", role = \"r\", token_file = \"\" }\n",
    "auth method `kubernetes` needs a path in `token_file`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"/s\", mount = \"app role\" }\n",
    "a path such as `approle`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"/s\", mount = \"approle?x=1\" }\n",
    "a path such as `approle`"
)]
#[case(
    "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\nauth = { method = \"app_role\", role_id = \"r\", secret_id_file = \"/s\", mount = \"approle#x\" }\n",
    "a path such as `approle`"
)]
#[case(
    "[secret_storage.x]\ntype = \"db\"\nunmasked_prefixes = [\"etl\"]\n",
    "unmasked_prefixes: `etl` isn't a path prefix ending with `/`"
)]
#[case(
    "[secret_storage.x]\ntype = \"db\"\nunmasked_prefixes = [\"\"]\n",
    "unmasked_prefixes: `` isn't a path prefix"
)]
#[case(
    "[secret_storage.a]\ntype = \"db\"\n[secret_storage.b]\ntype = \"db\"\n",
    "several storages (a, b) and no `default`"
)]
fn a_bad_secret_storage_is_refused(#[case] toml: &str, #[case] message: &str) {
    let error = load(Some(file(toml)), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains(message), "{error}");
    assert!(!error.contains("s3cr3t"), "{error}");
}

/// agy's second review of R1.5.2p: the environment's token hid one written in the file; a blank
/// one was taken for a token.
#[test]
fn a_vault_token_in_the_file_is_refused_beside_the_environments() {
    let toml = |token: &str| {
        format!(
            "[secret_storage.v]\ntype = \"vault\"\naddress = \"https://v\"\n{token}\
             auth = {{ method = \"token\" }}\n"
        )
    };
    for (written, given, message) in [
        (
            "token = \"hvs.s3cr3t\"\n",
            "hvs.env",
            "token: a token isn't written in the file",
        ),
        ("", " \t", "auth method `token` needs the token in"),
    ] {
        let vars = env(&[("SCHEDR_CONFIG__SECRET_STORAGE__V__TOKEN", given)]);
        let error = load(Some(file(&toml(written))), &vars, &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains(message), "{error}");
        assert!(!error.contains("s3cr3t"), "{error}");
    }
}

/// Decision 560: what keeps a Vault login going outside Kubernetes is a file, never a value.
#[test]
fn a_vault_storage_logs_in_outside_kubernetes_from_files() {
    let toml = r#"
[secret_storage.role]
type = "vault"
address = "https://vault.example.com:8200"
auth = { method = "app_role", role_id = "r-1", secret_id_file = "/run/schedr/secret-id" }

[secret_storage.agent]
type = "vault"
address = "https://vault.example.com:8200"
auth = { method = "token", token_file = "/run/vault/token" }

[secret_storage]
default = "role"
"#;
    let storages = load(Some(file(toml)), &env(&[]), &[])
        .unwrap()
        .secret_storage
        .storages;
    let role = storages["role"].auth.clone().unwrap();
    assert_eq!(role.method, crate::config::VaultAuthMethod::AppRole);
    assert_eq!(role.role_id.as_deref(), Some("r-1"));
    assert_eq!(role.secret_id_file, Some("/run/schedr/secret-id".into()));
    let agent = storages["agent"].auth.clone().unwrap();
    assert_eq!(agent.token_file, Some("/run/vault/token".into()));
    // A token from the environment beside a file, or for another method: refused, naming both.
    for (name, message) in [
        (
            "AGENT",
            "both `token_file` and SCHEDR_CONFIG__SECRET_STORAGE__AGENT__TOKEN are set",
        ),
        (
            "ROLE",
            "auth method `app_role` takes no token (SCHEDR_CONFIG__SECRET_STORAGE__ROLE__TOKEN)",
        ),
    ] {
        let variable = format!("SCHEDR_CONFIG__SECRET_STORAGE__{name}__TOKEN");
        let error = load(
            Some(file(toml)),
            &env(&[(variable.as_str(), "hvs.s3cr3t")]),
            &[],
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains(message), "{error}");
        assert!(!error.contains("s3cr3t"), "{error}");
    }
}

#[test]
fn a_hidden_variable_sets_its_timing_and_is_remembered() {
    let vars = env(&[
        ("SCHEDR_HIDDEN__MASTER__TICK_INTERVAL", "100ms"),
        ("SCHEDR_HIDDEN__DATABASE__QUERY_TIMEOUT", "2s"),
        ("SCHEDR_HIDDEN__TLS__HANDSHAKE_TIMEOUT", "1m"),
    ]);
    let timings = load(None, &vars, &[]).unwrap().timings;
    assert_eq!(timings.tick_interval, Duration::from_millis(100));
    assert_eq!(timings.query_timeout, Duration::from_secs(2));
    assert_eq!(timings.handshake_timeout, Duration::from_mins(1));
    assert_eq!(
        timings.overridden,
        [
            "SCHEDR_HIDDEN__DATABASE__QUERY_TIMEOUT",
            "SCHEDR_HIDDEN__MASTER__TICK_INTERVAL",
            "SCHEDR_HIDDEN__TLS__HANDSHAKE_TIMEOUT",
        ]
    );
}

#[rstest]
#[case(&[("SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT", "39s")])]
#[case(&[("SCHEDR_HIDDEN__MASTER__HEARTBEAT_INTERVAL", "16s")])]
fn a_lease_under_four_heartbeats_is_refused(#[case] vars: &[(&str, &str)]) {
    let error = load(None, &env(vars), &[]).unwrap_err().to_string();
    assert!(
        error.contains("SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT")
            && error.contains("at least four times `SCHEDR_HIDDEN__MASTER__HEARTBEAT_INTERVAL`"),
        "{error}"
    );
    let at_four = env(&[
        ("SCHEDR_HIDDEN__MASTER__HEARTBEAT_INTERVAL", "10s"),
        ("SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT", "40s"),
    ]);
    assert!(load(None, &at_four, &[]).is_ok());
}

#[test]
fn a_master_lead_not_shorter_than_the_worker_lease_is_refused() {
    // Decision 444 (Grok's review): a deposed master answers its workers for its lease period
    // less a query limit; a worker's epoch fence lasts a worker lease, so that lead must end
    // first. 90 s less 10 s is 80 s, over the 60 s lease.
    let long = env(&[("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "90s")]);
    let error = load(None, &long, &[]).unwrap_err().to_string();
    assert!(
        error.contains("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD")
            && error.contains("shorter than `SCHEDR_HIDDEN__MASTER__LEASE_TIMEOUT`"),
        "{error}"
    );
    let within = env(&[("SCHEDR_HIDDEN__MASTER__LEASE_PERIOD", "69s")]);
    assert!(load(None, &within, &[]).is_ok());
}

#[test]
fn without_a_hidden_variable_the_timings_are_the_fixed_ones() {
    assert_eq!(
        load(None, &env(&[]), &[]).unwrap().timings,
        Timings::default()
    );
}

#[rstest]
#[case("SCHEDR_HIDDEN__MASTER__TICK", "1s", "no such timing")]
#[case("SCHEDR_HIDDEN__MASTER__CANCEL_GRACE", "1s", "no such timing")]
#[case(
    "SCHEDR_HIDDEN__MASTER__TICK_INTERVAL",
    "0s",
    "must be longer than zero"
)]
#[case(
    "SCHEDR_HIDDEN__WORKER__MEMORY_CHECK_INTERVAL",
    "0ms",
    "must be longer than zero"
)]
fn a_hidden_variable_that_cant_be_used_is_refused(
    #[case] name: &str,
    #[case] value: &str,
    #[case] reason: &str,
) {
    assert_eq!(
        load(None, &env(&[(name, value)]), &[]).unwrap_err(),
        ConfigError::BadHiddenTiming {
            name: name.to_owned(),
            reason: reason.to_owned(),
        }
    );
}

#[test]
fn a_hidden_variable_that_isnt_a_duration_is_refused() {
    let name = "SCHEDR_HIDDEN__MASTER__TICK_INTERVAL";
    let error = load(None, &env(&[(name, "soon")]), &[]).unwrap_err();
    assert!(
        matches!(&error, ConfigError::BadHiddenTiming { name: said, .. } if said == name),
        "{error:?}"
    );
}

#[rstest]
#[case("[master]\ntick_interval = \"100ms\"\n", "tick_interval")]
#[case("[master]\nread_back_window = \"1s\"\n", "read_back_window")]
#[case("[database]\nquery_timeout = \"1s\"\n", "query_timeout")]
#[case("[ops]\nloop_stall_timeout = \"1m\"\n", "loop_stall_timeout")]
#[case("[tls]\nhandshake_timeout = \"1s\"\n", "handshake_timeout")]
fn a_file_cant_set_a_fixed_timing(#[case] contents: &str, #[case] key: &str) {
    let error = load(Some(file(contents)), &env(&[]), &[]).unwrap_err();
    assert!(error.to_string().contains(key), "{error}");
}

#[test]
fn the_normal_variables_cant_set_a_fixed_timing() {
    let vars = env(&[("SCHEDR_CONFIG__MASTER__TICK_INTERVAL", "100ms")]);
    let error = load(None, &vars, &[]).unwrap_err();
    assert!(error.to_string().contains("tick_interval"), "{error}");
}

#[test]
fn the_new_timeouts_are_read_from_a_file() {
    let config = load(
        Some(file(
            "[master]\nparse_job_timeout = \"1m\"\n\
             [webserver]\nworker_request_timeout = \"2m\"\nconnection_test_timeout = \"3m\"\n\
             [worker]\nrunner_start_timeout = \"4m\"\nfork_server_preload_timeout = \"5m\"\n\
             cleanup_timeout = \"6m\"\nresource_cleanup_timeout = \"7m\"\n",
        )),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(config.master.parse_job_timeout, Duration::from_mins(1));
    assert_eq!(
        config.webserver.worker_request_timeout,
        Duration::from_mins(2)
    );
    assert_eq!(
        config.webserver.connection_test_timeout,
        Duration::from_mins(3)
    );
    assert_eq!(config.worker.runner_start_timeout, Duration::from_mins(4));
    assert_eq!(
        config.worker.fork_server_preload_timeout,
        Duration::from_mins(5)
    );
    assert_eq!(config.worker.cleanup_timeout, Some(Duration::from_mins(6)));
    assert_eq!(
        config.worker.resource_cleanup_timeout,
        Duration::from_mins(7)
    );
}

#[test]
fn no_files_parsed_at_once_is_refused() {
    assert_eq!(
        load(
            Some(file("[dags]\nparse_concurrency = 0\n")),
            &env(&[]),
            &[]
        )
        .unwrap_err(),
        ConfigError::NoParseConcurrency
    );
}

#[rstest]
#[case("[dags]\npoll_interval = \"0s\"\n", "[dags] poll_interval")]
#[case("[dags]\nparse_file_timeout = \"0s\"\n", "[dags] parse_file_timeout")]
#[case("[master]\nparse_job_timeout = \"0s\"\n", "[master] parse_job_timeout")]
#[case(
    "[webserver]\nworker_request_timeout = \"0s\"\n",
    "[webserver] worker_request_timeout"
)]
#[case("[worker]\nlog_retention = \"0s\"\n", "[worker] log_retention")]
#[case(
    "[worker]\nrunner_start_timeout = \"0s\"\n",
    "[worker] runner_start_timeout"
)]
#[case(
    "[worker]\nfork_server_preload_timeout = \"0s\"\n",
    "[worker] fork_server_preload_timeout"
)]
#[case("[worker]\ncleanup_timeout = \"0s\"\n", "[worker] cleanup_timeout")]
#[case(
    "[worker]\nresource_cleanup_timeout = \"0s\"\n",
    "[worker] resource_cleanup_timeout"
)]
fn a_timing_that_cant_work_at_zero_is_refused(#[case] contents: &str, #[case] key: &str) {
    assert_eq!(
        load(Some(file(contents)), &env(&[]), &[]).unwrap_err(),
        ConfigError::ZeroTiming {
            key: key.to_owned()
        }
    );
}

#[test]
fn a_zero_stays_allowed_where_it_means_something() {
    let config = load(
        Some(file(
            "[dags]\nsettle_time = \"0s\"\n[master]\ncancel_grace = \"0s\"\ncode_wait = \"0s\"\n\
             [worker]\ndrain_terminate_period = \"0s\"\nfork_server_import_retry = \"0s\"\n",
        )),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(config.master.cancel_grace, Duration::ZERO);
}

#[test]
fn the_guide_names_every_fixed_timing_as_the_loader_knows_it() {
    let page = include_str!("../../../../docs/03-guide/14-timings.md");
    let names: Vec<&str> = page
        .split('`')
        .filter(|part| part.starts_with(HIDDEN_PREFIX) && !part.ends_with('*'))
        .collect();
    // 119 since the docs review of 1.1.0 named `MASTER__EVENT_LOOKBACK` there too; 121 with
    // the Runs page's `UI__SLOW_READ` and `UI__SLOW_READ_WAIT` (decision 500); 122 with
    // `MASTER__TASK_ROUND_GAP` (M5.2cB4); 124 with the waiting queue's
    // `WORKER__QUEUE_CHECK_INTERVAL` and `WORKER__QUEUE_FACTOR`, 126 with the master's
    // `MASTER__SLOW_EQUALS_FLOOR` and `MASTER__SLOW_EQUALS_FACTOR` (decision 509); 127 with
    // `WORKER__EXTENSION_FIGURES_INTERVAL` (decision 513); 131 with the extension reports'
    // rate and burst and the events held and kept (D493, M5.2i5); 132 with the trigger runs
    // kept (B272); 133 with `WORKER__MASTER_CONNECT_TIMEOUT` (B296); 135
    // with `WORKER__REGISTER_TIMEOUT` (B297) and `CLIENT__STREAM_IDLE` (B298); 136 with
    // `WORKER__UNANSWERED_TIMEOUT` (decision 526); 137 with `MASTER__UNOFFERED_WAIT` (decision 529);
    // 138 with `MASTER__SLOW_TICK_LOG` (M5.3e); 142 with the mailbox's retry first and most,
    // its batch and its body (decision notes 58 and 67); 148 with the postman's lease, round,
    // seen IDs and their time, and its backoff's first and most (decision note 80); 151 with
    // its buses' timeout, messages waiting and read per round (M5.4e); 153 with its report's
    // period and the UI's age of a stale one (decision notes 94 and 95); 154 with the names
    // it counts apart (agy's review of M5.4f); 155 with the postman's peek at its buses (M5.4m);
    // 158 with a Parcel's repeats, first and most, and the skew it is remembered for (decision
    // 549, decision note 101); 159 with a Kafka bus's stall before it makes its clients anew
    // (B337).
    assert_eq!(names.len(), 159, "{names:?}");
    for name in names {
        // The lease at least four heartbeats (B226).
        // The lease at least four heartbeats (B226); the Metrics buckets final and the minute
        // samples kept past the rollup's grace (decision 492, Codex's review of M5.1p).
        let value = if name.ends_with("LEASE_TIMEOUT") {
            "1m"
        } else if name.ends_with("METRICS_FINAL_AFTER") || name.ends_with("SAMPLES_KEPT") {
            "1h"
        } else {
            "1s"
        };
        let loaded = load(None, &env(&[(name, value)]), &[]);
        if HIDDEN_LIMITS.iter().any(|limit| name.ends_with(limit)) || name.ends_with(QUEUE_FACTOR) {
            let limits = load(None, &env(&[(name, "1")]), &[]).unwrap().limits;
            assert_eq!(limits.overridden, [name]);
            assert!(loaded.is_err(), "a limit is a number, not a duration");
        } else {
            assert_eq!(loaded.unwrap().timings.overridden, [name]);
        }
    }
}

#[rstest]
#[case("0.5", Some(50))]
#[case("0", Some(0))]
#[case("4", Some(400))]
#[case("1.25", Some(125))]
#[case(" 2.1 ", Some(210))]
#[case("4.01", None)]
#[case("0.125", None)]
#[case("-1", None)]
#[case(".5", None)]
#[case("half", None)]
fn the_queue_factor_is_a_fraction_from_0_to_4(#[case] text: &str, #[case] hundredths: Option<u32>) {
    let name = format!("{HIDDEN_PREFIX}{QUEUE_FACTOR}");
    let loaded = load(None, &env(&[(&name, text)]), &[]);
    match hundredths {
        Some(h) => {
            let limits = loaded.unwrap().limits;
            assert_eq!(limits.queue_factor_hundredths, h);
            assert_eq!(limits.overridden, [name]);
        }
        None => assert!(
            matches!(loaded, Err(ConfigError::BadHiddenTiming { .. })),
            "{text}: {loaded:?}"
        ),
    }
}

#[test]
fn a_retired_timing_is_accepted_and_ignored() {
    // Decision 485: the quiet DAGs' timings no longer exist; a deployment still setting one
    // starts, and nothing is overridden, even by a value that wouldn't read.
    for key in RETIRED_TIMINGS {
        let name = format!("{HIDDEN_PREFIX}{key}");
        let loaded = load(None, &env(&[(&name, "not a duration")]), &[]).unwrap();
        assert_eq!(loaded.timings.overridden, Vec::<String>::new(), "{name}");
    }
}

#[rstest]
#[case("0600", Some(0o600))]
#[case("0640", Some(0o640))]
#[case("644", Some(0o644))]
#[case("0o640", Some(0o640))]
#[case("0400", None)]
#[case("0660", None)]
#[case("0700", None)]
#[case("0606", None)]
#[case("rw", None)]
#[case("", None)]
#[case("00600", None)]
fn a_log_mode_lets_the_owner_read_and_write_and_others_at_most_read(
    #[case] text: &str,
    #[case] mode: Option<u32>,
) {
    assert_eq!(crate::config::log_mode(text), mode);
}

#[test]
fn a_log_mode_logs_cant_have_is_refused() {
    assert_eq!(
        load(
            Some(file("[worker]\nlog_mode = \"0666\"\n")),
            &env(&[]),
            &[]
        )
        .unwrap_err(),
        ConfigError::LogMode {
            mode: "0666".to_owned()
        }
    );
    let config = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(config.worker.log_mode, "0600");
}

#[test]
fn hidden_limits_are_whole_numbers_above_zero() {
    let loaded = load(
        None,
        &env(&[
            ("SCHEDR_HIDDEN__MASTER__WORKER_REPORT_RECORDS", "8"),
            ("SCHEDR_HIDDEN__MASTER__WORKER_REPORT_TEXT", "64"),
        ]),
        &[],
    )
    .unwrap();
    assert_eq!(
        (
            loaded.limits.worker_report_records,
            loaded.limits.worker_report_text
        ),
        (8, 64)
    );
    assert_eq!(loaded.limits.overridden.len(), 2);
    assert_eq!(loaded.timings.overridden, Vec::<String>::new());
    let name = "SCHEDR_HIDDEN__MASTER__WORKER_REPORT_TEXT";
    for bad in ["0", "-1", "many"] {
        assert_eq!(
            load(None, &env(&[(name, bad)]), &[]).unwrap_err(),
            ConfigError::BadHiddenTiming {
                name: name.to_owned(),
                reason: format!("must be a whole number from 1 to 16777216, got `{bad}`"),
            }
        );
    }
    let defaults = load(None, &env(&[]), &[]).unwrap().limits;
    assert_eq!(
        (defaults.worker_report_records, defaults.worker_report_text),
        (256, 4096)
    );
}

#[rstest]
#[case("0600", "0600")]
#[case("0640", "0640")]
#[case("644", "0644")]
#[case("0o640", "0o640")]
fn a_log_mode_from_the_environment_is_read_as_octal_whatever_it_looks_like(
    #[case] given: &str,
    #[case] kept: &str,
) {
    // The environment gives `0640` as the number 640: its digits are the mode's.
    let loaded = load(
        None,
        &env(&[("SCHEDR_CONFIG__WORKER__LOG_MODE", given)]),
        &[],
    )
    .unwrap();
    assert_eq!(loaded.worker.log_mode, kept);
    assert!(crate::config::log_mode(&loaded.worker.log_mode).is_some());
}

#[test]
fn a_log_mode_number_that_isnt_a_mode_is_refused() {
    let error = load(
        None,
        &env(&[("SCHEDR_CONFIG__WORKER__LOG_MODE", "666")]),
        &[],
    )
    .unwrap_err();
    assert_eq!(
        error,
        ConfigError::LogMode {
            mode: "0666".to_owned()
        }
    );
}

#[test]
fn notifications_have_defaults_and_read_server_channels_by_type() {
    let default = load(None, &env(&[]), &[]).unwrap().notifications;
    assert_eq!(default.default_events, vec!["RUN_FAILED".to_owned()]);
    assert_eq!(default.give_up_after, Duration::from_hours(24));
    assert_eq!(default.timeout, Duration::from_secs(10));
    assert_eq!(default.max_per_attempt, 100);
    assert!(default.dag_urls.is_empty() && default.channels.is_empty());
    assert_eq!(default.ca_file, None);

    let toml = r#"
[notifications]
ui_url = "https://schedr.example.com"
default_events = ["RUN_FAILED", "RUN_RECOVERED"]
give_up_after = "2h"
dag_urls = ["https://relay.example.com/"]
ca_file = "/etc/ssl/service-ca.crt"

[notifications.channels.ops-slack]
type = "webhook"
url = "https://hooks.example.com/x"
headers_env = { Authorization = "OPS_TOKEN" }

[notifications.channels.ops-slack.body]
text = "[ops] {dag} {event}"
tasks = "{failed_tasks}"
"#;
    let set = load(Some(file(toml)), &env(&[]), &[])
        .unwrap()
        .notifications;
    assert_eq!(set.ui_url.as_deref(), Some("https://schedr.example.com"));
    assert_eq!(set.give_up_after, Duration::from_secs(7200));
    assert_eq!(set.dag_urls, vec!["https://relay.example.com/".to_owned()]);
    assert_eq!(set.ca_file, Some(PathBuf::from("/etc/ssl/service-ca.crt")));
    let hook = &set.channels["ops-slack"];
    assert_eq!(hook.kind, ChannelKind::Webhook);
    assert_eq!(hook.url.as_deref(), Some("https://hooks.example.com/x"));
    assert_eq!(hook.headers_env["Authorization"], "OPS_TOKEN");
    assert_eq!(
        hook.body,
        Some(serde_json::json!({"text": "[ops] {dag} {event}", "tasks": "{failed_tasks}"}))
    );
}

#[test]
fn a_channel_needs_a_known_type_and_known_keys() {
    for (toml, says) in [
        (
            "[notifications.channels.x]\nurl = \"https://h/\"\n",
            "missing field `type`",
        ),
        (
            "[notifications.channels.x]\ntype = \"pager\"\n",
            "unknown variant: found `pager`",
        ),
        (
            "[notifications.channels.x]\ntype = \"webhook\"\nurl = \"https://h/\"\nuri = \"x\"\n",
            "unknown field: found `uri`",
        ),
    ] {
        let error = load(Some(file(toml)), &env(&[]), &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains(says), "{toml}: {error}");
    }
}

#[test]
fn notifications_max_per_attempt_must_be_positive() {
    let zero = load(
        None,
        &env(&[("SCHEDR_CONFIG__NOTIFICATIONS__MAX_PER_ATTEMPT", "0")]),
        &[],
    )
    .unwrap_err();
    assert_eq!(zero, ConfigError::NoNotificationsPerAttempt);
}

#[test]
fn the_smtp_server_has_defaults_and_its_password_comes_from_the_environment_only() {
    let default = load(None, &env(&[]), &[]).unwrap().notifications.smtp;
    assert_eq!(
        (default.host, default.port, default.tls),
        (None, 587, SmtpTls::Starttls)
    );
    let toml = "[notifications.smtp]\nhost = \"smtp.example.com\"\nport = 465\ntls = \"tls\"\n\
                username = \"schedr\"\nfrom = \"schedr <schedr@example.com>\"\n";
    let set = load(
        Some(file(toml)),
        &env(&[("SCHEDR_CONFIG__NOTIFICATIONS__SMTP__PASSWORD", "pw")]),
        &[],
    )
    .unwrap()
    .notifications
    .smtp;
    assert_eq!(set.host.as_deref(), Some("smtp.example.com"));
    assert_eq!((set.port, set.tls), (465, SmtpTls::Tls));
    assert_eq!(set.password.as_deref(), Some("pw"));
    assert!(
        !format!("{set:?}").contains("pw\""),
        "Debug hides the password"
    );
    let in_file = format!("{toml}password = \"pw\"\n");
    assert!(matches!(
        load(Some(file(&in_file)), &env(&[]), &[]).unwrap_err(),
        ConfigError::SecretInFile {
            key: "notifications.smtp.password",
            ..
        }
    ));
}

#[test]
fn every_fixed_limit_can_be_set() {
    // `MASTER__NOTIFICATION_BODY` was read as a timing: setting it stopped the start.
    for name in HIDDEN_LIMITS {
        let name = format!("{HIDDEN_PREFIX}{name}");
        let limits = load(None, &env(&[(&name, "7")]), &[]).unwrap().limits;
        assert_eq!(limits.overridden, [name]);
    }
    let limits = load(
        None,
        &env(&[("SCHEDR_HIDDEN__MASTER__RETENTION_BATCH", "5")]),
        &[],
    )
    .unwrap()
    .limits;
    assert_eq!(limits.retention_batch, 5);
}

#[test]
fn retention_keeps_ages_or_forever_its_outputs_and_events_as_its_runs() {
    use crate::config::Age;
    let day = Duration::from_hours(24);
    let defaults = load(None, &env(&[]), &[]).unwrap().retention;
    assert_eq!(defaults.runs, Age::For(90 * day));
    assert_eq!(
        (defaults.outputs(), defaults.events()),
        (Age::For(90 * day), Age::For(90 * day))
    );
    assert_eq!(defaults.commands, Age::For(365 * day));
    let set = load(
        Some(file(
            "[retention]\nruns = \"30d\"\noutputs = \"7d\"\ncommands = \"forever\"\n",
        )),
        &env(&[]),
        &[],
    )
    .unwrap()
    .retention;
    assert_eq!(set.outputs(), Age::For(7 * day));
    assert_eq!(set.events(), Age::For(30 * day), "as its runs");
    assert_eq!(set.commands, Age::Forever);
    let zero = load(Some(file("[retention]\nruns = \"0s\"\n")), &env(&[]), &[]).unwrap_err();
    assert!(zero.to_string().contains("\"forever\" keeps it"), "{zero}");
}

/// B201: a numeric secret given in the environment is taken as its text, and a value that
/// fails to load is never quoted in the error.
#[test]
fn a_numeric_secret_loads_and_no_error_quotes_a_value() {
    let config = load(
        None,
        &env(&[("SCHEDR_CONFIG__NOTIFICATIONS__SMTP__PASSWORD", "731946285")]),
        &[],
    )
    .unwrap();
    assert_eq!(
        config.notifications.smtp.password.as_deref(),
        Some("731946285")
    );
    let error = load(
        None,
        &env(&[("SCHEDR_CONFIG__NOTIFICATIONS__SMTP__USERNAME", "531946285")]),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("found an unsigned int, expected a string"),
        "{error}"
    );
    assert!(!error.contains("531946285"), "{error}");
}

/// B201's review: a file that doesn't parse is reported by line and column, without the
/// line itself, which may hold a secret.
#[test]
fn a_file_that_doesnt_parse_isnt_quoted_in_its_error() {
    let error = load(
        Some(file("[notifications.smtp]\npassword = \"TOML_s3cret\n")),
        &env(&[]),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(!error.contains("TOML_s3cret"), "{error}");
    assert!(error.contains("line 2"), "{error}");
}

fn paths(key: &str, flag: &str, items: &[&str]) -> Override {
    Override {
        key: key.into(),
        value: OverrideValue::List(items.iter().map(|&item| item.to_owned()).collect()),
        flag: flag.into(),
    }
}

#[test]
fn a_path_list_flag_replaces_the_environments_and_the_files() {
    let config = load(
        Some(file("[dags]\npath = [\"/from/file\"]\n")),
        &env(&[("SCHEDR_DAG_PATH", "/from/env")]),
        &[paths("dags.path", "--dag-path", &["/work/etl", "/srv/a:b"])],
    )
    .unwrap();
    let roots: Vec<(&str, &Path)> = config
        .dag_roots
        .iter()
        .map(|root| (root.name.as_str(), root.path.as_path()))
        .collect();
    assert_eq!(
        roots,
        [
            ("etl", Path::new("/work/etl")),
            ("a:b", Path::new("/srv/a:b"))
        ],
        "a `:` stays in its path"
    );
}

#[test]
fn a_path_list_flags_mistakes_name_the_flag() {
    let err = load(None, &env(&[]), &[paths("dags.path", "--dag-path", &["/"])]).unwrap_err();
    assert!(
        err.to_string().starts_with("--dag-path: `/` has no name"),
        "{err}"
    );
    let err = load(
        None,
        &env(&[]),
        &[
            paths("dags.path", "--dag-path", &["/work"]),
            paths("scripts.path", "--script-path", &["/work"]),
        ],
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .starts_with("--script-path: `/work` is named `work`, as the DAG root"),
        "{err}"
    );
    let err = load(None, &env(&[("SCHEDR_DAG_PATH", "/")]), &[]).unwrap_err();
    assert!(err.to_string().starts_with("SCHEDR_DAG_PATH: "), "{err}");
}

#[test]
fn a_rename_names_a_flags_relative_path_as_it_names_the_variables() {
    let renamed = "[dags]\npath = [\"code/etl\"]\n\n[dags.roots]\nrenamed = \"code/etl\"\n";
    let config = load(
        Some(file(renamed)),
        &env(&[]),
        &[paths("dags.path", "--dag-path", &["code/etl"])],
    )
    .unwrap();
    assert_eq!(config.dag_roots[0].name, "renamed");
}

/// Decision 493's timings, each set by its variable (each a different value, so a variable
/// setting another's field would fail; falling, so the rollup grace stays below the final time).
#[test]
fn decision_493s_hidden_timings_each_set_their_own() {
    let given = [
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "50000s"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "49999s"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_WINDOW", "49998s"),
        ("SCHEDR_HIDDEN__EVENTS__FUTURE_TOLERANCE", "49997s"),
        ("SCHEDR_HIDDEN__MASTER__FOR_FUTURE_TOLERANCE", "49996s"),
        ("SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY", "49995s"),
        ("SCHEDR_HIDDEN__MASTER__NODE_ROW_KEPT", "49994s"),
        ("SCHEDR_HIDDEN__WORKER__REGISTER_TIMEOUT", "49988s"),
        ("SCHEDR_HIDDEN__WORKER__UNANSWERED_TIMEOUT", "49986s"),
        ("SCHEDR_HIDDEN__MASTER__UNOFFERED_WAIT", "49985s"),
        ("SCHEDR_HIDDEN__CLIENT__STREAM_IDLE", "49987s"),
        ("SCHEDR_HIDDEN__WORKER__MASTER_CONNECT_TIMEOUT", "49989s"),
        ("SCHEDR_HIDDEN__CLIENT__CONNECT_TIMEOUT", "49993s"),
        ("SCHEDR_HIDDEN__CLIENT__REQUEST_TIMEOUT", "49992s"),
        ("SCHEDR_HIDDEN__CLIENT__COMMAND_WAIT", "49991s"),
        ("SCHEDR_HIDDEN__DAGS__TEST_RUN_TIMEOUT", "49990s"),
    ];
    let config = load(None, &env(&given), &[]).unwrap();
    let set = [
        (
            "SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER",
            config.timings.metrics_final_after,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE",
            config.timings.sample_rollup_grace,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_WINDOW",
            config.timings.memory_peaks_window,
        ),
        (
            "SCHEDR_HIDDEN__EVENTS__FUTURE_TOLERANCE",
            config.timings.event_future_tolerance,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__FOR_FUTURE_TOLERANCE",
            config.timings.for_future_tolerance,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY",
            config.timings.code_retry_delay,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__NODE_ROW_KEPT",
            config.timings.node_row_kept,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__REGISTER_TIMEOUT",
            config.timings.register_timeout,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__UNANSWERED_TIMEOUT",
            config.timings.unanswered_timeout,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__UNOFFERED_WAIT",
            config.timings.unoffered_wait,
        ),
        (
            "SCHEDR_HIDDEN__CLIENT__STREAM_IDLE",
            config.timings.client_stream_idle,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__MASTER_CONNECT_TIMEOUT",
            config.timings.master_connect_timeout,
        ),
        (
            "SCHEDR_HIDDEN__CLIENT__CONNECT_TIMEOUT",
            config.timings.client_connect_timeout,
        ),
        (
            "SCHEDR_HIDDEN__CLIENT__REQUEST_TIMEOUT",
            config.timings.client_request_timeout,
        ),
        (
            "SCHEDR_HIDDEN__CLIENT__COMMAND_WAIT",
            config.timings.client_command_wait,
        ),
        (
            "SCHEDR_HIDDEN__DAGS__TEST_RUN_TIMEOUT",
            config.timings.dags_test_run_timeout,
        ),
    ];
    for ((name, text), (named, value)) in given.iter().zip(set) {
        assert_eq!(*name, named);
        assert_eq!(Ok(value), parse_duration(text), "{name}");
    }
    assert_eq!(config.timings.overridden.len(), given.len());
}

/// Decision 493's limits, each set by its variable.
#[test]
#[expect(clippy::too_many_lines, reason = "a row for each of the 43 limits")]
fn decision_493s_hidden_limits_each_set_their_own() {
    let given = [
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_KEYS", "7"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_BUCKETS", "8"),
        ("SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_RUNS", "9"),
        ("SCHEDR_HIDDEN__MASTER__ASSIGNMENTS_PER_ROUND", "10"),
        ("SCHEDR_HIDDEN__MASTER__EXPIRIES_PER_ROUND", "11"),
        ("SCHEDR_HIDDEN__MASTER__WAITING_REASONS_PER_ROUND", "12"),
        ("SCHEDR_HIDDEN__MASTER__PENDING_REASONS_PER_ROUND", "13"),
        ("SCHEDR_HIDDEN__MASTER__COMMANDS_PER_ROUND", "14"),
        ("SCHEDR_HIDDEN__MASTER__SCHEDULED_RUNS_PER_ROUND", "15"),
        ("SCHEDR_HIDDEN__MASTER__STARTED_INSTANCES_PER_ROUND", "16"),
        ("SCHEDR_HIDDEN__MASTER__RETRIES_PER_ROUND", "17"),
        ("SCHEDR_HIDDEN__MASTER__RUNS_PER_PLANNING_PASS", "18"),
        ("SCHEDR_HIDDEN__MASTER__RUN_OF_RUNS_PER_PASS", "19"),
        (
            "SCHEDR_HIDDEN__MASTER__FAILED_GROUP_MESSAGES_PER_TURN",
            "20",
        ),
        ("SCHEDR_HIDDEN__MASTER__WORKER_STREAM_BUFFER", "21"),
        ("SCHEDR_HIDDEN__MASTER__NOTIFICATIONS_PER_PASS", "22"),
        ("SCHEDR_HIDDEN__WORKER__RESULTS_PER_JOURNAL_GROUP", "23"),
        ("SCHEDR_HIDDEN__WORKER__STARTS_PER_JOURNAL_GROUP", "24"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESENDS", "25"),
        ("SCHEDR_HIDDEN__WORKER__RESULT_RESEND_GAP_MAX", "26"),
        ("SCHEDR_HIDDEN__WORKER__UNACKED_MESSAGES_KEPT", "27"),
        ("SCHEDR_HIDDEN__WORKER__UNSENT_CONNECTION_ANSWERS", "28"),
        ("SCHEDR_HIDDEN__WORKER__TASK_CONNECTIONS_OPEN", "29"),
        ("SCHEDR_HIDDEN__WORKER__WATCHER_LOG_BACKLOG", "30"),
        ("SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG", "31"),
        ("SCHEDR_HIDDEN__UI__EVENTS_BACKLOG", "32"),
        ("SCHEDR_HIDDEN__WEBSERVER__AUTH_REMEMBERED_MAX", "33"),
        ("SCHEDR_HIDDEN__DATABASE__CHANGES_POLL_ROWS", "34"),
        ("SCHEDR_HIDDEN__DATABASE__DAG_VERSIONS_CACHED", "35"),
        ("SCHEDR_HIDDEN__TLS__HANDSHAKES_AT_ONCE", "36"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_PER_SECOND", "37"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_AT_ONCE", "38"),
        ("SCHEDR_HIDDEN__WORKER__EXTENSION_EVENTS_PENDING", "39"),
        ("SCHEDR_HIDDEN__MASTER__EXTENSION_EVENTS_KEPT", "40"),
        ("SCHEDR_HIDDEN__MASTER__TRIGGER_RUNS_KEPT", "41"),
        ("SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BATCH", "42"),
        ("SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BODY", "43"),
    ];
    let config = load(None, &env(&given), &[]).unwrap();
    let set = [
        (
            "SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_KEYS",
            config.limits.metrics_cache_keys,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__METRICS_CACHE_BUCKETS",
            config.limits.metrics_cache_buckets,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__MEMORY_PEAKS_RUNS",
            config.limits.memory_peaks_runs,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__ASSIGNMENTS_PER_ROUND",
            config.limits.assignments_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__EXPIRIES_PER_ROUND",
            config.limits.expiries_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__WAITING_REASONS_PER_ROUND",
            config.limits.waiting_reasons_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__PENDING_REASONS_PER_ROUND",
            config.limits.pending_reasons_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__COMMANDS_PER_ROUND",
            config.limits.commands_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__SCHEDULED_RUNS_PER_ROUND",
            config.limits.scheduled_runs_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__STARTED_INSTANCES_PER_ROUND",
            config.limits.started_instances_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__RETRIES_PER_ROUND",
            config.limits.retries_per_round,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__RUNS_PER_PLANNING_PASS",
            config.limits.runs_per_planning_pass,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__RUN_OF_RUNS_PER_PASS",
            config.limits.run_of_runs_per_pass,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__FAILED_GROUP_MESSAGES_PER_TURN",
            config.limits.failed_group_messages_per_turn,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__WORKER_STREAM_BUFFER",
            config.limits.worker_stream_buffer,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__NOTIFICATIONS_PER_PASS",
            config.limits.notifications_per_pass,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__RESULTS_PER_JOURNAL_GROUP",
            config.limits.results_per_journal_group,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__STARTS_PER_JOURNAL_GROUP",
            config.limits.starts_per_journal_group,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__RESULT_RESENDS",
            config.limits.result_resends,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__RESULT_RESEND_GAP_MAX",
            config.limits.result_resend_gap_max,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__UNACKED_MESSAGES_KEPT",
            config.limits.unacked_messages_kept,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__UNSENT_CONNECTION_ANSWERS",
            config.limits.unsent_connection_answers,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__TASK_CONNECTIONS_OPEN",
            config.limits.task_connections_open,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__WATCHER_LOG_BACKLOG",
            config.limits.watcher_log_backlog,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG",
            config.limits.webserver_events_backlog,
        ),
        (
            "SCHEDR_HIDDEN__UI__EVENTS_BACKLOG",
            config.limits.ui_events_backlog,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__AUTH_REMEMBERED_MAX",
            config.limits.auth_remembered_max,
        ),
        (
            "SCHEDR_HIDDEN__DATABASE__CHANGES_POLL_ROWS",
            config.limits.changes_poll_rows,
        ),
        (
            "SCHEDR_HIDDEN__DATABASE__DAG_VERSIONS_CACHED",
            config.limits.dag_versions_cached,
        ),
        (
            "SCHEDR_HIDDEN__TLS__HANDSHAKES_AT_ONCE",
            config.limits.tls_handshakes_at_once,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_PER_SECOND",
            config.limits.extension_reports_per_second,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__EXTENSION_REPORTS_AT_ONCE",
            config.limits.extension_reports_at_once,
        ),
        (
            "SCHEDR_HIDDEN__WORKER__EXTENSION_EVENTS_PENDING",
            config.limits.extension_events_pending,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__EXTENSION_EVENTS_KEPT",
            config.limits.extension_events_kept,
        ),
        (
            "SCHEDR_HIDDEN__MASTER__TRIGGER_RUNS_KEPT",
            config.limits.trigger_runs_kept,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BATCH",
            config.limits.mailbox_batch,
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BODY",
            config.limits.mailbox_body,
        ),
    ];
    for ((name, text), (named, value)) in given.iter().zip(set) {
        assert_eq!(*name, named);
        assert_eq!(text.parse::<usize>().unwrap(), value, "{name}");
    }
    assert_eq!(config.limits.overridden.len(), given.len());
    let error = load(
        None,
        &env(&[("SCHEDR_HIDDEN__MASTER__ASSIGNMENTS_PER_ROUND", "0")]),
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("must be a whole number from 1 to 16777216"),
        "{error}"
    );
}

#[rstest]
#[case(&[("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "15m")])]
#[case(&[("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "2m")])]
fn a_rollup_grace_not_shorter_than_the_metrics_final_time_is_refused(
    #[case] vars: &[(&str, &str)],
) {
    let error = load(None, &env(vars), &[]).unwrap_err().to_string();
    assert!(
        error.contains("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE")
            && error
                .contains("must be shorter than `SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER`"),
        "{error}"
    );
    let shorter = [
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "5m"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "6m"),
    ];
    assert!(load(None, &env(&shorter), &[]).is_ok());
}

#[test]
fn a_rollup_grace_reaching_the_minute_samples_retention_is_refused() {
    // Codex's review of M5.1p: a window's minutes were deleted before its rollup.
    let vars = [
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "25h"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "26h"),
    ];
    let error = load(None, &env(&vars), &[]).unwrap_err().to_string();
    assert!(
        error.contains("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE")
            && error.contains("must be shorter than `SCHEDR_HIDDEN__MASTER__SAMPLES_KEPT`"),
        "{error}"
    );
    let kept = [
        ("SCHEDR_HIDDEN__MASTER__SAMPLE_ROLLUP_GRACE", "25h"),
        ("SCHEDR_HIDDEN__WEBSERVER__METRICS_FINAL_AFTER", "26h"),
        ("SCHEDR_HIDDEN__MASTER__SAMPLES_KEPT", "26h"),
    ];
    assert!(load(None, &env(&kept), &[]).is_ok());
}

#[rstest]
#[case(
    "SCHEDR_HIDDEN__TLS__HANDSHAKES_AT_ONCE",
    "2305843009213693952",
    "from 1 to 16777216"
)]
#[case(
    "SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG",
    "16777217",
    "from 1 to 16777216"
)]
#[case(
    "SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY",
    "3651d",
    "at most 3650 days"
)]
fn hidden_values_past_their_ceiling_are_refused(
    #[case] name: &str,
    #[case] value: &str,
    #[case] reason: &str,
) {
    // Codex's review of M5.1p: tokio panicked on such limits; a deadline overflowed.
    let error = load(None, &env(&[(name, value)]), &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains(name) && error.contains(reason), "{error}");
}

#[test]
fn hidden_values_at_their_ceiling_load() {
    let vars = [
        ("SCHEDR_HIDDEN__WEBSERVER__EVENTS_BACKLOG", "16777216"),
        ("SCHEDR_HIDDEN__MASTER__CODE_RETRY_DELAY", "3650d"),
    ];
    assert!(load(None, &env(&vars), &[]).is_ok());
}

#[test]
fn extensions_are_tables_by_name_beside_discover() {
    let toml = r#"
[extensions]
discover = true

[extensions.spark]
command = ["/opt/acme/schedr-ext-spark", "--quiet"]
versions = ["1.0", "1.1"]
"#;
    let config = load(
        Some(file(toml)),
        &env(&[
            ("SCHEDR_CONFIG__EXTENSIONS__K8S__COMMAND", "[\"/opt/k8s\"]"),
            ("SCHEDR_CONFIG__EXTENSIONS__K8S__VERSIONS", "[\"2\"]"),
            // A shell plugin declares in config (decision 519): tables inline, as TOML writes them.
            (
                "SCHEDR_CONFIG__EXTENSIONS__K8S__METRICS",
                r#"[{name = "files", kind = "counter", help = "Files"}]"#,
            ),
            (
                "SCHEDR_CONFIG__EXTENSIONS__K8S__PANELS",
                r#"[{title = "Files", metric = "files", chart = "bars", row = 1, cell = "full"}]"#,
            ),
        ]),
        &[],
    )
    .unwrap();
    let section = &config.extensions;
    assert!(section.discover);
    assert_eq!(section.plugins.keys().collect::<Vec<_>>(), ["k8s", "spark"]);
    assert_eq!(
        section.plugins["spark"].command,
        ["/opt/acme/schedr-ext-spark", "--quiet"]
    );
    assert_eq!(section.plugins["k8s"].versions, ["2"]);
    assert_eq!(section.plugins["k8s"].metrics[0].name, "files");
    assert_eq!(
        section.plugins["k8s"].panels[0].chart,
        schedr_model::extension::ChartKind::Bars
    );
    assert!(!load(None, &env(&[]), &[]).unwrap().extensions.discover);
}

/// Decision 518: a service beside the plugin, its keys' defaults and its secrets by name.
#[test]
fn an_extension_may_have_a_service_with_its_keys() {
    let toml = r#"
[extensions.spark]
command = ["/opt/acme/schedr-ext-spark"]
versions = ["1.0"]
service = ["/opt/acme/schedr-ext-spark", "--service"]
service_memory = "512MiB"
service_secrets = [{path = "etl/spark", key = "token"}]
"#;
    let config = load(Some(file(toml)), &env(&[]), &[]).unwrap();
    let spark = &config.extensions.plugins["spark"];
    assert_eq!(spark.service, ["/opt/acme/schedr-ext-spark", "--service"]);
    assert_eq!(spark.service_memory, 512 * 1024 * 1024);
    assert_eq!(spark.service_ready_timeout, Duration::from_mins(1));
    assert_eq!(spark.service_restarts, 5);
    assert_eq!(spark.service_settle, Duration::from_hours(24));
    assert_eq!(spark.service_secrets[0].path, "etl/spark");
    let plain = "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\n";
    let config = load(Some(file(plain)), &env(&[]), &[]).unwrap();
    assert_eq!(config.extensions.plugins["spark"].service.len(), 0);
    for (more, why) in [
        ("service = [\"bin/svc\"]\n", "an absolute path"),
        (
            "service = [\"/svc\"]\nservice_ready_timeout = \"0s\"\n",
            "service_ready_timeout",
        ),
        (
            "service = [\"/svc\"]\nservice_settle = \"0s\"\n",
            "service_settle",
        ),
        (
            "service = [\"/svc\"]\nservice_memory = \"1MiB\"\n",
            "at least 16MiB",
        ),
        (
            "service_secrets = [{path = \"etl/x\"}]\n",
            "without a service",
        ),
    ] {
        let error = load(Some(file(&format!("{plain}{more}"))), &env(&[]), &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains(why), "{more}: {error}");
    }
}

/// M5.2i12: the built-in service metrics collected: all by default, none, or some by name; an
/// unknown name, or a metric of their names declared by the operator, refused.
#[test]
fn an_extensions_builtin_service_metrics_are_all_none_or_named() {
    use crate::config::BuiltinServiceMetrics;
    let plain =
        "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\nservice = [\"/svc\"]\n";
    let kept = |more: &str| {
        load(Some(file(&format!("{plain}{more}"))), &env(&[]), &[])
            .map(|c| c.extensions.plugins["spark"].builtin_service_metrics.kept())
    };
    assert_eq!(
        kept("").unwrap(),
        schedr_model::extension::BUILTIN_SERVICE_METRICS
    );
    assert_eq!(
        kept("builtin_service_metrics = false\n").unwrap(),
        Vec::<&str>::new()
    );
    assert_eq!(
        kept("builtin_service_metrics = [\"service_call_seconds\", \"service_memory_bytes\"]\n")
            .unwrap(),
        ["service_memory_bytes", "service_call_seconds"]
    );
    assert_eq!(
        BuiltinServiceMetrics::default(),
        BuiltinServiceMetrics::All(true)
    );
    for (more, why) in [
        (
            "builtin_service_metrics = [\"service_cpu\"]\n",
            "`service_cpu` isn't one",
        ),
        (
            "metrics = [{name = \"service_jobs\", kind = \"counter\", help = \"x\"}]\n",
            "are schedr's",
        ),
    ] {
        let error = kept(more).unwrap_err().to_string();
        assert!(error.contains(why), "{more}: {error}");
    }
    // Its panels may draw them, as the extension's own; not one it doesn't collect (agy's
    // review of M5.2i12), nor any without a service.
    let panel = "panels = [{title = \"Memory\", metric = \"service_memory_bytes\", chart = \
                 \"line\", row = 1, cell = \"full\"}]\n";
    kept(panel).unwrap();
    for more in [
        format!("{panel}builtin_service_metrics = false\n"),
        format!("{panel}builtin_service_metrics = [\"service_call_seconds\"]\n"),
    ] {
        let error = kept(&more).unwrap_err().to_string();
        assert!(error.contains("isn't declared"), "{more}: {error}");
    }
    let no_service = format!("[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\n{panel}");
    let error = load(Some(file(&no_service)), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(error.contains("isn't declared"), "{error}");
}

#[test]
fn a_bad_extension_table_is_refused_naming_it() {
    for (toml, why) in [
        (
            "[extensions.\"a b\"]\ncommand = [\"/x\"]\nversions = [\"1\"]\n",
            "a name is",
        ),
        (
            "[extensions.spark]\ncommand = []\nversions = [\"1\"]\n",
            "command",
        ),
        (
            "[extensions.spark]\ncommand = [\"./plugin\"]\nversions = [\"1\"]\n",
            "an absolute path",
        ),
        (
            "[extensions.spark]\ncommand = [\"bin/plugin\"]\nversions = [\"1\"]\n",
            "an absolute path",
        ),
        (
            "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\n\
             [[extensions.spark.metrics]]\nname = \"q\"\nkind = \"histogram\"\nhelp = \"Q\"\n",
            "buckets",
        ),
        (
            "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\nmax_series = 0\n",
            "max_series",
        ),
        (
            "[extensions.spark]\ncommand = [\"/x\"]\nversions = []\n",
            "versions",
        ),
        (
            "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1 0\"]\n",
            "without spaces",
        ),
        (
            "[extensions.spark]\ncommand = [\"/x\"]\nversions = [\"1\"]\nslot = \"task\"\n",
            "slot",
        ),
    ] {
        let error = load(Some(file(toml)), &env(&[]), &[])
            .unwrap_err()
            .to_string();
        assert!(error.contains(why), "{toml}: {error}");
    }
}

/// Decision note 57: a sender name is written as `federation/sender`, so it takes letters,
/// digits, `-` and `_` only; decision note 67: an outbox that holds nothing refuses every send.
#[rstest]
#[case(
    "[messages]\nsender = \"prod/eu\"\n",
    "[messages] sender `prod/eu` contains `/`"
)]
#[case(
    "[messages]\nsender = \"prod eu\"\n",
    "[messages] sender `prod eu` contains ` `"
)]
#[case("[messages]\nsender = \"\"\n", "[messages] sender is empty")]
#[case("[messages]\noutbox_max = 0\n", "[messages] outbox_max is 0")]
#[case(
    &format!("[messages]\nsender = \"{}\"\n", "s".repeat(201)),
    "[messages] sender is 201 characters: at most 200"
)]
fn a_messages_section_that_cant_work_is_refused(#[case] contents: &str, #[case] start: &str) {
    let ConfigError::Invalid(message) = load(Some(file(contents)), &env(&[]), &[]).unwrap_err()
    else {
        panic!("not refused as invalid")
    };
    assert!(message.starts_with(start), "{message}");
}

#[test]
fn the_messages_section_and_the_mailbox_port_have_their_defaults() {
    let config = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(config.messages.sender, None);
    assert_eq!(config.messages.outbox_max, 100_000);
    assert_eq!(config.messages.outbox_max_age, Duration::from_hours(168));
    assert_eq!(config.webserver.mailbox_port, 8084);
    assert!(!config.webserver.mailbox_port_in_mesh);
    assert_eq!(config.webserver.mailbox_token_file, None);
    assert_eq!(config.tls.postman_name, "schedr-postman");
    assert_eq!(config.timings.mailbox_retry_first, Duration::from_secs(10));
    assert_eq!(config.timings.mailbox_retry_most, Duration::from_mins(5));
    assert_eq!(config.timings.postman_lease, Duration::from_secs(30));
    assert_eq!(config.limits.mailbox_batch, 500);
    assert_eq!(config.limits.mailbox_body, 64 * 1024 * 1024);
    let set = load(
        Some(file("[messages]\nsender = \"prod-eu_2\"\noutbox_max = 5\n")),
        &env(&[("SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT", "9000")]),
        &[],
    )
    .unwrap();
    assert_eq!(set.messages.sender.as_deref(), Some("prod-eu_2"));
    assert_eq!(set.messages.outbox_max, 5);
    assert_eq!(set.webserver.mailbox_port, 9000);
}

/// agy's review of M5.4b: every hidden limit takes its own default back (the mailbox's 64 MiB
/// body was over the bound of counts).
#[test]
fn every_hidden_limit_takes_its_own_default() {
    for name in HIDDEN_LIMITS {
        let default = *limit_named(&mut HiddenLimits::default(), name)
            .unwrap_or_else(|| panic!("{name} names no limit"));
        let variable = format!("SCHEDR_HIDDEN__{name}");
        let text = default.to_string();
        let loaded = load(None, &env(&[(&variable, &text)]), &[]);
        assert!(loaded.is_ok(), "{variable}={text}: {loaded:?}");
    }
    let body = load(
        None,
        &env(&[("SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BODY", "134217728")]),
        &[],
    )
    .unwrap();
    assert_eq!(body.limits.mailbox_body, 128 * 1024 * 1024);
    // Past each kind's most: a size past 1 GiB, a count past MOST_HIDDEN_LIMIT.
    for (variable, text) in [
        (
            "SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BODY",
            "1073741825".to_owned(),
        ),
        (
            "SCHEDR_HIDDEN__WEBSERVER__MAILBOX_BATCH",
            (MOST_HIDDEN_LIMIT + 1).to_string(),
        ),
    ] {
        let refused = load(None, &env(&[(variable, &text)]), &[]);
        assert!(
            matches!(refused, Err(ConfigError::BadHiddenTiming { .. })),
            "{variable}={text}: {refused:?}"
        );
    }
}

/// Decision note 80: `[postman]` read as schedr's other sections, environment overriding.
#[test]
fn the_postman_section_reads_its_deployments_and_peers() {
    let config = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(config.postman, crate::config::PostmanSection::default());
    assert_eq!(config.postman.refusals_before_out, 3);
    let config = load(
        Some(file(
            "[postman]\nid = \"eu-postman\"\nfederation = \"acme\"\nkey_file = \"/k/postman.key\"\n\
             [[postman.deployments]]\nname = \"eu\"\nurl = \"https://eu:8084\"\n\
             [[postman.deployments]]\nname = \"us\"\nurl = \"http://us:8084\"\n\
             token_file = \"/t/us\"\n\
             [[postman.peers]]\nname = \"partner\"\nkeys = [\"a2V5\", \"b2xk\"]\n",
        )),
        &env(&[("SCHEDR_CONFIG__POSTMAN__REFUSALS_BEFORE_OUT", "-1")]),
        &[],
    )
    .unwrap();
    let postman = &config.postman;
    assert_eq!(postman.id.as_deref(), Some("eu-postman"));
    assert_eq!(postman.federation.as_deref(), Some("acme"));
    assert_eq!(
        postman.key_file.as_deref(),
        Some(Path::new("/k/postman.key"))
    );
    assert_eq!(postman.refusals_before_out, -1);
    assert_eq!(postman.deployments.len(), 2);
    assert_eq!(
        postman.deployments[1].token_file.as_deref(),
        Some(Path::new("/t/us"))
    );
    assert_eq!(postman.peers[0].keys, ["a2V5", "b2xk"]);
}

/// Decision note 80: a `[postman]` section that can't work is refused, saying what to change.
#[rstest]
#[case("[postman]\nid = \"eu/1\"\n", "[postman] id `eu/1` contains `/`")]
#[case("[postman]\nfederation = \"\"\n", "[postman] federation is empty")]
#[case(
    &format!("[postman]\nid = \"{}\"\n", "p".repeat(201)),
    "[postman] id is 201 characters: at most 200"
)]
#[case(
    "[postman]\nrefusals_before_out = -2\n",
    "[postman] refusals_before_out is -2"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://a\"\n\
     [[postman.deployments]]\nname = \"eu\"\nurl = \"http://b\"\n",
    "[[postman.deployments]] name \"eu\": each deployment has a name of its own"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"eu:8084\"\n",
    "[[postman.deployments]] \"eu\": url \"eu:8084\" is its mailbox port's"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://u:secret@eu:8084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:8084/outbox\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:8084?x=1\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:8084#x\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:80844\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:0\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:08084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://[deadbeef]:8084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://:8084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:port\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://u:p%40eu:8084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:123456\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://[zz]:8084\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://eu:8084\\\\outbox\"\n",
    "a scheme, a host and a port only"
)]
#[case(
    "[[postman.peers]]\nname = \"p\"\nkeys = []\n",
    "[[postman.peers]] \"p\" has no keys"
)]
#[case(
    "[[postman.deployments]]\nname = \"eu\"\nurl = \"http://a\"\nport = 1\n",
    "unknown field"
)]
fn a_postman_section_that_cant_work_is_refused(#[case] contents: &str, #[case] says: &str) {
    let refused = load(Some(file(contents)), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(refused.contains(says), "{refused}");
}

/// Grok's second review of M5.4d2: the names the roles' certificates carry differ, so one
/// role's certificate never passes as another's (a worker's as the postman's).
#[rstest::rstest]
#[case("[tls]\npostman_name = \"schedr-worker\"\n", "postman_name")]
#[case("[tls]\nui_name = \"schedr-worker\"\n", "ui_name")]
#[case("[tls]\npostman_name = \"schedr-ui\"\n", "postman_name")]
#[case("[tls]\npostman_name = \"Schedr-Worker\"\n", "postman_name")]
#[case("[tls]\npostman_name = \"w-1.schedr-worker\"\n", "postman_name")]
#[case("[tls]\nui_name = \"W-1.Schedr-Worker\"\n", "ui_name")]
fn the_roles_certificate_names_differ(#[case] contents: &str, #[case] says: &str) {
    let refused = load(Some(file(contents)), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains(says)
            && (refused.contains("name of its own") || refused.contains("differ")),
        "{refused}"
    );
}

/// The mailbox URLs taken: a scheme, a host, a port, a trailing slash at most.
#[test]
fn a_mailbox_url_is_a_scheme_host_and_port() {
    let config = load(
        Some(file(
            "[[postman.deployments]]\nname = \"eu\"\nurl = \"https://eu.svc:8084/\"\n\
             [[postman.deployments]]\nname = \"us\"\nurl = \"http://[::1]:8084\"\n",
        )),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(config.postman.deployments.len(), 2);
}

/// agy's third review of M5.4d2: a role's name is a DNS name, never an address.
#[rstest::rstest]
#[case("[tls]\npostman_name = \"::1\"\n")]
#[case("[tls]\npostman_name = \"10.0.0.1\"\n")]
#[case("[tls]\nui_name = \"\"\n")]
#[case("[tls]\npostman_name = \"-bad-\"\n")]
fn a_roles_name_is_a_dns_name(#[case] contents: &str) {
    let refused = load(Some(file(contents)), &env(&[]), &[])
        .unwrap_err()
        .to_string();
    assert!(refused.contains("a DNS name"), "{refused}");
}

/// Decision 549: a Parcel comes back at least once, a depot holds something, and a contact is
/// one deployment's address, each part a name (decision note 57), no wildcard.
#[rstest]
#[case("[parcels]\nmax_returns = 0\n", "[parcels] max_returns is 0")]
#[case("[parcels]\ndepot_per_sender = 0\n", "[parcels] depot_per_sender is 0")]
#[case("[parcels]\noutbox_max = 0\n", "[parcels] outbox_max is 0")]
#[case("[parcels]\nlongest_wait = \"0s\"\n", "[parcels] longest_wait is 0")]
#[case(
    "[parcels.contacts]\nbilling = \"prod-eu\"\n",
    "[parcels.contacts] billing is `prod-eu`: an address is `federation/sender`"
)]
#[case(
    "[parcels.contacts]\nbilling = \"acme/*\"\n",
    "[parcels.contacts] billing's sender `*` contains `*`"
)]
#[case(
    "[parcels.contacts]\n\"bill ing\" = \"acme/eu\"\n",
    "[parcels.contacts] \"bill ing\"'s name `bill ing` contains ` `"
)]
fn a_parcels_section_that_cant_work_is_refused(#[case] contents: &str, #[case] start: &str) {
    let ConfigError::Invalid(message) = load(Some(file(contents)), &env(&[]), &[]).unwrap_err()
    else {
        panic!("not refused as invalid")
    };
    assert!(message.starts_with(start), "{message}");
}

#[test]
fn the_parcels_section_has_its_defaults_and_reads_its_contacts() {
    let config = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(config.parcels.max_returns, 3);
    assert_eq!(config.parcels.depot_per_sender, 10_000);
    assert!(config.parcels.contacts.is_empty());
    assert_eq!(config.timings.parcel_repeat_first, Duration::from_secs(10));
    assert_eq!(config.timings.parcel_skew, Duration::from_hours(1));
    let config = load(
        Some(file("[parcels.contacts]\nbilling = \"acme-eu/prod-eu\"\n")),
        &env(&[]),
        &[],
    )
    .unwrap();
    assert_eq!(config.parcels.contacts["billing"], "acme-eu/prod-eu");
}

/// Decision 550: the webserver's three ports each on an address of its own, `bind` where unset.
#[test]
fn each_webserver_port_listens_on_its_own_address_or_bind() {
    let defaults = load(None, &env(&[]), &[]).unwrap();
    assert_eq!(defaults.webserver.api_address().to_string(), "0.0.0.0:8080");
    assert_eq!(defaults.webserver.ui_address().to_string(), "0.0.0.0:8083");
    assert_eq!(
        defaults.webserver.mailbox_address().to_string(),
        "0.0.0.0:8084"
    );
    let config = load(
        None,
        &env(&[
            ("SCHEDR_CONFIG__WEBSERVER__BIND", "10.0.0.5"),
            ("SCHEDR_CONFIG__WEBSERVER__API_BIND", "127.0.0.1"),
            ("SCHEDR_CONFIG__WEBSERVER__MAILBOX_BIND", "::"),
        ]),
        &[],
    )
    .unwrap();
    assert_eq!(config.webserver.api_address().to_string(), "127.0.0.1:8080");
    assert_eq!(config.webserver.ui_address().to_string(), "10.0.0.5:8083");
    assert_eq!(config.webserver.mailbox_address().to_string(), "[::]:8084");
}
