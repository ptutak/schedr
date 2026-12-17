use std::collections::BTreeMap;
use std::os::fd::AsRawFd;
use std::path::Path;

use pretty_assertions::assert_eq;
use std::sync::Arc;

use schedr_agent::ctx::{CtxInfo, channel, serve};
use schedr_agent::handles::AttemptHandles;
use schedr_agent::resource::AttemptResource;
use schedr_model::ctx::CtxRun;
use schedr_model::states::RunKind;
use schedr_model::task::{CleanupRun, TaskCleanup};
use serde_json::json;

use super::*;
use crate::cli::FieldArg;

fn info(version: &str) -> CtxInfo {
    CtxInfo {
        run: CtxRun {
            dag_id: "report".into(),
            id: "r1".into(),
            kind: RunKind::Scheduled,
            planned_for: "2026-11-01T08:00:00Z".parse().unwrap(),
            since: "2026-10-31T08:00:00Z".parse().unwrap(),
        },
        params: json!({
            "region": "eu",
            "day": {"$date": "2026-10-01"},
            "window": {"$timedelta": 5_400_000_000_i64},
            "pair": {"$tuple": [1, "a"]},
            "note": "two\nlines",
        }),
        version: version.into(),
        secrets: None,
        handles: None,
        resource: None,
        api: None,
        max_connections: schedr_agent::ctx::MAX_CONNECTIONS,
        parcels: None,
        reports: None,
    }
}

fn params(field: Option<&str>) -> DagCtxCommand {
    DagCtxCommand::Params {
        command: GetCommand::Get {
            field: FieldArg {
                field: field.map(str::to_owned),
            },
        },
    }
}

fn run(field: Option<&str>) -> DagCtxCommand {
    DagCtxCommand::Run {
        command: GetCommand::Get {
            field: FieldArg {
                field: field.map(str::to_owned),
            },
        },
    }
}

/// Runs `command` against a served channel, as a task's process would.
async fn against_agent(
    command: DagCtxCommand,
    agent_version: &str,
    caller_version: &'static str,
) -> Result<String, String> {
    let (ours, theirs) = channel().unwrap();
    let _serving = serve(ours, info(agent_version));
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let result = run_dag_ctx(&command, &env, caller_version, &mut out);
        drop(theirs);
        result.map(|()| String::from_utf8(out).unwrap())
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn params_get_prints_the_json_form_on_one_line() {
    let out = against_agent(params(None), "1.0.0", "1.0.0").await.unwrap();
    assert!(
        out.ends_with('\n') && out.trim_end().lines().count() == 1,
        "{out:?}"
    );
    let printed: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        printed,
        json!({"region": "eu", "day": "2026-10-01", "window": "P0DT5400.000000S", "pair": [1, "a"],
               "note": "two\nlines"})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn field_prints_text_raw_and_other_values_as_json() {
    let raw = |field| async move {
        against_agent(params(Some(field)), "1.0.0", "1.0.0")
            .await
            .unwrap()
    };
    assert_eq!(raw("region").await, "eu\n");
    assert_eq!(raw("day").await, "2026-10-01\n");
    assert_eq!(raw("pair").await, "[1,\"a\"]\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_get_prints_the_run_information() {
    let out = against_agent(run(None), "1.0.0", "1.0.0").await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({"dag_id": "report", "id": "r1", "kind": "scheduled",
               "planned_for": "2026-11-01T08:00:00Z", "since": "2026-10-31T08:00:00Z"})
    );
    let planned = against_agent(run(Some("planned_for")), "1.0.0", "1.0.0").await;
    assert_eq!(planned.unwrap(), "2026-11-01T08:00:00Z\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_field_is_an_error() {
    let error = against_agent(params(Some("nope")), "1.0.0", "1.0.0")
        .await
        .unwrap_err();
    assert_eq!(error, "there is no field `nope`");
}

#[tokio::test(flavor = "multi_thread")]
async fn another_schedr_version_speaking_the_protocol_is_served() {
    let out = against_agent(run(Some("id")), "1.0.0", "0.9.0")
        .await
        .unwrap();
    assert_eq!(out, "r1\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_task_that_ended_is_said_so() {
    let (ours, theirs) = channel().unwrap();
    drop(serve(ours, info("1.0.0")));
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    let error = tokio::task::spawn_blocking(move || {
        // The aborted server drops the agent's end at its next poll. A call queued just
        // before that is dropped unread ("closed the connection"): the next one is refused.
        let mut last = Ok(());
        for _ in 0..100 {
            last = run_dag_ctx(&params(None), &env, "1.0.0", &mut Vec::new());
            if last
                .as_ref()
                .is_err_and(|e| !e.contains("closed the connection"))
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(theirs);
        last.unwrap_err()
    })
    .await
    .unwrap();
    assert!(error.contains("the task has ended"), "{error}");
}

#[test]
fn outside_a_task_and_a_bad_number_are_errors() {
    let error = run_dag_ctx(&params(None), &BTreeMap::new(), "1", &mut Vec::new()).unwrap_err();
    assert!(
        error.contains("must be run inside a schedr task"),
        "{error}"
    );
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), "x".to_owned())]);
    let error = run_dag_ctx(&params(None), &env, "1", &mut Vec::new()).unwrap_err();
    assert_eq!(error, "SCHEDR_CTX_FD=`x` isn't a descriptor number");
}

#[test]
fn a_closed_or_reused_channel_names_pass_fds() {
    let file = std::fs::File::open("/dev/null").unwrap();
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), file.as_raw_fd().to_string())]);
    let error = run_dag_ctx(&params(None), &env, "1", &mut Vec::new()).unwrap_err();
    assert!(
        error.contains("isn't the task's context channel"),
        "{error}"
    );
    assert!(error.contains("pass_fds"), "{error}");
    assert!(channel_lost(9, Inherited::Closed(9)).contains("pass_fds=[9]"));
}

#[test]
fn a_connection_over_the_limit_says_why() {
    let (agent_end, task_end) = std::os::unix::net::UnixDatagram::pair().unwrap();
    // As the agent at its limit: the reason on the fresh connection, then closed unread.
    let refusing = std::thread::spawn(move || {
        let mut data = [0_u8; 16];
        let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = rustix::net::RecvAncillaryBuffer::new(&mut space);
        rustix::net::recvmsg(
            &agent_end,
            &mut [io::IoSliceMut::new(&mut data)],
            &mut control,
            rustix::net::RecvFlags::empty(),
        )
        .unwrap();
        let mut ends = Vec::new();
        for message in control.drain() {
            if let rustix::net::RecvAncillaryMessage::ScmRights(fds) = message {
                ends.extend(fds);
            }
        }
        let mut end = UnixStream::from(ends.pop().unwrap());
        let body = serde_json::to_vec(
            &json!({"type": "error", "reason": "the task has 64 context connections open"}),
        )
        .unwrap();
        end.write_all(&u32::try_from(body.len()).unwrap().to_be_bytes())
            .unwrap();
        end.write_all(&body).unwrap();
    });
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), task_end.as_raw_fd().to_string())]);
    let error = run_dag_ctx(&params(None), &env, "1", &mut Vec::new()).unwrap_err();
    refusing.join().unwrap();
    assert_eq!(error, "the task has 64 context connections open");
}

#[test]
fn a_full_channel_is_waited_for_until_the_deadline_not_forever() {
    let (agent_end, task_end) = std::os::unix::net::UnixDatagram::pair().unwrap();
    task_end.set_nonblocking(true).unwrap();
    // An agent not reading: the queue fills.
    while task_end.send(b"x").is_ok() {}
    // The inherited socket may be blocking: that must not matter.
    task_end.set_nonblocking(false).unwrap();
    let channel = OwnedFd::from(task_end);
    let (_mine, theirs) = UnixStream::pair().unwrap();
    let started = std::time::Instant::now();
    let error = send_end(&channel, &OwnedFd::from(theirs), Duration::from_millis(200)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    drop(agent_end);
}

/// Runs `schedr task-ctx connection` against a served channel whose task declares `db`.
async fn connection_against_agent(args: ConnectionArgs) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    connection_in(args, dir.path()).await
}

/// As [`connection_against_agent`], the attempt's connection files in `files`.
async fn connection_in(args: ConnectionArgs, files: &Path) -> Result<String, String> {
    let registry: schedr_model::connection::Registry = serde_json::from_value(json!({
        "connections": {
            "db": {"name": "db", "params": {
                "dsn": {"literal": "postgres://it's@db/x"},
                "pool": {"literal": 3},
                "since": {"literal": {"$date": "2026-01-02"}},
            }},
            "other": {"name": "other", "params": {}},
            "clash": {"name": "clash", "params": {
                "host": {"literal": "lower"}, "HOST": {"literal": "upper"},
            }},
            "odd": {"name": "odd", "params": {"région": {"literal": "eu"}}},
        }
    }))
    .unwrap();
    let secrets = schedr_agent::secrets::AttemptSecrets::none(std::sync::Arc::new(
        schedr_agent::secrets::SecretStores::none(),
    ))
    .with_connections(
        std::sync::Arc::new(registry),
        ["db", "clash", "odd"].map(str::to_owned).to_vec(),
    )
    .with_connection_dir(files.to_path_buf());
    let (ours, theirs) = channel().unwrap();
    let mut served = info("1.0.0");
    served.secrets = Some(std::sync::Arc::new(secrets));
    let _serving = serve(ours, served);
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let result = run_task_ctx_connection(&args, &env, "1.0.0", &mut out);
        drop(theirs);
        result.map(|()| String::from_utf8(out).unwrap())
    })
    .await
    .unwrap()
}

fn connection(name: &str, env: Option<&str>) -> ConnectionArgs {
    ConnectionArgs {
        name: name.to_owned(),
        env: env.map(str::to_owned),
        json: false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_prints_as_json_or_as_quoted_exports() {
    assert_eq!(
        connection_against_agent(connection("db", None))
            .await
            .unwrap(),
        "{\"dsn\":\"postgres://it's@db/x\",\"pool\":3,\"since\":\"2026-01-02\"}\n"
    );
    let dir = tempfile::tempdir().unwrap();
    let json = dir.path().join("db/PG/connection.json");
    assert_eq!(
        connection_in(connection("db", Some("PG")), dir.path())
            .await
            .unwrap(),
        format!(
            "export PG_DSN='postgres://it'\\''s@db/x'\nexport PG_JSON='{}'\nexport PG_POOL='3'\n\
             export PG_SINCE='2026-01-02'\n",
            json.display()
        )
    );
    // The agent wrote the file the variable names, every value in it.
    let written: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&json).unwrap()).unwrap();
    assert_eq!(
        written,
        json!({"dsn": "postgres://it's@db/x", "pool": 3, "since": "2026-01-02"})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_not_declared_or_a_bad_prefix_is_an_error() {
    let denied = connection_against_agent(connection("other", None))
        .await
        .unwrap_err();
    assert_eq!(
        denied,
        "connection `other` isn't declared in the task's `connections=` (connection_denied)"
    );
    for bad in ["1X", "A-B", "", "A B"] {
        let error = connection_against_agent(connection("db", Some(bad)))
            .await
            .unwrap_err();
        assert!(error.starts_with(&format!("--env `{bad}`")), "{error}");
    }
    // A shell would keep one of two values, or refuse the name: neither is printed.
    let clash = connection_against_agent(connection("clash", Some("DB")))
        .await
        .unwrap_err();
    assert_eq!(
        clash,
        "connection `clash` as DB: `host` would be a variable another value has: read the \
         values with `schedr task-ctx connection NAME --json` (render_failed)"
    );
    let odd = connection_against_agent(connection("odd", Some("DB")))
        .await
        .unwrap_err();
    assert!(
        odd.starts_with("connection `odd` as DB: `région` can't be a variable's name"),
        "{odd}"
    );
    // Both still read as JSON.
    let json = connection_against_agent(connection("clash", None))
        .await
        .unwrap();
    assert_eq!(json, "{\"HOST\":\"upper\",\"host\":\"lower\"}\n");
}

/// Runs a `task-ctx cleanup` command against a served channel with `handles`.
async fn cleanup_against_agent(
    command: CleanupCommand,
    handles: Arc<AttemptHandles>,
) -> Result<String, String> {
    let (ours, theirs) = channel().unwrap();
    let served = CtxInfo {
        handles: Some(handles),
        ..info("1.2.3")
    };
    let _serving = serve(ours, served);
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let result = run_task_ctx_cleanup(&command, &env, "1.2.3", &mut out);
        drop(theirs);
        result.map(|()| String::from_utf8(out).unwrap())
    })
    .await
    .unwrap()
}

fn cleanup_of(handles: &[&str]) -> Arc<AttemptHandles> {
    let cleanup = TaskCleanup {
        run: CleanupRun::Python,
        timeout_ms: Some(1000),
        retries: 0,
        retry_delay_ms: 0,
        handles: (!handles.is_empty()).then(|| handles.iter().map(ToString::to_string).collect()),
        anywhere: false,
    };
    Arc::new(AttemptHandles::new(
        Some(&cleanup),
        Arc::new(schedr_agent::mask::MaskSet::new(4)),
    ))
}

fn add(handle_type: &str, fields: &[&str]) -> CleanupCommand {
    CleanupCommand::Add {
        handle_type: handle_type.to_owned(),
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        json: None,
    }
}

fn list(handle_type: Option<&str>, field: Option<&str>) -> CleanupCommand {
    CleanupCommand::List {
        handle_type: handle_type.map(str::to_owned),
        field: FieldArg {
            field: field.map(str::to_owned),
        },
    }
}

#[tokio::test]
async fn handles_added_are_listed_in_order_as_json_lines_or_one_field() {
    let handles = cleanup_of(&[]);
    for (name, fields) in [
        ("ExportJob", vec!["job_id=j-1", "rows:=3"]),
        ("TempDir", vec!["path=/tmp/a"]),
        ("ExportJob", vec!["job_id=j-2", "rows:=4"]),
    ] {
        let added = cleanup_against_agent(add(name, &fields), Arc::clone(&handles));
        assert_eq!(added.await.unwrap(), "");
    }
    let early = cleanup_against_agent(list(None, None), Arc::clone(&handles)).await;
    assert_eq!(
        early.unwrap_err(),
        "`cleanup list` works only inside a cleanup"
    );
    handles.close();
    let all = cleanup_against_agent(list(None, None), Arc::clone(&handles)).await;
    assert_eq!(
        all.unwrap().lines().collect::<Vec<_>>(),
        [
            r#"{"handle_type":"ExportJob","value":{"job_id":"j-1","rows":3}}"#,
            r#"{"handle_type":"TempDir","value":{"path":"/tmp/a"}}"#,
            r#"{"handle_type":"ExportJob","value":{"job_id":"j-2","rows":4}}"#,
        ]
    );
    let ids = list(Some("ExportJob"), Some("job_id"));
    let ids = cleanup_against_agent(ids, Arc::clone(&handles)).await;
    assert_eq!(ids.unwrap(), "j-1\nj-2\n");
    let missing = list(Some("TempDir"), Some("job_id"));
    let missing = cleanup_against_agent(missing, handles).await;
    assert_eq!(missing.unwrap_err(), "there is no field `job_id`");
}

#[tokio::test]
async fn a_handle_of_another_type_or_in_a_cleanup_is_refused() {
    let handles = cleanup_of(&["ExportJob"]);
    let refused = cleanup_against_agent(add("TempDir", &[]), Arc::clone(&handles)).await;
    assert!(refused.unwrap_err().contains("TempDir"));
    handles.close();
    let closed = cleanup_against_agent(add("ExportJob", &[]), handles).await;
    assert!(closed.unwrap_err().contains("a cleanup can't register"));
}

#[rstest::rstest]
#[case(&["job-s3cret"], None, "isn't `key=value`")]
#[case(&["=v-s3cret"], None, "has no key")]
#[case(&["a:={"], None, "isn't JSON")]
#[case(&["a=1", "a=2"], None, "given twice")]
#[case(&["a=1"], Some("{}"), "not both")]
#[case(&[], Some("[1]"), "one JSON object")]
#[case(&[], Some("{"), "isn't JSON")]
fn a_handle_that_cant_be_read_is_an_error(
    #[case] fields: &[&str],
    #[case] json: Option<&str>,
    #[case] message: &str,
) {
    let fields: Vec<_> = fields.iter().map(|f| (*f).to_owned()).collect();
    let error = handle_value(&fields, json).unwrap_err();
    assert!(error.contains(message), "{error}");
    // B210: a field is never quoted back, being perhaps a secret.
    assert!(!error.contains("s3cret"), "{error}");
}

#[test]
fn a_handle_may_be_given_whole_as_json() {
    assert_eq!(
        handle_value(&[], Some(r#"{"a": [1]}"#)).unwrap(),
        json!({"a": [1]})
    );
}

/// Runs a `task-ctx resource` command against a served channel with `resource`.
async fn resource_against_agent(
    command: ResourceCommand,
    resource: Option<Arc<AttemptResource>>,
) -> Result<String, String> {
    let (ours, theirs) = channel().unwrap();
    let served = CtxInfo {
        resource,
        ..info("1.2.3")
    };
    let _serving = serve(ours, served);
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    tokio::task::spawn_blocking(move || {
        let mut out = Vec::new();
        let result = run_task_ctx_resource(&command, &env, "1.2.3", &mut out);
        drop(theirs);
        result.map(|()| String::from_utf8(out).unwrap())
    })
    .await
    .unwrap()
}

fn resource_task(role: &Value, output_type: &Value) -> schedr_model::Task {
    serde_json::from_value(json!({
        "id": "cluster.cleanup",
        "kind": "command",
        "command": {"argv": [[{"text": "./x.sh"}]]},
        "resource": role,
        "settings": serde_json::to_value(schedr_model::TaskSettings::default()).unwrap(),
        "output_type": output_type,
    }))
    .unwrap()
}

fn set(fields: &[&str]) -> ResourceCommand {
    ResourceCommand::Set {
        fields: fields.iter().map(|f| (*f).to_owned()).collect(),
        json: None,
    }
}

fn get(field: Option<&str>) -> ResourceCommand {
    ResourceCommand::Get {
        field: FieldArg {
            field: field.map(str::to_owned),
        },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_setup_reports_its_value_checked_against_its_type() {
    let ty = json!({"type": "typed_dict", "name": "Info", "fields": [
        {"name": "cluster_id", "type": {"type": "str"}, "required": true},
        {"name": "size", "type": {"type": "int"}, "required": false},
    ]});
    let task = resource_task(&json!({"role": "setup"}), &ty);
    let resource = Arc::new(
        AttemptResource::of(
            &task,
            &BTreeMap::new(),
            Arc::new(schedr_agent::mask::MaskSet::new(4)),
        )
        .unwrap(),
    );
    // No coercion: `size=8` is text.
    let misfit = resource_against_agent(set(&["cluster_id=c-1", "size=8"]), Some(resource.clone()))
        .await
        .unwrap_err();
    assert!(misfit.contains("`size`"), "{misfit}");
    resource_against_agent(set(&["cluster_id=c-1", "size:=8"]), Some(resource.clone()))
        .await
        .unwrap();
    assert_eq!(
        resource.outcome(),
        Some(Ok(json!({"cluster_id": "c-1", "size": 8})))
    );
    let again = resource_against_agent(set(&["cluster_id=c-2"]), Some(resource.clone()))
        .await
        .unwrap_err();
    assert!(again.contains("reported already"), "{again}");
    let get_in_setup = resource_against_agent(get(None), Some(resource)).await;
    assert!(
        get_in_setup
            .unwrap_err()
            .contains("only in a resource's `cleanup_command`")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cleanup_prints_its_setups_value_as_json_or_one_field() {
    let task = resource_task(
        &json!({"role": "cleanup", "setup": "cluster"}),
        &json!({"type": "process_result"}),
    );
    let inputs = BTreeMap::from([(
        "cluster".to_owned(),
        json!({"cluster_id": "c-1", "made": {"$date": "2026-11-05"}}),
    )]);
    let resource = Arc::new(
        AttemptResource::of(
            &task,
            &inputs,
            Arc::new(schedr_agent::mask::MaskSet::new(4)),
        )
        .unwrap(),
    );
    let whole = resource_against_agent(get(None), Some(resource.clone()))
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&whole).unwrap(),
        json!({"cluster_id": "c-1", "made": "2026-11-05"})
    );
    let field = resource_against_agent(get(Some("cluster_id")), Some(resource.clone()))
        .await
        .unwrap();
    assert_eq!(field, "c-1\n");
    let set_in_cleanup = resource_against_agent(set(&["a=1"]), Some(resource)).await;
    assert!(
        set_in_cleanup
            .unwrap_err()
            .contains("only in a `CommandResource`")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn outside_a_resource_both_are_refused() {
    let set_error = resource_against_agent(set(&["a=1"]), None)
        .await
        .unwrap_err();
    assert!(
        set_error.contains("`resource set` works only"),
        "{set_error}"
    );
    let get_error = resource_against_agent(get(None), None).await.unwrap_err();
    assert!(
        get_error.contains("`resource get` works only"),
        "{get_error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_value_of_any_type_is_given_as_json() {
    let task = resource_task(
        &json!({"role": "setup"}),
        &json!({"type": "list", "item": {"type": "int"}}),
    );
    let resource = Arc::new(
        AttemptResource::of(
            &task,
            &BTreeMap::new(),
            Arc::new(schedr_agent::mask::MaskSet::new(4)),
        )
        .unwrap(),
    );
    let command = ResourceCommand::Set {
        fields: Vec::new(),
        json: Some("[7, 8]".to_owned()),
    };
    resource_against_agent(command, Some(resource.clone()))
        .await
        .unwrap();
    assert_eq!(resource.outcome(), Some(Ok(json!([7, 8]))));
    let both = resource_value(&["a=1".to_owned()], Some("1")).unwrap_err();
    assert!(both.contains("not both"), "{both}");
}

#[test]
fn a_query_value_is_percent_encoded() {
    // Grok's review of M4.11h: an event name's `#` started a fragment, cutting the name.
    assert_eq!(super::query_value("foo#bar/x:y"), "foo%23bar%2Fx%3Ay");
    assert_eq!(super::query_value("a-b_c.d~e"), "a-b_c.d~e");
}

#[test]
fn a_log_line_is_structured_with_typed_fields_and_refuses_what_it_cant_be() {
    let at: jiff::Timestamp = "2026-11-21T10:00:03.112Z".parse().unwrap();
    let fields = [
        "rows=3".to_owned(),
        "table=sales".to_owned(),
        "ok=true".to_owned(),
    ];
    let line = structured_line("loaded", "warn", &fields, at).unwrap();
    let parsed = schedr_model::log_line::LogLine::parse(&line).unwrap();
    assert_eq!(parsed.level, schedr_model::log_line::Level::Warning);
    assert_eq!(parsed.fields["rows"], serde_json::json!(3));
    assert_eq!(parsed.fields["table"], serde_json::json!("sales"));
    assert_eq!(parsed.time.as_deref(), Some("2026-11-21T10:00:03.112Z"));
    assert!(
        structured_line("x", "loud", &[], at)
            .unwrap_err()
            .contains("--level")
    );
    assert!(
        structured_line("x", "info", &["bare".to_owned()], at)
            .unwrap_err()
            .contains("name=value")
    );
}

#[test]
fn a_report_takes_negative_numbers_and_refuses_what_isnt_finite() {
    use clap::Parser as _;
    // agy's review of M5.2i6: `-5.5` was read as a flag, `NaN` sent as null. DN27: under
    // `extension`; the old place is gone.
    let parsed = Small::try_parse_from(["schedr-ctx", "extension", "metric", "temp", "-5.5"]);
    assert!(parsed.is_ok(), "{parsed:?}");
    let parsed = Small::try_parse_from(["schedr-ctx", "extension", "output", "set", "-1"]);
    assert!(parsed.is_ok(), "{parsed:?}");
    let moved = Small::try_parse_from(["schedr-ctx", "metric", "temp", "1"]);
    assert!(moved.is_err());
    let moved = Small::try_parse_from(["schedr-ctx", "stop-reason"]);
    assert!(moved.is_err());
    let stop = Small::try_parse_from(["schedr-ctx", "extension", "stop-reason"]);
    assert!(stop.is_ok(), "{stop:?}");
    let env = BTreeMap::new();
    for value in ["NaN", "inf", "-inf", "x"] {
        let command = TaskCtxCommand::Extension {
            command: crate::cli::ExtensionCtxCommand::Metric {
                name: "temp".to_owned(),
                value: value.to_owned(),
                labels: Vec::new(),
            },
        };
        let got = run_task_ctx_report(&command, &env, "1.0", &mut Vec::new());
        assert_eq!(got, Err(format!("the value `{value}` isn't a number")));
    }
}

#[test]
fn a_request_over_the_channels_limit_is_refused_before_it_is_sent() {
    // agy's review of M5.2i6: the agent closed the connection unanswered.
    let value = serde_json::json!("x".repeat(MAX_CTX_MESSAGE_SIZE as usize));
    let mut sent = Vec::new();
    let got = write_message(&mut sent, &CtxRequest::OutputSet { value });
    assert!(got.is_err_and(|e| e.contains("over the task context's limit")));
    assert_eq!(sent, Vec::<u8>::new());
}

/// M5.2i9: `task-ctx extension call` sends its call; outside a shell plugin the agent refuses
/// it, said as the error; bad `--args` is refused before anything is sent.
#[tokio::test(flavor = "multi_thread")]
async fn an_extension_call_outside_a_shell_plugin_is_refused() {
    let (ours, theirs) = channel().unwrap();
    let _serving = serve(ours, info("1.0"));
    let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
    let got = tokio::task::spawn_blocking(move || {
        let call = |args: Option<&str>| TaskCtxCommand::Extension {
            command: ExtensionCtxCommand::Call {
                method: "submit".to_owned(),
                args: args.map(ToOwned::to_owned),
            },
        };
        let bad = run_task_ctx_report(&call(Some("{not json")), &env, "1.0", &mut Vec::new());
        let refused = run_task_ctx_report(&call(Some("[1]")), &env, "1.0", &mut Vec::new());
        drop(theirs);
        (bad, refused)
    })
    .await
    .unwrap();
    assert!(got.0.is_err_and(|e| e.contains("--args")), "bad args");
    assert!(
        got.1.as_ref().is_err_and(|e| e.contains("shell plugin")),
        "{:?}",
        got.1
    );
}

/// `schedr-ctx`'s arguments, as `run` takes them.
fn small(args: &[&str]) -> Vec<std::ffi::OsString> {
    std::iter::once("schedr-ctx")
        .chain(args.iter().copied())
        .map(Into::into)
        .collect()
}

/// `run(args)` with `env`: its exit code, stdout and stderr.
fn small_run(args: &[&str], env: &BTreeMap<String, String>) -> (u8, String, String) {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = crate::run(small(args), env, &mut out, &mut err);
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

#[test]
fn schedr_ctx_outside_a_task_fails_as_schedr_task_ctx_does() {
    let (code, out, err) = small_run(&["status", "loading"], &BTreeMap::new());
    assert_eq!(code, 1);
    assert_eq!(out, "");
    assert!(
        err.starts_with("error: `schedr-ctx` must be run inside a schedr task"),
        "names the program run: {err}"
    );
    assert!(err.contains("SCHEDR_CTX_FD"), "{err}");
}

#[test]
fn schedr_ctx_says_its_version_and_its_help_on_stdout() {
    let (code, out, _) = small_run(&["--version"], &BTreeMap::new());
    assert_eq!(code, 0);
    assert_eq!(out.trim(), format!("schedr-ctx {VERSION}"));
    let (code, out, _) = small_run(&["--help"], &BTreeMap::new());
    assert_eq!(code, 0);
    assert!(out.contains("secret"), "{out}");
}

#[test]
fn schedr_ctx_refuses_a_wrong_command_as_wrong_usage() {
    let (code, out, err) = small_run(&["nothing"], &BTreeMap::new());
    assert_eq!(code, EXIT_USAGE);
    assert_eq!(out, "");
    assert!(err.contains("nothing"), "{err}");
}

/// agy's review of M5.3c (rule Q): `schedr-ctx`'s usage errors are plain text, as `schedr`'s.
#[test]
fn schedr_ctx_errors_are_plain_text() {
    let (code, _, err) = small_run(&["nothing"], &BTreeMap::new());
    assert_eq!(code, EXIT_USAGE);
    assert!(!err.contains('\x1b'), "no terminal codes: {err:?}");
}

/// agy's review of M5.3c (rule Q): a variable that isn't UTF-8 is left out of the environment
/// read, not a panic; the others kept.
#[test]
fn the_environment_read_leaves_out_what_isnt_utf8() {
    use std::os::unix::ffi::OsStringExt as _;
    let vars = vec![
        ("SCHEDR_CTX_FD".into(), "7".into()),
        ("UNRELATED".into(), std::ffi::OsString::from_vec(vec![0xff])),
        (std::ffi::OsString::from_vec(vec![0xfe]), "x".into()),
    ];
    let env = crate::env_from(vars);
    assert_eq!(env.len(), 1, "{env:?}");
    assert_eq!(env["SCHEDR_CTX_FD"], "7");
}

#[test]
fn an_event_name_key_or_data_may_start_with_a_dash() {
    use clap::Parser as _;
    // agy's review of M5.4a: `----` is a name (decision note 60), `-1` a key or JSON.
    for args in [
        &[
            "schedr-ctx",
            "events",
            "post",
            "----",
            "--key",
            "-1",
            "--data",
            "-2",
        ][..],
        &[
            "schedr-ctx",
            "events",
            "list",
            "--name",
            "-paid",
            "--limit",
            "5",
        ][..],
    ] {
        let parsed = Small::try_parse_from(args);
        assert!(parsed.is_ok(), "{args:?}: {parsed:?}");
    }
}

#[test]
fn listing_events_by_a_name_stored_before_the_name_rule_isnt_refused_here() {
    // agy's review of M5.4a: a filter, not a name entering; events stored before decision note
    // 60 keep `:` in their names, listed through the API by it. Without an agent the call
    // fails only at the channel, past the name.
    let command = TaskEventsCommand::List {
        name: Some("orders:paid".to_owned()),
        limit: 5,
    };
    let error = run_task_ctx_events(
        &command,
        &BTreeMap::new(),
        "1",
        (&mut Vec::new(), &mut Vec::new()),
    )
    .unwrap_err();
    assert!(
        error.contains("must be run inside a schedr task"),
        "{error}"
    );
}

#[test]
fn a_message_is_sent_with_an_events_arguments() {
    use clap::Parser as _;
    // Decision note 69: as `events post`, a name or key may start with `-`.
    let parsed = Small::try_parse_from([
        "schedr-ctx",
        "messages",
        "send",
        "orders.paid",
        "--key",
        "-1",
        "--data",
        "{\"n\": 1}",
        "--idempotency-key",
        "k",
    ]);
    assert!(parsed.is_ok(), "{parsed:?}");
    // Outside a task it says so, past its arguments; data that isn't JSON before that.
    let send = |data: &str| TaskMessagesCommand::Send {
        annotations: Vec::new(),
        name: "orders.paid".to_owned(),
        key: "o-1".to_owned(),
        data: Some(data.to_owned()),
        at: None,
        idempotency_key: None,
    };
    let error = run_task_ctx_messages(
        &send("{}"),
        &BTreeMap::new(),
        "1",
        (&mut Vec::new(), &mut Vec::new()),
    )
    .unwrap_err();
    assert!(
        error.contains("must be run inside a schedr task"),
        "{error}"
    );
    let error = run_task_ctx_messages(
        &send("{not json"),
        &BTreeMap::new(),
        "1",
        (&mut Vec::new(), &mut Vec::new()),
    )
    .unwrap_err();
    assert!(error.contains("--data"), "{error}");
}

#[test]
fn a_parcel_is_sent_to_a_depot_or_as_a_reply() {
    use clap::Parser as _;
    // Decision 549 (`parcels/sending/from-code`): as `schedr parcels send`, made as the task.
    for args in [
        &[
            "--to",
            "acme/eu",
            "--depot",
            "inbox",
            "--data",
            "{\"n\": 1}",
        ][..],
        &["--reply-to", "0193a000-0000-7000-8000-000000000001"][..],
    ] {
        let mut line = vec!["schedr-ctx", "parcels", "send"];
        line.extend_from_slice(args);
        let parsed = Small::try_parse_from(&line);
        assert!(parsed.is_ok(), "{line:?}: {parsed:?}");
    }
    for args in [
        &["--to", "acme/eu"][..],
        &["--depot", "inbox"][..],
        &["--to", "acme/eu", "--depot", "inbox", "--reply-to", "x"][..],
    ] {
        let mut line = vec!["schedr-ctx", "parcels", "send"];
        line.extend_from_slice(args);
        assert!(Small::try_parse_from(&line).is_err(), "{line:?}");
    }
    let send = |data: &str| TaskParcelsCommand::Send {
        annotations: Vec::new(),
        to: Some("acme/eu".to_owned()),
        depot: Some("inbox".to_owned()),
        reply_to: None,
        data: Some(data.to_owned()),
        key: None,
        in_reply_to: None,
        wait_for: None,
        idempotency_key: None,
    };
    let run = |command| {
        run_task_ctx_parcels(
            &command,
            &BTreeMap::new(),
            "1",
            (&mut Vec::new(), &mut Vec::new()),
        )
        .unwrap_err()
    };
    let outside = run(send("{}"));
    assert!(
        outside.contains("must be run inside a schedr task"),
        "{outside}"
    );
    let bad = run(send("{not json"));
    assert!(bad.contains("--data"), "{bad}");
    // Decision 556: an annotation is `key=value`, its key an event name's.
    let mut annotated = send("{}");
    if let TaskParcelsCommand::Send { annotations, .. } = &mut annotated {
        annotations.push("trace".to_owned());
    }
    let bad = run(annotated);
    assert!(
        bad.contains("--annotation: annotation `trace`: give `key=value`"),
        "{bad}"
    );
}

/// `parcels/depots/uses`: a script reads the Parcels its reader took, as one line of JSON; a
/// task without `parcels=` is told it takes none.
#[tokio::test]
async fn a_script_lists_the_parcels_its_reader_took() {
    async fn listed(parcels: Option<serde_json::Value>) -> Result<String, String> {
        let (ours, theirs) = channel().unwrap();
        let served = CtxInfo {
            parcels,
            ..info("1.2.3")
        };
        let _serving = serve(ours, served);
        let env = BTreeMap::from([(CTX_FD_ENV.to_owned(), theirs.as_raw_fd().to_string())]);
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            let result = run_task_ctx_parcels(
                &TaskParcelsCommand::List,
                &env,
                "1.2.3",
                (&mut out, &mut Vec::new()),
            );
            drop(theirs);
            result.map(|()| String::from_utf8(out).unwrap())
        })
        .await
        .unwrap()
    }
    let taken = json!([{"id": "p1", "sender": "acme/eu", "data": {"n": 1}}]);
    assert_eq!(
        listed(Some(taken.clone())).await.unwrap(),
        format!("{taken}\n")
    );
    // A reader without `all=True`: one Parcel, printed as it came, its tags unwrapped (agy's
    // third review of M5.5d1 and d3).
    let one = json!({"id": "p1", "received_at": {"$datetime": "2026-10-15T01:00:01Z"}});
    assert_eq!(
        listed(Some(one)).await.unwrap(),
        format!(
            "{}\n",
            json!({"id": "p1", "received_at": "2026-10-15T01:00:01Z"})
        )
    );
    let none = listed(None).await.unwrap_err();
    assert!(none.contains("takes no Parcels"), "{none}");
}

/// agy's review of M5.5d1 and d3: a script's Parcels come in the JSON a script reads, not the
/// Python codec's tags: `received_at` a plain time, a peer's `$`-keyed object as it was sent.
#[test]
fn a_scripts_parcels_come_without_the_codecs_tags() {
    let answer = CtxAnswer::Parcels {
        parcels: serde_json::json!([{
            "id": "0193a000-0000-7000-8000-000000000001",
            "received_at": {"$datetime": "2026-10-15T01:00:01Z"},
            "data": {"$dict": {"$date": "2026-12-09"}},
        }]),
        more: false,
    };
    assert_eq!(
        values(answer).unwrap(),
        serde_json::json!([{
            "id": "0193a000-0000-7000-8000-000000000001",
            "received_at": "2026-10-15T01:00:01Z",
            "data": {"$date": "2026-12-09"},
        }])
    );
}

/// B357: each way the agent's connection fails says what happened, whichever kind of error a
/// closed socket gives on a run (the tests reaching it by a real close see one or another).
#[test]
fn a_lost_connection_says_how_whatever_its_kind() {
    let timed_out = format!(
        "the task's agent didn't answer within {}s",
        ANSWER_TIMEOUT.as_secs()
    );
    for kind in [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut] {
        assert_eq!(lost(&io::Error::from(kind)), timed_out);
    }
    for kind in [
        io::ErrorKind::UnexpectedEof,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::BrokenPipe,
    ] {
        assert_eq!(
            lost(&io::Error::from(kind)),
            "the task's agent closed the connection without an answer (the task may have ended)"
        );
    }
    assert_eq!(
        lost(&io::Error::other("refused")),
        "talking to the task's agent: refused"
    );
}

/// Decision 556: `--annotation key=value`, repeated, goes into the request of a Parcel and of a
/// message; none given, the request says nothing of them.
#[test]
fn annotations_given_go_into_the_request() {
    let mut body = serde_json::json!({});
    super::annotate(&mut body, &[]).unwrap();
    assert_eq!(body, serde_json::json!({}));
    let pairs = ["trace.id=ab".to_owned(), "by=x=y".to_owned()];
    super::annotate(&mut body, &pairs).unwrap();
    let given = serde_json::json!({"annotations": {"trace.id": "ab", "by": "x=y"}});
    assert_eq!(body, given);
    for line in [
        &["parcels", "send", "--to", "acme/eu", "--depot", "d"][..],
        &["messages", "send", "a", "--key", "k"][..],
    ] {
        let mut args = vec!["schedr-ctx"];
        args.extend_from_slice(line);
        args.extend_from_slice(&["--annotation", "a=1", "--annotation", "b=2"]);
        let parsed = format!(
            "{:?}",
            <Small as clap::Parser>::try_parse_from(&args).unwrap()
        );
        assert!(parsed.contains(r#"["a=1", "b=2"]"#), "{parsed}");
    }
}

/// Decision 557: a script refuses a Parcel its run holds, saying why, a reason starting with `-`
/// too.
#[test]
fn a_script_refuses_a_parcel_with_a_reason() {
    use clap::Parser as _;
    let refuse = |args: &[&str]| {
        let mut line = vec!["schedr-ctx", "parcels", "refuse"];
        line.extend_from_slice(args);
        Small::try_parse_from(&line).map(|parsed| format!("{parsed:?}"))
    };
    let parsed = refuse(&["p1", "--reason", "-1 left", "--sender", "a/b"]).unwrap();
    let said = r#"Refuse { id: "p1", reason: "-1 left", sender: Some("a/b") }"#;
    assert!(parsed.contains(said), "{parsed}");
    for args in [&["p1"][..], &["--reason", "no"][..]] {
        assert!(refuse(args).is_err(), "{args:?}");
    }
    let schedr_model::ctx::CtxRequest::ApiCall {
        method, path, body, ..
    } = super::refusal("p1", "no", None)
    else {
        panic!("an API call")
    };
    assert_eq!(
        (method.as_str(), path.as_str()),
        ("POST", "/api/v1/parcels/refusals")
    );
    let given = serde_json::json!({"id": "p1", "reason": "no", "sender": null});
    assert_eq!(body, Some(given));
}
