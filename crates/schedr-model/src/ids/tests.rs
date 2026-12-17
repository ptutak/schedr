use pretty_assertions::assert_eq;
use rstest::rstest;
use schemars::schema_for;

use super::*;

#[rstest]
#[case("sync_customers")]
#[case("etl-repo:team_a/schedr.toml#report_daily")]
#[case("a.b-c_D9")]
fn dag_id_accepts_valid_ids(#[case] id: &str) {
    assert_eq!(DagId::new(id).unwrap().as_str(), id);
}

#[test]
fn dag_id_rejects_empty() {
    assert_eq!(DagId::new(""), Err(IdError::Empty { kind: "DAG ID" }));
}

#[test]
fn dag_id_rejects_too_long() {
    let id = "a".repeat(MAX_ID_LEN + 1);
    assert_eq!(
        DagId::new(id.clone()),
        Err(IdError::TooLong {
            kind: "DAG ID",
            id,
            max: MAX_ID_LEN
        })
    );
}

#[test]
fn dag_id_accepts_max_length() {
    assert!(DagId::new("a".repeat(MAX_ID_LEN)).is_ok());
}

#[rstest]
#[case("with space", ' ')]
#[case("ünicode", 'ü')]
#[case("semi;colon", ';')]
fn dag_id_rejects_invalid_chars(#[case] id: &str, #[case] ch: char) {
    assert_eq!(
        DagId::new(id),
        Err(IdError::InvalidChar {
            kind: "DAG ID",
            id: id.to_owned(),
            ch,
            allowed: DAG_ID_ALLOWED
        })
    );
}

#[rstest]
#[case("extract")]
#[case("group.extract")]
#[case("outer.inner.load-2")]
fn task_id_accepts_valid_ids(#[case] id: &str) {
    assert_eq!(TaskId::new(id).unwrap().as_str(), id);
}

#[rstest]
#[case(".extract")]
#[case("extract.")]
#[case("group..extract")]
fn task_id_rejects_empty_parts(#[case] id: &str) {
    assert_eq!(
        TaskId::new(id),
        Err(IdError::EmptyPart { id: id.to_owned() })
    );
}

#[rstest]
#[case("a:b", ':')]
#[case("a/b", '/')]
#[case("a#b", '#')]
fn task_id_rejects_dag_only_chars(#[case] id: &str, #[case] ch: char) {
    assert_eq!(
        TaskId::new(id),
        Err(IdError::InvalidChar {
            kind: "task ID",
            id: id.to_owned(),
            ch,
            allowed: TASK_ID_ALLOWED
        })
    );
}

#[test]
fn task_id_rejects_empty() {
    assert_eq!(TaskId::new(""), Err(IdError::Empty { kind: "task ID" }));
}

#[test]
fn display_from_str_and_string_round_trip() {
    let dag: DagId = "sync".parse().unwrap();
    let task: TaskId = "g.load".parse().unwrap();
    assert_eq!(dag.to_string(), "sync");
    assert_eq!(task.to_string(), "g.load");
    assert_eq!(String::from(dag), "sync");
    assert_eq!(String::from(task), "g.load");
    assert_eq!(DagId::try_from("x".to_owned()).unwrap().as_str(), "x");
    assert_eq!(TaskId::try_from("y".to_owned()).unwrap().as_str(), "y");
    assert!("bad id".parse::<TaskId>().is_err());
}

#[test]
fn ids_serialize_as_plain_strings() {
    let task = TaskId::new("g.load").unwrap();
    assert_eq!(
        serde_json::to_value(&task).unwrap(),
        serde_json::json!("g.load")
    );
    let back: TaskId = serde_json::from_value(serde_json::json!("g.load")).unwrap();
    assert_eq!(back, task);
}

#[test]
fn deserializing_an_invalid_id_fails_with_the_validation_message() {
    let err = serde_json::from_value::<DagId>(serde_json::json!("bad id")).unwrap_err();
    assert!(
        err.to_string().contains("DAG ID `bad id` contains ` `"),
        "{err}"
    );
}

#[test]
fn error_messages_are_readable() {
    assert_eq!(
        IdError::Empty { kind: "task ID" }.to_string(),
        "task ID is empty"
    );
    assert_eq!(
        IdError::EmptyPart { id: "a..b".into() }.to_string(),
        "task ID `a..b` has an empty group or task name around `.`"
    );
    assert_eq!(
        IdError::TooLong {
            kind: "DAG ID",
            id: "x".into(),
            max: MAX_ID_LEN
        }
        .to_string(),
        format!("DAG ID `x` is longer than {MAX_ID_LEN} bytes")
    );
}

#[test]
fn schemas_describe_strings_with_the_validation_pattern() {
    let dag = serde_json::to_value(schema_for!(DagId)).unwrap();
    let task = serde_json::to_value(schema_for!(TaskId)).unwrap();
    let event = serde_json::to_value(schema_for!(EventName)).unwrap();
    assert_eq!(dag["type"], "string");
    assert_eq!(dag["maxLength"], MAX_ID_LEN);
    assert_eq!(dag["pattern"], r"^[A-Za-z0-9_.:/#-]+$");
    assert_eq!(task["pattern"], r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$");
    assert_eq!(dag["title"], "DagId");
    assert_eq!(event["maxLength"], MAX_EVENT_NAME_LEN);
    assert_eq!(event["pattern"], r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$");
}

#[rstest]
#[case(".")]
#[case("..")]
fn dag_id_rejects_a_url_dot_segment(#[case] id: &str) {
    // Decision 127 (B139): URL parsing removes `.` and `..` segments (`%2E` too), so the API
    // couldn't be asked about such a DAG.
    assert_eq!(
        DagId::new(id),
        Err(IdError::DotSegment { id: id.to_owned() })
    );
    // Dots within an ID are fine.
    assert!(DagId::new("...").is_ok());
    assert!(DagId::new("a/..").is_ok());
}

// Decision note 60: one rule for every event name, so any can go on a bus as it is.
#[rstest]
#[case("orders")]
#[case("orders.paid")]
#[case("a.b.c")]
#[case("----")]
#[case("__x--y__")]
#[case("Order_7-x.Paid")]
fn event_name_accepts_letters_digits_dash_underscore_and_dotted_segments(#[case] name: &str) {
    assert_eq!(EventName::new(name).unwrap().as_str(), name);
}

#[rstest]
#[case("orders:paid", ':')]
#[case("team/orders", '/')]
#[case("orders#1", '#')]
#[case("orders paid", ' ')]
#[case("zamówienie", 'ó')]
#[case("orders*", '*')]
fn event_name_rejects_other_characters_naming_the_character_and_the_set(
    #[case] name: &str,
    #[case] ch: char,
) {
    let error = EventName::new(name).unwrap_err();
    assert_eq!(
        error,
        IdError::InvalidChar {
            kind: "event name",
            id: name.to_owned(),
            ch,
            allowed: "ASCII letters, digits and `_ . -`",
        }
    );
    assert_eq!(
        error.to_string(),
        format!(
            "event name `{name}` contains `{ch}`; allowed are ASCII letters, digits and `_ . -`"
        )
    );
}

#[rstest]
#[case(".")]
#[case("..")]
#[case(".orders")]
#[case("orders.")]
#[case("orders..paid")]
fn event_name_rejects_an_empty_segment(#[case] name: &str) {
    let error = EventName::new(name).unwrap_err();
    assert_eq!(
        error,
        IdError::EmptySegment {
            name: name.to_owned()
        }
    );
    assert_eq!(
        error.to_string(),
        format!(
            "event name `{name}` has an empty segment: `.` separates segments, so it can't start \
             or end with `.` or hold `..`; allowed are ASCII letters, digits and `_ . -`"
        )
    );
}

#[test]
fn event_name_takes_at_most_200_bytes() {
    assert_eq!(MAX_EVENT_NAME_LEN, 200);
    assert!(EventName::new("a".repeat(MAX_EVENT_NAME_LEN)).is_ok());
    // Bytes, not characters, and the length before the characters, as in Python: 101
    // two-byte characters are 202 bytes.
    assert!(matches!(
        EventName::new("ó".repeat(101)),
        Err(IdError::TooLong { max: 200, .. })
    ));
    let long = "a".repeat(MAX_EVENT_NAME_LEN + 1);
    assert_eq!(
        EventName::new(long.clone()),
        Err(IdError::TooLong {
            kind: "event name",
            id: long.clone(),
            max: MAX_EVENT_NAME_LEN
        })
    );
    assert_eq!(
        IdError::TooLong {
            kind: "event name",
            id: "x".into(),
            max: MAX_EVENT_NAME_LEN
        }
        .to_string(),
        "event name `x` is longer than 200 bytes"
    );
}

#[test]
fn event_name_rejects_empty() {
    assert_eq!(
        EventName::new(""),
        Err(IdError::Empty { kind: "event name" })
    );
}

#[test]
fn deserializing_an_invalid_event_name_fails_with_the_rule() {
    let error = serde_json::from_value::<EventName>(serde_json::json!("a:b")).unwrap_err();
    assert!(
        error.to_string().contains("event name `a:b` contains `:`"),
        "{error}"
    );
}

/// Decision note 72: a prefix is whole segments of a name, ending with `.`.
#[rstest]
#[case("orders.", true)]
#[case("orders.eu.", true)]
#[case("orders", false)]
#[case(".", false)]
#[case("orders..", false)]
#[case(".orders.", false)]
#[case("orders:x.", false)]
fn an_event_prefix_is_whole_segments_ending_with_a_dot(#[case] prefix: &str, #[case] ok: bool) {
    assert_eq!(EventPrefix::new(prefix).is_ok(), ok, "{prefix}");
}

#[test]
fn an_event_prefix_matches_names_starting_with_its_segments() {
    let prefix = EventPrefix::new("orders.").unwrap();
    assert!(prefix.matches("orders.paid"));
    assert!(prefix.matches("orders.eu.paid"));
    assert!(!prefix.matches("ordersx"));
    assert!(!prefix.matches("orders"));
    assert_eq!(
        EventPrefix::new("orders").unwrap_err().to_string(),
        "event prefix `orders` doesn't end with `.`: a prefix is whole segments of a name \
         (`orders.` for `orders.paid`)"
    );
}

#[test]
fn a_dag_or_task_id_compares_with_its_string() {
    let dag = DagId::new("etl").unwrap();
    let task = TaskId::new("extract").unwrap();
    assert_eq!(dag, "etl");
    assert_eq!(dag, *"etl");
    assert_eq!(dag, "etl".to_owned());
    assert_eq!("etl", dag);
    assert_eq!(*"etl", dag);
    assert_eq!("etl".to_owned(), dag);
    assert_ne!(task, "load");
    assert_eq!("extract", task);
}

#[test]
fn a_uuid_is_its_canonical_form_in_any_case() {
    for good in [
        "0190a0a0-0000-7000-8000-00000000000a",
        "0190A0A0-0000-7000-8000-00000000000A",
    ] {
        assert!(is_uuid(good), "{good}");
    }
    for bad in [
        "",
        "0190a0a0000070008000000000000001",
        "{0190a0a0-0000-7000-8000-000000000001}",
        "0190a0a0-0000-7000-8000-00000000000g",
        "0190a0a0-0000-7000-80000-0000000000a",
        "0190a0a0-0000-7000-8000-00000000000é",
    ] {
        assert!(!is_uuid(bad), "{bad}");
    }
}
