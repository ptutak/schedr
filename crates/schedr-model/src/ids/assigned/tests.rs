use std::collections::HashMap;

use super::*;

#[test]
fn an_assigned_id_serializes_as_its_string() {
    let id = RunId::new("9b1c3f0e-1111-4222-8333-444455556666");
    assert_eq!(
        serde_json::to_string(&id).unwrap(),
        "\"9b1c3f0e-1111-4222-8333-444455556666\""
    );
    let back: RunId = serde_json::from_str("\"9b1c3f0e-1111-4222-8333-444455556666\"").unwrap();
    assert_eq!(back, id);
}

#[test]
fn an_assigned_ids_schema_is_a_plain_string() {
    let schema = schemars::schema_for!(WorkerId);
    let value = serde_json::to_value(&schema).unwrap();
    assert_eq!(value["type"], "string", "{value}");
    assert!(value.get("pattern").is_none(), "{value}");
}

#[test]
fn a_map_of_assigned_ids_is_looked_up_by_a_str() {
    let mut map = HashMap::new();
    map.insert(WorkerId::new("w1"), 1);
    assert_eq!(map.get("w1"), Some(&1));
    assert_eq!(map.get("w2"), None);
}

#[test]
fn an_assigned_id_shows_and_gives_back_its_string() {
    let id = AttemptId::from("a-1");
    assert_eq!(id.to_string(), "a-1");
    assert_eq!(id.as_str(), "a-1");
    let as_ref: &str = id.as_ref();
    assert_eq!(as_ref, "a-1");
    assert_eq!(id.clone().into_string(), "a-1");
    assert_eq!(String::from(id.clone()), "a-1");
    assert_eq!(AttemptId::from("a-1".to_owned()), id);
}

#[test]
fn an_assigned_id_compares_with_a_string() {
    let id = TaskInstanceId::new("t-1");
    let owned = "t-1".to_owned();
    assert_eq!(id, "t-1");
    assert_eq!(id, *"t-1");
    assert_eq!(id, owned);
    assert_ne!(id, "t-2");
    assert_eq!("t-1".to_owned(), id);
    assert_eq!(*"t-1", id);
    assert_eq!("t-1", id);
    assert!(TriggerInstanceId::new("a") < TriggerInstanceId::new("b"));
}

#[test]
fn an_assigned_id_compares_with_a_reference_and_may_be_empty() {
    let id = WorkerId::new("w1");
    let same = WorkerId::new("w1");
    assert_eq!(id, &same);
    assert_ne!(id, &WorkerId::new("w2"));
    assert!(!id.is_empty());
    assert!(WorkerId::new(String::new()).is_empty());
}
