use pretty_assertions::assert_eq;

use super::*;

fn of(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn annotations_are_read_and_written_as_one_object() {
    let given = of(&[("trace.id", "ab12"), ("hop", "")]);
    let annotations = Annotations::new(given).unwrap();
    let json = serde_json::to_string(&annotations).unwrap();
    assert_eq!(json, r#"{"hop":"","trace.id":"ab12"}"#);
    assert_eq!(
        serde_json::from_str::<Annotations>(&json).unwrap(),
        annotations
    );
    let pairs: Vec<_> = annotations.iter().collect();
    assert_eq!(pairs, [("hop", ""), ("trace.id", "ab12")]);
    assert!(NONE.is_empty());
}

#[test]
fn an_annotation_over_a_limit_is_refused_naming_it() {
    let many = (0..=MOST)
        .map(|i| (format!("k{i}"), String::new()))
        .collect();
    assert_eq!(
        Annotations::new(many).unwrap_err(),
        "33 annotations, over the 32 allowed"
    );
    let longest = "x".repeat(VALUE_MOST);
    Annotations::new(of(&[("k", &longest)])).unwrap();
    for (key, value, message) in [
        (
            "k",
            format!("{longest}x"),
            "annotation `k`: its value is 1025 bytes, over the 1024",
        ),
        (
            "k",
            "a\0b".to_owned(),
            "annotation `k`: text containing NUL",
        ),
        ("", String::new(), "annotation ``: event name is empty"),
        ("a b", String::new(), "annotation `a b`: "),
        ("a..b", String::new(), "annotation `a..b`: "),
    ] {
        let error = Annotations::new(of(&[(key, &value)])).unwrap_err();
        assert!(error.contains(message), "{error}");
        assert!(!error.contains("xxx"), "never the value: {error}");
    }
    let error = serde_json::from_str::<Annotations>(r#"{"a b": ""}"#).unwrap_err();
    assert!(error.to_string().contains("annotation `a b`"), "{error}");
}

#[test]
fn annotations_are_read_from_a_command_lines_pairs() {
    let pairs = |texts: &[&str]| {
        let texts: Vec<String> = texts.iter().map(|t| (*t).to_owned()).collect();
        Annotations::from_pairs(&texts)
    };
    assert_eq!(
        pairs(&["trace.id=a=b", "hop="]).unwrap(),
        Annotations::new(of(&[("trace.id", "a=b"), ("hop", "")])).unwrap()
    );
    for (given, message) in [
        (vec!["trace"], "annotation `trace`: give `key=value`"),
        (vec!["a=1", "a=2"], "annotation `a` is given twice"),
        (vec!["=1"], "event name is empty"),
    ] {
        let error = pairs(&given).unwrap_err();
        assert!(error.contains(message), "{error}");
    }
}
