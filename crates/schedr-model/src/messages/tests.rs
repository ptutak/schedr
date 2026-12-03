use pretty_assertions::assert_eq;
use rstest::rstest;

use super::*;

use super::cases::{CASES, ORIGINS, accepts};

/// Decision notes 57 and 75: what each form takes of each origin, from the table every copy of
/// the rule is tested against; an event posted here is always taken.
#[test]
fn each_form_takes_what_it_says() {
    for (forms, want) in CASES {
        let accepts = accepts(forms);
        let taken = ORIGINS.map(|origin| accepts.takes(&origin));
        assert_eq!(taken, *want, "{forms:?}");
    }
}

#[rstest]
#[case("*/*", "write Messages.TRUSTED")]
#[case("prod eu", "isn't a sender")]
#[case("a/b/c", "isn't a sender")]
#[case("", "isn't a sender")]
#[case("*", "isn't a sender")]
#[case("acme-eu/", "isn't a sender")]
fn a_form_that_isnt_one_is_refused_naming_the_forms(#[case] text: &str, #[case] says: &str) {
    let error = SenderForm::new(text).unwrap_err();
    assert!(error.contains(says), "{text}: {error}");
}

#[test]
fn messages_read_and_write_as_tagged_json_the_default_left_out() {
    let accepts = accepts(&["OWN", "acme-eu/*"]);
    let json = serde_json::to_value(&accepts).unwrap();
    assert_eq!(json, serde_json::json!(["own", {"sender": "acme-eu/*"}]));
    assert_eq!(serde_json::from_value::<Accepts>(json).unwrap(), accepts);
    assert!(Accepts::default().is_default());
    assert!(!Accepts(Vec::new()).takes_messages());
    let bad = serde_json::from_value::<Accepts>(serde_json::json!([{"sender": "*/*"}]));
    assert!(bad.unwrap_err().to_string().contains("Messages.TRUSTED"));
}

#[test]
fn verified_is_local_or_with_a_sender() {
    let [local, own, other, unverified] = ORIGINS;
    assert!(local.verified());
    assert!(own.verified());
    assert!(other.verified());
    assert!(!unverified.verified());
}
