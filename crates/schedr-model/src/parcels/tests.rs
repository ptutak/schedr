use super::{Address, SenderPattern, accepted, check_depot};

#[test]
fn an_address_is_a_federation_and_a_sender_with_no_wildcard() {
    let address = Address::new("acme-eu/prod-eu").expect("an address");
    assert_eq!(address.parts(), ("acme-eu", "prod-eu"));
    for bad in [
        "prod-eu",
        "acme-eu/*",
        "*/prod-eu",
        "*/*",
        "a/b/c",
        "/x",
        "x/",
        "a b/c",
    ] {
        let why = Address::new(bad).expect_err(bad);
        assert!(why.contains("federation/sender"), "{why}");
    }
}

#[test]
fn an_address_reads_from_json_only_when_valid() {
    let read: Address = serde_json::from_str("\"acme/us\"").expect("valid");
    assert_eq!(read.as_str(), "acme/us");
    assert!(serde_json::from_str::<Address>("\"us\"").is_err());
}

#[test]
fn each_sender_pattern_matches_what_it_says() {
    let cases = [
        ("acme-us/prod-us", ("acme-us", "prod-us"), true),
        ("acme-us/prod-us", ("acme-us", "dev-us"), false),
        ("acme-us/*", ("acme-us", "dev-us"), true),
        ("acme-us/*", ("other", "dev-us"), false),
        ("*/prod-us", ("other", "prod-us"), true),
        ("*/prod-us", ("other", "dev"), false),
        ("*/*", ("anyone", "any"), true),
    ];
    for (pattern, (federation, sender), expected) in cases {
        let pattern = SenderPattern::new(pattern).expect(pattern);
        assert_eq!(
            pattern.matches(federation, sender),
            expected,
            "{pattern} {federation}/{sender}"
        );
    }
}

#[test]
fn a_sender_pattern_refuses_a_bare_name_and_bad_names() {
    for bad in ["prod-us", "", "acme/", "/x", "a b/c", "acme/pro d"] {
        let why = SenderPattern::new(bad).expect_err(bad);
        assert!(why.contains("`*/*`"), "{why}");
    }
}

#[test]
fn any_of_the_patterns_accepts() {
    let patterns = [
        SenderPattern::new("a/x").expect("valid"),
        SenderPattern::new("*/y").expect("valid"),
    ];
    assert!(accepted(&patterns, "a", "x"));
    assert!(accepted(&patterns, "b", "y"));
    assert!(!accepted(&patterns, "b", "x"));
    assert!(!accepted(&[], "a", "x"));
}

#[test]
fn a_depot_is_named_as_an_event() {
    assert!(check_depot("orders").is_ok());
    assert!(check_depot("orders.eu").is_ok());
    for bad in ["", ".orders", "orders.", "a..b", "or*ders", "a/b"] {
        let why = check_depot(bad).expect_err(bad);
        assert!(why.contains("depot"), "{why}");
    }
}
