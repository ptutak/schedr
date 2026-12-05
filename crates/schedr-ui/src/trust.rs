//! Trust between federations as both maps draw it (decision note 98): no lines, but an outline
//! around the federations joined by trust both ways, directly or through others.

use std::collections::{BTreeMap, BTreeSet};

/// The federations joined by trust both ways, directly or through others: from what each
/// federation trusts (`trusts`, by name), each group of two or more, its names sorted, the
/// groups in their first name's order. A federation trusting itself, or one trusting another
/// that doesn't trust it back, joins nothing.
#[must_use]
pub fn groups(trusts: &BTreeMap<String, BTreeSet<String>>) -> Vec<BTreeSet<String>> {
    let both = |a: &str, b: &str| {
        a != b
            && trusts.get(a).is_some_and(|t| t.contains(b))
            && trusts.get(b).is_some_and(|t| t.contains(a))
    };
    let mut names: BTreeSet<&str> = trusts.keys().map(String::as_str).collect();
    names.extend(trusts.values().flatten().map(String::as_str));
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut out = Vec::new();
    for start in &names {
        if !seen.insert(start) {
            continue;
        }
        let mut group = BTreeSet::from([(*start).to_owned()]);
        let mut next = vec![*start];
        while let Some(at) = next.pop() {
            for other in &names {
                if !seen.contains(other) && both(at, other) {
                    seen.insert(other);
                    group.insert((*other).to_owned());
                    next.push(other);
                }
            }
        }
        if group.len() > 1 {
            out.push(group);
        }
    }
    out
}

/// Where `federation` sorts so a group's federations sit side by side: its group's place, then
/// its name; a federation in no group after every group.
#[must_use]
pub fn order_key(groups: &[BTreeSet<String>], federation: &str) -> (usize, String) {
    let at = groups
        .iter()
        .position(|g| g.contains(federation))
        .unwrap_or(groups.len());
    (at, federation.to_owned())
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    fn trusts(pairs: &[(&str, &[&str])]) -> BTreeMap<String, BTreeSet<String>> {
        pairs
            .iter()
            .map(|(a, b)| ((*a).to_owned(), b.iter().map(|s| (*s).to_owned()).collect()))
            .collect()
    }

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn federations_trusting_both_ways_directly_or_through_others_are_one_group() {
        let t = trusts(&[
            ("acme", &["globex"]),
            ("globex", &["acme", "initech"]),
            ("initech", &["globex"]),
            // One way only: joins nothing.
            ("umbrella", &["acme"]),
            ("hooli", &["hooli", "pied"]),
            ("pied", &["hooli"]),
        ]);
        assert_eq!(
            groups(&t),
            [set(&["acme", "globex", "initech"]), set(&["hooli", "pied"])]
        );
        let g = groups(&t);
        assert_eq!(order_key(&g, "initech"), (0, "initech".to_owned()));
        assert_eq!(order_key(&g, "pied"), (1, "pied".to_owned()));
        assert_eq!(order_key(&g, "umbrella"), (2, "umbrella".to_owned()));
    }

    #[test]
    fn no_trust_both_ways_no_group() {
        assert_eq!(
            groups(&trusts(&[("a", &["b"]), ("b", &[]), ("c", &["c"])])),
            Vec::<BTreeSet<String>>::new()
        );
    }
}
