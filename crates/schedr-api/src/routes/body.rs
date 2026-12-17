//! Request bodies, forms and IDs read, and their errors said plainly.

use schedr_model::RunId;

use super::ApiError;

/// Run and command IDs are UUIDs, `8-4-4-4-12` hex digits; anything else can't exist (and
/// Postgres would refuse it). Lowercased, as schedr writes them: Postgres compares UUIDs
/// whatever their case, SQLite compares the text, and commands name runs in JSON (text on both).
pub(super) fn parse_uuid(text: &str, what: &str) -> Result<String, ApiError> {
    let canonical = text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        });
    if canonical {
        Ok(text.to_ascii_lowercase())
    } else {
        Err(ApiError::BadRequest(format!("`{text}` isn't a {what} ID")))
    }
}

/// A run's ID, as [`parse_uuid`] reads it.
pub(super) fn parse_run_id(text: &str) -> Result<RunId, ApiError> {
    parse_uuid(text, "run").map(RunId::new)
}

/// A JSON body that may be left out (then the request's defaults apply).
pub(super) fn optional_body<T: Default + serde::de::DeserializeOwned>(
    body: &[u8],
) -> Result<T, ApiError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    read_body(body).map_err(|why| ApiError::BadRequest(format!("invalid body: {why}")))
}

/// A JSON body read as `T`, or why it can't be, without any value from it ([`body_error`]).
pub(crate) fn read_body<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    let mut reader = serde_json::Deserializer::from_slice(body);
    let value = serde_path_to_error::deserialize(&mut reader)
        .map_err(|error| body_error(error.inner(), Some(error.path())))?;
    reader.end().map_err(|error| body_error(&error, None))?;
    Ok(value)
}

/// Why a JSON body can't be read, without any value from it (decision 134): serde's message
/// with the quoted and backticked values taken out, then masked as text. A message of a
/// type's own (a timestamp's parser quoting the input, B220) is replaced: only serde's own
/// forms are known not to hold more of the value. A data error names the field (`path`): a
/// typed one, as only `params` holds keys of the client's, and its values (any JSON) fail as
/// syntax, never as data.
pub(super) fn body_error(
    error: &serde_json::Error,
    path: Option<&serde_path_to_error::Path>,
) -> String {
    let text = error.to_string();
    let at =
        (error.line() != 0).then(|| format!(" at line {} column {}", error.line(), error.column()));
    let message = at
        .as_deref()
        .and_then(|at| text.strip_suffix(at))
        .unwrap_or(&text);
    let data = error.classify() == serde_json::error::Category::Data;
    let own = data && !serde_form(message);
    let message = if own {
        "a value isn't valid here"
    } else {
        message
    };
    let field = path
        .filter(|path| data && path.iter().next().is_some())
        .map(|path| format!("`{path}`: "))
        .unwrap_or_default();
    let shown = format!("{field}{message}{}", at.unwrap_or_default());
    // The backticked values first: one may hold a `"` (an unknown variant's, unescaped).
    schedr_config::masked::mask_text(&without_quoted(&without_values(&shown)))
}

/// Whether `message` has the whole form of one of serde's own data errors, not just its
/// start (B224: a type's own `invalid value: {value}` would pass a check of the start). An
/// invalid type or value names the kind of value found the way serde does (`Unexpected`), a
/// value of it in backticks or, a string, in quotes, which are hidden after.
pub(super) fn serde_form(message: &str) -> bool {
    /// `Unexpected`'s forms holding no value.
    const WORDS: [&str; 12] = [
        "byte array",
        "unit value",
        "Option value",
        "newtype struct",
        "sequence",
        "map",
        "enum",
        "unit variant",
        "newtype variant",
        "tuple variant",
        "struct variant",
        "null",
    ];
    /// Those holding one, in backticks.
    const VALUES: [&str; 4] = ["integer `", "floating point `", "boolean `", "character `"];
    // What follows a value: serde's `, expected `, then what the type says it expects, its
    // author's text (`u8`, `a map`), not the client's: the rest of such a message can't be
    // told from a type's own more exactly than that.
    let expected = |rest: &str| rest.starts_with(", expected ");
    let found = message
        .strip_prefix("invalid type: ")
        .or_else(|| message.strip_prefix("invalid value: "));
    if let Some(found) = found {
        if WORDS
            .iter()
            .any(|word| found.strip_prefix(word).is_some_and(expected))
        {
            return true;
        }
        // A string, as Rust's `Debug` quotes it (`"` and `\` escaped).
        if let Some(quoted) = found.strip_prefix("string \"") {
            return closing_quote(quoted).is_some_and(|end| expected(&quoted[end + 1..]));
        }
        return VALUES.iter().any(|kind| {
            found
                .strip_prefix(kind)
                .is_some_and(|rest| rest.find('`').is_some_and(|end| expected(&rest[end + 1..])))
        });
    }
    if let Some(length) = message.strip_prefix("invalid length ") {
        let digits = length.bytes().take_while(u8::is_ascii_digit).count();
        return digits > 0 && expected(&length[digits..]);
    }
    // `missing field`, `duplicate field`: the name, and the end. `unknown field`, `unknown
    // variant`: the name (or the value, which may hold a backtick), then serde's list of what
    // it knows, backticked names only, or that there are none.
    for known in ["missing field `", "duplicate field `"] {
        if let Some(rest) = message.strip_prefix(known) {
            return rest.find('`').is_some_and(|end| end + 1 == rest.len());
        }
    }
    let unknown = message
        .strip_prefix("unknown field `")
        .map(|rest| (rest, rest.find('`')))
        .or_else(|| {
            message.strip_prefix(UNKNOWN_VARIANT).map(|rest| {
                let end = [UNKNOWN_VARIANT_END, "`, there are no variants"]
                    .iter()
                    .filter_map(|after| rest.rfind(after))
                    .max();
                (rest, end)
            })
        });
    unknown.is_some_and(|(rest, end)| end.is_some_and(|end| serde_list(&rest[end + 1..])))
}

/// Whether `rest` is serde's list of the fields or variants a type knows, after a name:
/// "expected" and one backticked name, two joined by "or", or "one of" and three or more
/// separated by commas; or that there are none.
pub(super) fn serde_list(rest: &str) -> bool {
    if matches!(rest, ", there are no fields" | ", there are no variants") {
        return true;
    }
    let Some(names) = rest
        .strip_prefix(", expected one of ")
        .or_else(|| rest.strip_prefix(", expected "))
    else {
        return false;
    };
    let one = |name: &str| {
        name.len() >= 2
            && name.starts_with('`')
            && name.ends_with('`')
            && !name[1..name.len() - 1].contains('`')
    };
    // serde's two names are `a` or `b`; three or more, a list.
    names
        .split_once(" or ")
        .map_or_else(|| names.split(", ").all(one), |(a, b)| one(a) && one(b))
}

/// Where a string Rust's `Debug` quoted ends: its closing `"`, after `\` escapes.
pub(super) fn closing_quote(quoted: &str) -> Option<usize> {
    let mut escaped = false;
    for (at, c) in quoted.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' => escaped = true,
            '"' => return Some(at),
            _ => {}
        }
    }
    None
}

/// What follows an unknown variant's value: serde's list of the type's variants.
pub(super) const UNKNOWN_VARIANT_END: &str = "`, expected";

/// The kinds serde shows a value of in backticks (``integer `5` ``, decision 134, B194; an
/// unknown variant's, B196); names it puts in backticks (``unknown field `x` ``) stay.
pub(super) const BACKTICKED_VALUES: [&str; 5] = [
    "integer `",
    "floating point `",
    "boolean `",
    "character `",
    UNKNOWN_VARIANT,
];

/// How serde names an enum's value it doesn't know.
pub(super) const UNKNOWN_VARIANT: &str = "unknown variant `";

/// `text` with each value serde shows in backticks as `` `…` ``.
pub(super) fn without_values(text: &str) -> String {
    let mut out = text.to_owned();
    for kind in BACKTICKED_VALUES {
        let mut from = 0;
        while let Some(at) = out[from..].find(kind) {
            let start = from + at + kind.len();
            // An unknown variant's value may hold a backtick (serde doesn't escape it): to the
            // last of serde's own words after it, which name only the type's variants.
            let end = if kind == UNKNOWN_VARIANT {
                [UNKNOWN_VARIANT_END, "`, there are no variants"]
                    .iter()
                    .filter_map(|after| out[start..].rfind(after))
                    .max()
            } else {
                out[start..].find('`')
            };
            let Some(length) = end else {
                break;
            };
            out.replace_range(start..start + length, "…");
            from = start + '…'.len_utf8() + 1;
        }
    }
    out
}

/// `text` with each double-quoted part (a value from the body, which may be a secret) as
/// `"…"`; names stay (serde quotes them in backticks), to be masked as texts.
pub(super) fn without_quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '"' {
            out.push(c);
            continue;
        }
        out.push_str("\"…\"");
        let mut escaped = false;
        for c in chars.by_ref() {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => break,
                _ => {}
            }
        }
    }
    out
}

/// Parameters with a NUL in some text, refused here: the command's storage would replace it
/// (decision 114), and the master would see other values than those given.
pub(super) fn refuse_nul(
    params: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Result<(), ApiError> {
    if let Some(params) = params
        && schedr_model::params::nul_at(&serde_json::Value::Object(params.clone())).is_some()
    {
        return Err(ApiError::BadRequest(
            "params: text containing NUL (\\u0000) can't be stored".to_owned(),
        ));
    }
    Ok(())
}
