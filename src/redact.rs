//! What never leaves the process: values under a sensitive key, and secrets inside any string.
//! The keys and the value patterns are the spec's contracts, read from the files it ships.

use crate::pattern::{Captures, Pattern, letters};
use crate::util::{IDENTITY_ATTRIBUTES, boundary};
use crate::{Map, Value};
use std::sync::OnceLock;

pub(crate) const MASK: &str = "[Filtered]";
/// A secret that straddles a limit is still seen whole: strings are cut this far past it first.
pub(crate) const SLACK: usize = 1024;

#[derive(Clone, Copy)]
enum Check {
    Credential,
    Luhn,
    Iban,
}

struct Rule {
    pattern: Pattern,
    replace: String,
    check: Option<Check>,
}

struct Contract {
    min_bytes: usize,
    rules: Vec<Rule>,
    keys: Vec<Vec<String>>,
}

fn contract() -> &'static Contract {
    static CONTRACT: OnceLock<Contract> = OnceLock::new();
    CONTRACT.get_or_init(|| {
        let patterns: Value = include_str!("../spec/contracts/redact-patterns.json").parse().unwrap_or_default();
        let keys: Value = include_str!("../spec/contracts/redacted-keys.json").parse().unwrap_or_default();
        let list = |v: &Value| v.as_array().cloned().unwrap_or_default();
        let rules = list(&patterns["patterns"]).into_iter().filter_map(|rule| {
            let check = match rule["check"].as_str() {
                None => None,
                Some("credential") => Some(Check::Credential),
                Some("luhn") => Some(Check::Luhn),
                Some("iban_mod97") => Some(Check::Iban),
                Some(_) => return None,
            };
            let pattern = Pattern::new(rule["pattern"].as_str()?, rule["flags"].as_str()?.contains('i'))?;
            Some(Rule { pattern, replace: rule["replace"].as_str()?.to_owned(), check })
        });
        Contract {
            min_bytes: patterns["minBytes"].as_i64().unwrap_or(8) as usize,
            rules: rules.collect(),
            keys: list(&keys["keys"]).iter().filter_map(Value::as_str).map(words).collect(),
        }
    })
}

/// A key as lowercase words: split at `_`, `-`, `.`, spaces and case boundaries, an acronym
/// being its own word (`AWSSecretKey` is `aws secret key`).
fn words(key: &str) -> Vec<String> {
    let chars: Vec<char> = key.chars().collect();
    let mut out = vec![String::new()];
    for (i, &c) in chars.iter().enumerate() {
        let prev = i.checked_sub(1).map(|j| chars[j]);
        let next = chars.get(i + 1);
        if matches!(c, '_' | '-' | '.') || c.is_whitespace() {
            out.push(String::new());
            continue;
        }
        if c.is_uppercase()
            && (prev.is_some_and(|p| p.is_lowercase() || p.is_ascii_digit())
                || prev.is_some_and(char::is_uppercase) && next.is_some_and(|n| n.is_lowercase()))
        {
            out.push(String::new());
        }
        if let Some(word) = out.last_mut() {
            word.extend(c.to_lowercase());
        }
    }
    out.retain(|w| !w.is_empty());
    out
}

fn passes(check: Check, text: &str, caps: &Captures) -> bool {
    let found = &text[caps[0]..caps[1]];
    match check {
        Check::Credential => {
            if caps[4] == usize::MAX {
                return false;
            }
            let token = &text.as_bytes()[caps[4]..caps[5]];
            token.iter().any(|b| b.is_ascii_digit() || b"._~+/=-".contains(b))
                || (token.iter().skip(1).any(u8::is_ascii_uppercase) && token.iter().any(u8::is_ascii_lowercase))
        }
        Check::Luhn => {
            let (before, after) = (&text.as_bytes()[..caps[0]], &text.as_bytes()[caps[1]..]);
            let decimal = matches!(before, [.., d, b'.'] if d.is_ascii_digit())
                || matches!(after, [b'.', d, ..] if d.is_ascii_digit());
            let digits: Vec<u32> = found.bytes().filter(u8::is_ascii_digit).map(|b| u32::from(b - b'0')).collect();
            let sum: u32 =
                digits.iter().rev().enumerate().map(|(i, d)| if i % 2 == 1 { d * 2 % 10 + d / 5 } else { *d }).sum();
            !decimal && (13..=19).contains(&digits.len()) && sum.is_multiple_of(10)
        }
        Check::Iban => {
            let iban: Vec<u8> = found.bytes().filter(|b| *b != b' ').collect();
            (15..=34).contains(&iban.len())
                && iban[4..].iter().chain(&iban[..4]).fold(0u32, |rest, b| match b {
                    b'0'..=b'9' => (rest * 10 + u32::from(b - b'0')) % 97,
                    _ => (rest * 100 + u32::from(b.to_ascii_uppercase() - b'A') + 10) % 97,
                }) == 1
        }
    }
}

fn apply(rule: &Rule, text: &str) -> Option<String> {
    let mut out: Option<String> = None;
    let (mut copied, mut from) = (0, 0);
    while let Some(caps) = rule.pattern.find(text, from) {
        let (start, end) = (caps[0], caps[1]);
        if rule.check.is_none_or(|check| passes(check, text, &caps)) {
            let out = out.get_or_insert_with(|| String::with_capacity(text.len()));
            out.push_str(&text[copied..start]);
            match rule.replace.strip_prefix("$1") {
                Some(rest) if caps[2] != usize::MAX => {
                    out.push_str(&text[caps[2]..caps[3]]);
                    out.push_str(rest);
                }
                Some(rest) => out.push_str(rest),
                None => out.push_str(&rule.replace),
            }
            copied = end;
        }
        if end >= text.len() {
            break;
        }
        from = if end > start { end } else { end + text[end..].chars().next().map_or(1, char::len_utf8) };
    }
    out.map(|mut out| {
        out.push_str(&text[copied..]);
        out
    })
}

/// One client's redaction: the contract, its `redacted_keys` and the literal secrets it knows.
pub(crate) struct Redactor {
    keys: Vec<Vec<String>>,
    key_patterns: Vec<Pattern>,
    values: Vec<String>,
}

impl Redactor {
    /// The redactor, and the `redacted_keys` entries written as a pattern this crate cannot run.
    pub(crate) fn new(keys: &[String]) -> (Redactor, Vec<String>) {
        let mut redactor = Redactor { keys: Vec::new(), key_patterns: Vec::new(), values: Vec::new() };
        let mut refused = Vec::new();
        for key in keys {
            let pattern = key.strip_prefix('/').and_then(|rest| rest.rsplit_once('/'));
            match pattern {
                Some((source, flags)) => match Pattern::new(source, flags.contains('i')) {
                    Some(pattern) => redactor.key_patterns.push(pattern),
                    None => refused.push(key.clone()),
                },
                None => redactor.keys.push(words(key)),
            }
        }
        redactor.keys.retain(|run| !run.is_empty());
        (redactor, refused)
    }

    /// Literal secrets, replaced wherever they appear. One under the contract's `minBytes` is not a secret.
    pub(crate) fn add_values(&mut self, values: impl IntoIterator<Item = String>) {
        self.values.extend(values.into_iter().filter(|v| v.len() >= contract().min_bytes));
        self.values.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        self.values.dedup();
    }

    /// Whether a value under `key` is sent as `[Filtered]`.
    pub(crate) fn key(&self, key: &str) -> bool {
        let found = words(key);
        contract().keys.iter().chain(&self.keys).any(|run| found.windows(run.len()).any(|w| w == run))
            || self.key_patterns.iter().any(|p| p.is_match(key))
    }

    /// `text` without the secrets it holds; `None` when it holds none.
    pub(crate) fn text(&self, text: &str) -> Option<String> {
        let mut out: Option<String> = None;
        for value in &self.values {
            let now = out.as_deref().unwrap_or(text);
            if now.len() >= value.len() && now.contains(value.as_str()) {
                out = Some(now.replace(value.as_str(), MASK));
            }
        }
        let contract = contract();
        if out.as_deref().unwrap_or(text).len() < contract.min_bytes {
            return out;
        }
        let mut seen = letters(out.as_deref().unwrap_or(text));
        for rule in &contract.rules {
            let now = out.as_deref().unwrap_or(text);
            if rule.pattern.may_match(seen, now)
                && let Some(changed) = apply(rule, now)
            {
                seen = letters(&changed);
                out = Some(changed);
            }
        }
        out
    }

    pub(crate) fn string(&self, text: &mut String) {
        if let Some(changed) = self.text(text) {
            *text = changed;
        }
    }

    /// `text` redacted and cut to `max` bytes, on a character.
    pub(crate) fn cut(&self, text: &mut String, max: usize) {
        text.truncate(boundary(text, max.saturating_add(SLACK)));
        self.string(text);
        text.truncate(boundary(text, max));
    }

    /// Every value under a sensitive key becomes `[Filtered]`, and every string loses its secrets
    /// and is cut to `max` bytes, at every depth. Keys stay as they are.
    pub(crate) fn finish(&self, value: &mut Value, max: usize) {
        match value {
            Value::String(text) => self.cut(text, max),
            Value::Object(map) => self.finish_map(map, max),
            Value::Array(items) => items.iter_mut().for_each(|v| self.finish(v, max)),
            _ => {}
        }
    }

    pub(crate) fn finish_map(&self, map: &mut Map<String, Value>, max: usize) {
        for (key, value) in map.iter_mut() {
            if self.key(key) {
                *value = Value::String(MASK.into());
            } else {
                self.finish(value, max);
            }
        }
    }

    /// A span no hook will see, before it is written: what [`finish_otlp`](Self::finish_otlp)
    /// does to the record built from it.
    pub(crate) fn finish_span(&self, name: &mut String, attributes: &mut Map<String, Value>) {
        self.cut(name, limits().name);
        while attributes.len() > limits().attributes {
            attributes.pop_last();
        }
        for (key, value) in attributes.iter_mut() {
            if IDENTITY_ATTRIBUTES.contains(&key.as_str()) {
                continue;
            }
            if self.key(key) {
                *value = Value::String(MASK.into());
                continue;
            }
            if matches!(value, Value::Array(_) | Value::Object(_)) {
                *value = Value::String(value.to_string());
            }
            if let Value::String(text) = value {
                reduce(key, text);
                self.cut(text, if LONG_KEYS.contains(&key.as_str()) { limits().long_value } else { limits().value });
            }
        }
    }

    /// An OTLP record after its hook: the name or body and every attribute value, except the
    /// record's own `user.id`, `session.id` and `device.id`, which link it to a person.
    pub(crate) fn finish_otlp(&self, record: &mut Value) {
        let Some(record) = record.as_object_mut() else { return };
        if let Some(Value::String(name)) = record.get_mut("name") {
            self.cut(name, limits().name);
        }
        if let Some(Value::String(body)) =
            record.get_mut("body").and_then(Value::as_object_mut).and_then(|b| b.get_mut("stringValue"))
        {
            self.cut(body, limits().body);
        }
        let Some(attributes) = record.get_mut("attributes").and_then(Value::as_array_mut) else { return };
        attributes.truncate(limits().attributes);
        for attribute in attributes {
            let key = attribute["key"].as_str().unwrap_or("").to_owned();
            if IDENTITY_ATTRIBUTES.contains(&key.as_str()) {
                continue;
            }
            let Some(value) = attribute.as_object_mut().and_then(|a| a.get_mut("value")) else { continue };
            if self.key(&key) {
                *value = crate::json!({ "stringValue": MASK });
            } else if let Some(Value::String(text)) = value.as_object_mut().and_then(|v| v.get_mut("stringValue")) {
                reduce(&key, text);
                self.cut(text, if LONG_KEYS.contains(&key.as_str()) { limits().long_value } else { limits().value });
            }
        }
    }
}

/// URL attributes reduced as SPEC section 19.5 says, whoever made the span.
fn reduce(key: &str, text: &mut String) {
    match key {
        "url.full" | "http.url" => *text = crate::trace::reduce_url(text),
        "url.path" | "http.target" => *text = crate::trace::reduce_path(text),
        _ => {}
    }
}

/// Attributes whose values may be long (`limits.json` `otlp.longValueKeys`).
pub(crate) const LONG_KEYS: [&str; 3] = ["exception.stacktrace", "db.query.text", "db.statement"];

/// The OTLP limits of `limits.json`.
pub(crate) struct Limits {
    pub attributes: usize,
    pub value: usize,
    pub long_value: usize,
    pub body: usize,
    pub name: usize,
    pub depth: usize,
}

pub(crate) fn limits() -> &'static Limits {
    static LIMITS: OnceLock<Limits> = OnceLock::new();
    LIMITS.get_or_init(|| {
        let file: Value = include_str!("../spec/contracts/limits.json").parse().unwrap_or_default();
        let of = |name: &str| file["otlp"][name].as_i64().unwrap_or(0) as usize;
        Limits {
            attributes: of("maxAttributes"),
            value: of("maxValueBytes"),
            long_value: of("maxLongValueBytes"),
            body: of("maxBodyTextBytes"),
            name: of("maxNameBytes"),
            depth: of("maxDepth"),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cases(kind: &str) -> Vec<Value> {
        let fixture: Value = include_str!("../spec/fixtures/privacy.json").parse().unwrap();
        let cases: Vec<Value> =
            fixture["cases"].as_array().unwrap().iter().filter(|c| c["kind"] == kind).cloned().collect();
        assert!(!cases.is_empty(), "{kind}");
        cases
    }

    fn strings(value: &Value) -> Vec<String> {
        value.as_array().map(|a| a.iter().filter_map(Value::as_str).map(str::to_owned).collect()).unwrap_or_default()
    }

    #[test]
    fn the_contract_compiles_whole() {
        let source: Value = include_str!("../spec/contracts/redact-patterns.json").parse().unwrap();
        assert_eq!(contract().rules.len(), source["patterns"].as_array().unwrap().len());
        assert_eq!(source["mask"], MASK);
        assert!(contract().keys.len() > 30);
        let file: Value = include_str!("../spec/contracts/limits.json").parse().unwrap();
        assert_eq!(crate::json!(LONG_KEYS), file["otlp"]["longValueKeys"]);
        assert_eq!((limits().value, limits().long_value, limits().body), (2048, 16384, 32768));
    }

    #[test]
    fn privacy_fixture_text() {
        for case in cases("text") {
            let (mut redactor, _) = Redactor::new(&[]);
            redactor.add_values(strings(&case["redactValues"]));
            let text = case["in"].as_str().unwrap();
            let out = redactor.text(text).unwrap_or_else(|| text.to_owned());
            assert_eq!(out, case["out"].as_str().unwrap(), "{}", case["name"]);
        }
    }

    #[test]
    fn privacy_fixture_keys() {
        // A `framework` case reads a Rails, Laravel, Symfony or Django filter list; none runs in Rust.
        for case in cases("key").into_iter().filter(|c| c.get("framework").is_none()) {
            let (redactor, refused) = Redactor::new(&strings(&case["redactedKeys"]));
            assert!(refused.is_empty(), "{}", case["name"]);
            assert_eq!(redactor.key(case["in"].as_str().unwrap()), case["filtered"] == true, "{}", case["name"]);
        }
    }

    #[test]
    fn a_secret_across_the_limit_is_removed_before_the_cut() {
        let (redactor, _) = Redactor::new(&[]);
        let mut text = format!("{} eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig", "x".repeat(240));
        redactor.cut(&mut text, 255);
        assert_eq!(text, format!("{} [Filtered]", "x".repeat(240)));
        let mut text = String::from("ééé");
        redactor.cut(&mut text, 3);
        assert_eq!(text, "é");
    }

    #[test]
    fn a_pattern_this_crate_cannot_run_is_named() {
        let (_, refused) = Redactor::new(&["/(?=x)/".into(), "plan code".into()]);
        assert_eq!(refused, ["/(?=x)/"]);
    }
}
