use crate::{Map, Value};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) const MAX_STRING_BYTES: usize = 255;
pub(crate) const MAX_DEPTH: usize = 3;
pub(crate) const MAX_PROPERTIES: usize = 255;

const BLOCKED_IDS: [&str; 17] = [
    "anonymous",
    "guest",
    "distinct_id",
    "distinctid",
    "device_id",
    "deviceid",
    "user_id",
    "userid",
    "id",
    "undefined",
    "null",
    "nan",
    "none",
    "true",
    "false",
    "0",
    "[object object]",
];

const REDACTED: [&str; 26] = [
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "auth",
    "authorization",
    "api key",
    "apikey",
    "private key",
    "jwt",
    "bearer",
    "session",
    "session id",
    "sessionid",
    "sid",
    "cookie",
    "set cookie",
    "csrf",
    "xsrf",
    "credential",
    "credentials",
    "card number",
    "cvv",
    "ssn",
    "iban",
];

#[cfg(any(feature = "reqwest", feature = "hyper"))]
/// The value made in this process; a forked child makes its own. The parent's is leaked in the
/// child, since its threads did not survive the fork.
pub(crate) fn per_process<T: Clone>(
    slot: &std::sync::Mutex<Option<(u32, T)>>,
    make: impl FnOnce() -> Option<T>,
) -> Option<T> {
    let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
    let pid = std::process::id();
    match slot.as_ref() {
        Some((made_in, value)) if *made_in == pid => Some(value.clone()),
        _ => {
            let value = make()?;
            std::mem::forget(slot.replace((pid, value.clone())));
            Some(value)
        }
    }
}

/// OpenTelemetry's `os.type`.
pub(crate) fn os_type() -> &'static str {
    match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    }
}

/// The name the server files errors and events under, as browsers name it.
pub(crate) fn os_name() -> &'static str {
    match std::env::consts::OS {
        "linux" => "Linux",
        "macos" => "macOS",
        "windows" => "Windows",
        "android" => "Android",
        "ios" => "iOS",
        "freebsd" => "FreeBSD",
        other => other,
    }
}

/// The kernel release on Linux, the product version on macOS; `None` elsewhere.
pub(crate) fn os_version() -> Option<String> {
    let version = if cfg!(target_os = "macos") {
        let plist = std::fs::read_to_string("/System/Library/CoreServices/SystemVersion.plist").ok()?;
        let rest = plist.split_once("<key>ProductVersion</key>")?.1;
        rest.split_once("<string>")?.1.split_once("</string>")?.0.to_owned()
    } else {
        std::fs::read_to_string("/proc/sys/kernel/osrelease").ok()?
    };
    Some(version.trim().to_owned()).filter(|v| !v.is_empty())
}

/// OpenTelemetry's `host.arch`.
pub(crate) fn host_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "x86",
        "arm" => "arm32",
        other => other,
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub(crate) fn now_nanos() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0)
}

pub(crate) fn random_u64() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.write_u128(now_nanos());
    hasher.finish()
}

pub(crate) fn random_f64() -> f64 {
    (random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// Lowercase hex of `bytes` random bytes, never all zeros (an invalid trace or span id).
pub(crate) fn hex_id(bytes: usize) -> String {
    let mut out = String::with_capacity(bytes * 2);
    while out.len() < bytes * 2 {
        out.push_str(&format!("{:016x}", random_u64()));
    }
    out.truncate(bytes * 2);
    if out.bytes().all(|b| b == b'0') { hex_id(bytes) } else { out }
}

pub(crate) fn uuid() -> String {
    let (a, b) = (random_u64(), random_u64());
    let a = (a & 0xffff_ffff_ffff_0fff) | 0x4000;
    let b = (b & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        a >> 32,
        (a >> 16) & 0xffff,
        a & 0xffff,
        b >> 48,
        b & 0xffff_ffff_ffff
    )
}

fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if m > 2 { m - 3 } else { m + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}

pub(crate) fn iso8601(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (y, mo, d) = civil(secs.div_euclid(86_400));
    let rem = secs.rem_euclid(86_400);
    format!("{y:04}-{mo:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, rem % 3600 / 60, rem % 60, ms % 1000)
}

/// `Sun, 06 Nov 1994 08:49:37 GMT` to seconds since the epoch.
pub(crate) fn parse_http_date(s: &str) -> Option<u64> {
    let parts: Vec<&str> = s.split_whitespace().collect();
    let [_, day, month, year, time, ..] = parts.as_slice() else { return None };
    let month = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        .iter()
        .position(|m| m == month)? as u32
        + 1;
    let hms: Vec<i64> = time.split(':').map(|p| p.parse().ok()).collect::<Option<_>>()?;
    let [h, mi, se] = hms.as_slice() else { return None };
    let days = days_from_civil(year.parse().ok()?, month, day.parse().ok()?);
    u64::try_from(days * 86_400 + h * 3600 + mi * 60 + se).ok()
}

/// FNV-1a 32-bit over the UTF-8 bytes, as a number from 0 to 1 (spec section 18).
pub(crate) fn sample_hash(unit: &str) -> f64 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in unit.bytes() {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    f64::from(hash) / f64::from(u32::MAX)
}

pub(crate) fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

/// A valid user or device id: trimmed, non-empty, at most 255 bytes, not a blocked value.
pub(crate) fn valid_id(id: &str) -> Option<String> {
    let id = id.trim();
    let lower = id.to_lowercase();
    (!id.is_empty() && id.len() <= 255 && !BLOCKED_IDS.contains(&lower.as_str())).then(|| id.to_owned())
}

/// A bounded copy: strings cut to `max_str` bytes, nothing deeper than `depth` levels, at most
/// `max_keys` keys per object. Recursion is bounded by `depth`, so a hostile value costs nothing.
pub(crate) fn bounded(value: &Value, depth: usize, max_str: usize, max_keys: usize) -> Option<Value> {
    Some(match value {
        Value::String(s) => Value::String(truncate(s, max_str)),
        Value::Array(items) if depth > 0 => {
            Value::Array(items.iter().take(max_keys).filter_map(|v| bounded(v, depth - 1, max_str, max_keys)).collect())
        }
        Value::Object(map) if depth > 0 => Value::Object(
            map.iter()
                .take(max_keys)
                .filter_map(|(k, v)| Some((truncate(k, max_str), bounded(v, depth - 1, max_str, max_keys)?)))
                .collect(),
        ),
        Value::Array(_) | Value::Object(_) => return None,
        other => other.clone(),
    })
}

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
        out.last_mut().unwrap().extend(c.to_lowercase());
    }
    out.retain(|w| !w.is_empty());
    out
}

pub(crate) fn redacted(key: &str, extra: &[String]) -> bool {
    let found = words(key);
    REDACTED.iter().copied().chain(extra.iter().map(String::as_str)).any(|r| {
        let run = words(r);
        !run.is_empty() && found.windows(run.len()).any(|w| w == run)
    })
}

/// Values under a sensitive key become `[Filtered]`, at every depth; the key stays.
pub(crate) fn scrub(value: &mut Value, extra: &[String]) {
    match value {
        Value::Object(map) => {
            for (key, v) in map.iter_mut() {
                if redacted(key, extra) {
                    *v = Value::String("[Filtered]".into());
                } else {
                    scrub(v, extra);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|v| scrub(v, extra)),
        _ => {}
    }
}

/// The caller's properties as a scrubbed, bounded object. Anything that is not an object is empty.
pub(crate) fn properties(value: Value, extra: &[String]) -> Map<String, Value> {
    let Some(Value::Object(mut map)) = bounded(&value, MAX_DEPTH, MAX_STRING_BYTES, MAX_PROPERTIES) else {
        return Map::new();
    };
    map.iter_mut().for_each(|(k, v)| {
        if redacted(k, extra) {
            *v = Value::String("[Filtered]".into());
        } else {
            scrub(v, extra);
        }
    });
    map
}

pub(crate) const IDENTITY_ATTRIBUTES: [&str; 3] = ["user.id", "session.id", "device.id"];

/// Span attributes, scrubbed like properties, except that a span keeps its own `user.id`, `session.id`
/// and `device.id`: they link it to a person, and `session.id` holds the listed word `session`.
pub(crate) fn span_attributes(value: Value, extra: &[String]) -> Map<String, Value> {
    let own: Vec<(&str, Value)> =
        IDENTITY_ATTRIBUTES.iter().filter_map(|&k| Some((k, value.get(k)?.clone()))).collect();
    let mut map = properties(value, extra);
    for (key, v) in own {
        if let Some(slot) = map.get_mut(key) {
            *slot = bounded(&v, MAX_DEPTH, MAX_STRING_BYTES, MAX_PROPERTIES).unwrap_or(Value::Null);
        }
    }
    map
}

pub(crate) fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push((h * 16 + l) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso8601(1_755_643_864_220), "2025-08-19T22:51:04.220Z");
        assert_eq!(parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT"), Some(784_111_777));
    }

    #[test]
    fn ids() {
        assert_eq!(hex_id(16).len(), 32);
        assert_eq!(uuid().len(), 36);
        assert_eq!(valid_id(" Anonymous "), None);
        assert_eq!(valid_id(" u1 ").as_deref(), Some("u1"));
        assert_eq!(percent_decode("a%20b%zz%4"), "a b%zz%4");
    }
}
