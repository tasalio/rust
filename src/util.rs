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

/// The longest prefix of `s` within `max` bytes that ends on a character.
pub(crate) fn boundary(s: &str, max: usize) -> usize {
    let mut end = max.min(s.len());
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    end
}

pub(crate) fn truncate(s: &str, max: usize) -> String {
    s[..boundary(s, max)].to_owned()
}

/// A type's name without its path or its parameters: `Vec` for `alloc::vec::Vec<u8>`.
pub(crate) fn short_type_name<T: ?Sized>() -> &'static str {
    let name = std::any::type_name::<T>();
    let name = name.split('<').next().unwrap_or(name);
    name.rsplit("::").next().unwrap_or(name)
}

/// A valid user or device id: trimmed, non-empty, at most 255 bytes, not a blocked value.
pub(crate) fn valid_id(id: &str) -> Option<String> {
    let id = id.trim();
    let lower = id.to_lowercase();
    (!id.is_empty() && id.len() <= 255 && !BLOCKED_IDS.contains(&lower.as_str())).then(|| id.to_owned())
}

/// Bounds a value in place: strings cut to `max_str` bytes, at most `max_keys` entries per
/// container, nothing deeper than `depth` levels. False when the value itself is too deep.
/// Recursion is bounded by `depth`, so a hostile value costs nothing.
pub(crate) fn bound(value: &mut Value, depth: usize, max_str: usize, max_keys: usize) -> bool {
    match value {
        Value::String(s) => s.truncate(boundary(s, max_str)),
        Value::Array(_) | Value::Object(_) if depth == 0 => return false,
        Value::Array(items) => {
            items.truncate(max_keys);
            items.retain_mut(|v| bound(v, depth - 1, max_str, max_keys));
        }
        Value::Object(map) => {
            while map.len() > max_keys {
                map.pop_last();
            }
            map.retain(|_, v| bound(v, depth - 1, max_str, max_keys));
            if map.keys().any(|k| k.len() > max_str) {
                *map = std::mem::take(map).into_iter().map(|(k, v)| (truncate(&k, max_str), v)).collect();
            }
        }
        _ => {}
    }
    true
}

/// The caller's properties as a bounded object, its strings still long enough for redaction to
/// see a secret across the limit. Anything that is not an object is empty.
pub(crate) fn properties(mut value: Value, max_str: usize) -> Map<String, Value> {
    bound(&mut value, MAX_DEPTH, max_str + crate::redact::SLACK, MAX_PROPERTIES);
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

pub(crate) const IDENTITY_ATTRIBUTES: [&str; 3] = ["user.id", "session.id", "device.id"];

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
