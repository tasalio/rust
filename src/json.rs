//! The JSON this crate sends and the little it reads, written here so the crate needs no
//! serialisation library. Build values with [`json!`](crate::json!).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::{self, Display, Write};
use std::ops::{Index, IndexMut};

/// An object's keys and values, in key order.
pub type Map<K = String, V = Value> = BTreeMap<K, V>;

/// A JSON value: what `json!` builds and what `before_send` hooks receive.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    /// Integers beyond `i64` and every non-finite float arrive here; NaN and infinities are sent as `null`.
    Float(f64),
    String(String),
    Array(Vec<Value>),
    Object(Map),
}

static NULL: Value = Value::Null;

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        if let Value::String(s) = self { Some(s) } else { None }
    }
    pub fn as_bool(&self) -> Option<bool> {
        if let Value::Bool(b) = self { Some(*b) } else { None }
    }
    pub fn as_i64(&self) -> Option<i64> {
        if let Value::Int(n) = self { Some(*n) } else { None }
    }
    pub fn as_u64(&self) -> Option<u64> {
        self.as_i64().and_then(|n| u64::try_from(n).ok())
    }
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Int(n) => Some(*n as f64),
            Value::Float(f) => Some(*f),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&Vec<Value>> {
        if let Value::Array(a) = self { Some(a) } else { None }
    }
    pub fn as_array_mut(&mut self) -> Option<&mut Vec<Value>> {
        if let Value::Array(a) = self { Some(a) } else { None }
    }
    pub fn as_object(&self) -> Option<&Map> {
        if let Value::Object(m) = self { Some(m) } else { None }
    }
    pub fn as_object_mut(&mut self) -> Option<&mut Map> {
        if let Value::Object(m) = self { Some(m) } else { None }
    }
    pub fn is_object(&self) -> bool {
        matches!(self, Value::Object(_))
    }
    pub fn is_string(&self) -> bool {
        matches!(self, Value::String(_))
    }
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
    /// The value under a key, else `None`.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_object()?.get(key)
    }
    /// A value by JSON Pointer (`/services/logs`).
    pub fn pointer(&self, pointer: &str) -> Option<&Value> {
        pointer.split('/').skip(1).try_fold(self, |v, part| match v {
            Value::Object(m) => m.get(part),
            Value::Array(a) => a.get(part.parse::<usize>().ok()?),
            _ => None,
        })
    }
}

impl Index<&str> for Value {
    type Output = Value;
    fn index(&self, key: &str) -> &Value {
        self.get(key).unwrap_or(&NULL)
    }
}

impl Index<usize> for Value {
    type Output = Value;
    fn index(&self, i: usize) -> &Value {
        self.as_array().and_then(|a| a.get(i)).unwrap_or(&NULL)
    }
}

/// `value["key"] = ..` makes `null` an object and adds a missing key. Panics on any other value.
impl IndexMut<&str> for Value {
    fn index_mut(&mut self, key: &str) -> &mut Value {
        if self.is_null() {
            *self = Value::Object(Map::new());
        }
        match self {
            Value::Object(m) => m.entry(key.to_owned()).or_default(),
            other => panic!("cannot index {other} with {key:?}"),
        }
    }
}

impl IndexMut<usize> for Value {
    fn index_mut(&mut self, i: usize) -> &mut Value {
        match self {
            Value::Array(a) => &mut a[i],
            other => panic!("cannot index {other} with {i}"),
        }
    }
}

impl PartialEq<str> for Value {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == Some(other)
    }
}

impl PartialEq<bool> for Value {
    fn eq(&self, other: &bool) -> bool {
        self.as_bool() == Some(*other)
    }
}

impl PartialEq<i64> for Value {
    fn eq(&self, other: &i64) -> bool {
        self.as_i64() == Some(*other)
    }
}

impl PartialEq<&str> for Value {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == Some(*other)
    }
}

/// What `json!` and the methods that take properties accept: `Value`, strings, numbers, bools,
/// `Option`, slices, `Vec`, and maps with string keys, at any depth.
pub trait ToJson {
    fn to_json(&self) -> Value;
    fn into_json(self) -> Value
    where
        Self: Sized,
    {
        self.to_json()
    }
}

impl ToJson for Value {
    fn to_json(&self) -> Value {
        self.clone()
    }
    fn into_json(self) -> Value {
        self
    }
}

impl<T: ToJson + ?Sized> ToJson for &T {
    fn to_json(&self) -> Value {
        (**self).to_json()
    }
}

macro_rules! int {
    ($($t:ty),*) => {$(
        impl ToJson for $t {
            fn to_json(&self) -> Value {
                i64::try_from(*self).map_or(Value::Float(*self as f64), Value::Int)
            }
        }
    )*};
}
int!(i8, i16, i32, i64, i128, isize, u8, u16, u32, u64, u128, usize);

impl ToJson for f64 {
    fn to_json(&self) -> Value {
        Value::Float(*self)
    }
}
impl ToJson for f32 {
    fn to_json(&self) -> Value {
        Value::Float((*self).into())
    }
}
impl ToJson for bool {
    fn to_json(&self) -> Value {
        Value::Bool(*self)
    }
}
impl ToJson for () {
    fn to_json(&self) -> Value {
        Value::Null
    }
}
impl ToJson for str {
    fn to_json(&self) -> Value {
        Value::String(self.to_owned())
    }
}
impl ToJson for String {
    fn to_json(&self) -> Value {
        Value::String(self.clone())
    }
    fn into_json(self) -> Value {
        Value::String(self)
    }
}
impl<T: ToJson> ToJson for Option<T> {
    fn to_json(&self) -> Value {
        self.as_ref().map_or(Value::Null, ToJson::to_json)
    }
}
impl<T: ToJson> ToJson for [T] {
    fn to_json(&self) -> Value {
        Value::Array(self.iter().map(ToJson::to_json).collect())
    }
}
impl<T: ToJson, const N: usize> ToJson for [T; N] {
    fn to_json(&self) -> Value {
        self[..].to_json()
    }
}
impl<T: ToJson> ToJson for Vec<T> {
    fn to_json(&self) -> Value {
        self[..].to_json()
    }
}
impl<T: ToJson> ToJson for VecDeque<T> {
    fn to_json(&self) -> Value {
        Value::Array(self.iter().map(ToJson::to_json).collect())
    }
}
impl<K: AsRef<str>, V: ToJson> ToJson for BTreeMap<K, V> {
    fn to_json(&self) -> Value {
        self.iter().map(|(k, v)| (k.as_ref(), v.to_json())).collect()
    }
}
impl<K: AsRef<str>, V: ToJson, S> ToJson for HashMap<K, V, S> {
    fn to_json(&self) -> Value {
        self.iter().map(|(k, v)| (k.as_ref(), v.to_json())).collect()
    }
}
impl<K: Into<String>> FromIterator<(K, Value)> for Value {
    fn from_iter<I: IntoIterator<Item = (K, Value)>>(iter: I) -> Value {
        Value::Object(iter.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }
}

/// Builds a [`Value`] from JSON-like syntax: `json!({ "plan": "pro", "seats": [1, 2], "trial": null })`.
/// Keys are string literals; values are `null`, nested `{..}` and `[..]`, or any expression whose
/// type is [`ToJson`]. Values are borrowed, as `format!` borrows.
#[macro_export]
macro_rules! json {
    (@o $m:ident) => {};
    (@o $m:ident $k:literal : null $(, $($rest:tt)*)?) => {
        $m.insert($k.into(), $crate::Value::Null); $($crate::json!(@o $m $($rest)*);)?
    };
    (@o $m:ident $k:literal : {$($v:tt)*} $(, $($rest:tt)*)?) => {
        $m.insert($k.into(), $crate::json!({$($v)*})); $($crate::json!(@o $m $($rest)*);)?
    };
    (@o $m:ident $k:literal : [$($v:tt)*] $(, $($rest:tt)*)?) => {
        $m.insert($k.into(), $crate::json!([$($v)*])); $($crate::json!(@o $m $($rest)*);)?
    };
    (@o $m:ident $k:literal : $v:expr $(, $($rest:tt)*)?) => {
        $m.insert($k.into(), $crate::json!($v)); $($crate::json!(@o $m $($rest)*);)?
    };
    (@a $a:ident) => {};
    (@a $a:ident null $(, $($rest:tt)*)?) => { $a.push($crate::Value::Null); $($crate::json!(@a $a $($rest)*);)? };
    (@a $a:ident {$($v:tt)*} $(, $($rest:tt)*)?) => { $a.push($crate::json!({$($v)*})); $($crate::json!(@a $a $($rest)*);)? };
    (@a $a:ident [$($v:tt)*] $(, $($rest:tt)*)?) => { $a.push($crate::json!([$($v)*])); $($crate::json!(@a $a $($rest)*);)? };
    (@a $a:ident $v:expr $(, $($rest:tt)*)?) => { $a.push($crate::json!($v)); $($crate::json!(@a $a $($rest)*);)? };
    (null) => { $crate::Value::Null };
    ({$($t:tt)*}) => {{
        #[allow(unused_mut)]
        let mut m = $crate::Map::new();
        $crate::json!(@o m $($t)*);
        $crate::Value::Object(m)
    }};
    ([$($t:tt)*]) => {{
        #[allow(unused_mut)]
        let mut a = ::std::vec::Vec::<$crate::Value>::new();
        $crate::json!(@a a $($t)*);
        $crate::Value::Array(a)
    }};
    ($v:expr) => {{
        #[allow(unused_imports)]
        use $crate::__json::{Known as _, Unknown as _};
        (&$crate::__json::Wrap(&$v)).json()
    }};
}

/// How `json!` tells a value with a JSON form from one without, at compile time.
#[doc(hidden)]
pub mod __json {
    use super::{ToJson, Value};

    pub struct Wrap<'a, T: ?Sized>(pub &'a T);

    pub trait Known {
        fn json(&self) -> Value;
    }

    impl<T: ToJson + ?Sized> Known for Wrap<'_, T> {
        fn json(&self) -> Value {
            self.0.to_json()
        }
    }

    pub trait Unknown {
        fn json(&self) -> Value;
    }

    /// A value of a type without [`ToJson`] is sent as the name of its type. None of its own
    /// code runs: not `Display`, not `Debug`.
    impl<T: ?Sized> Unknown for &Wrap<'_, T> {
        fn json(&self) -> Value {
            Value::String(crate::util::short_type_name::<T>().to_owned())
        }
    }
}

/// Compact JSON.
impl Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("null"),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Int(n) => write!(f, "{n}"),
            Value::Float(x) if x.is_finite() => write!(f, "{x:?}"),
            Value::Float(_) => f.write_str("null"),
            Value::String(s) => quote(f, s),
            Value::Array(a) => {
                f.write_char('[')?;
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        f.write_char(',')?;
                    }
                    write!(f, "{v}")?;
                }
                f.write_char(']')
            }
            Value::Object(m) => {
                f.write_char('{')?;
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        f.write_char(',')?;
                    }
                    quote(f, k)?;
                    write!(f, ":{v}")?;
                }
                f.write_char('}')
            }
        }
    }
}

/// `s` as a JSON string, for text written without a [`Value`].
pub(crate) struct Quoted<'a>(pub &'a str);

impl Display for Quoted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        quote(f, self.0)
    }
}

fn quote(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_char('"')?;
    for c in s.chars() {
        match c {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            c if (c as u32) < 0x20 || c == '\u{2028}' || c == '\u{2029}' => write!(f, "\\u{:04x}", c as u32)?,
            c => f.write_char(c)?,
        }
    }
    f.write_char('"')
}

/// The text is not JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError;

impl Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid JSON")
    }
}

impl std::error::Error for ParseError {}

impl std::str::FromStr for Value {
    type Err = ParseError;
    fn from_str(text: &str) -> Result<Value, ParseError> {
        let mut p = Parser { s: text.as_bytes(), i: 0 };
        let v = p.value(0)?;
        p.ws();
        if p.i == p.s.len() { Ok(v) } else { Err(ParseError) }
    }
}

impl Value {
    pub(crate) fn parse(bytes: &[u8]) -> Option<Value> {
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn ws(&mut self) {
        while self.s.get(self.i).is_some_and(|b| b.is_ascii_whitespace()) {
            self.i += 1;
        }
    }

    fn eat(&mut self, b: u8) -> bool {
        self.ws();
        let hit = self.s.get(self.i) == Some(&b);
        self.i += hit as usize;
        hit
    }

    fn word(&mut self, w: &str, v: Value) -> Result<Value, ParseError> {
        if self.s[self.i..].starts_with(w.as_bytes()) {
            self.i += w.len();
            Ok(v)
        } else {
            Err(ParseError)
        }
    }

    fn value(&mut self, depth: usize) -> Result<Value, ParseError> {
        if depth > 128 {
            return Err(ParseError);
        }
        self.ws();
        match self.s.get(self.i).ok_or(ParseError)? {
            b'n' => self.word("null", Value::Null),
            b't' => self.word("true", Value::Bool(true)),
            b'f' => self.word("false", Value::Bool(false)),
            b'"' => self.string().map(Value::String),
            b'[' => {
                self.i += 1;
                let mut a = Vec::new();
                if self.eat(b']') {
                    return Ok(Value::Array(a));
                }
                loop {
                    a.push(self.value(depth + 1)?);
                    if self.eat(b']') {
                        return Ok(Value::Array(a));
                    }
                    if !self.eat(b',') {
                        return Err(ParseError);
                    }
                }
            }
            b'{' => {
                self.i += 1;
                let mut m = Map::new();
                if self.eat(b'}') {
                    return Ok(Value::Object(m));
                }
                loop {
                    self.ws();
                    let key = self.string()?;
                    if !self.eat(b':') {
                        return Err(ParseError);
                    }
                    m.insert(key, self.value(depth + 1)?);
                    if self.eat(b'}') {
                        return Ok(Value::Object(m));
                    }
                    if !self.eat(b',') {
                        return Err(ParseError);
                    }
                }
            }
            _ => self.number(),
        }
    }

    fn number(&mut self) -> Result<Value, ParseError> {
        let start = self.i;
        while self.s.get(self.i).is_some_and(|b| b"+-.eE0123456789".contains(b)) {
            self.i += 1;
        }
        let text = std::str::from_utf8(&self.s[start..self.i]).map_err(|_| ParseError)?;
        if text.is_empty() {
            return Err(ParseError);
        }
        text.parse::<i64>().map(Value::Int).or_else(|_| text.parse::<f64>().map(Value::Float)).map_err(|_| ParseError)
    }

    fn string(&mut self) -> Result<String, ParseError> {
        if self.s.get(self.i) != Some(&b'"') {
            return Err(ParseError);
        }
        self.i += 1;
        let mut out = Vec::new();
        loop {
            let b = *self.s.get(self.i).ok_or(ParseError)?;
            self.i += 1;
            match b {
                b'"' => return String::from_utf8(out).map_err(|_| ParseError),
                b'\\' => {
                    let e = *self.s.get(self.i).ok_or(ParseError)?;
                    self.i += 1;
                    let c = match e {
                        b'"' | b'\\' | b'/' => e as char,
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'u' => {
                            let hi = self.hex()?;
                            if (0xD800..0xDC00).contains(&hi) && self.s[self.i..].starts_with(b"\\u") {
                                self.i += 2;
                                let lo = self.hex()?;
                                char::from_u32(0x10000 + ((hi - 0xD800) << 10) + lo.wrapping_sub(0xDC00))
                                    .unwrap_or('\u{fffd}')
                            } else {
                                char::from_u32(hi).unwrap_or('\u{fffd}')
                            }
                        }
                        _ => return Err(ParseError),
                    };
                    out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
                }
                _ => out.push(b),
            }
        }
    }

    fn hex(&mut self) -> Result<u32, ParseError> {
        let digits = self.s.get(self.i..self.i + 4).ok_or(ParseError)?;
        self.i += 4;
        u32::from_str_radix(std::str::from_utf8(digits).map_err(|_| ParseError)?, 16).map_err(|_| ParseError)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_reads_back() {
        let v = crate::json!({
            "s": "a\"b\\c\n\u{1}é😀", "i": -3, "u": u64::MAX, "f": 1.5, "whole": 2.0, "nan": f64::NAN,
            "t": true, "n": null, "a": [1, { "x": [] }, null], "o": {}, "opt": None::<i32>
        });
        let text = v.to_string();
        assert_eq!(
            text,
            r#"{"a":[1,{"x":[]},null],"f":1.5,"i":-3,"n":null,"nan":null,"o":{},"opt":null,"s":"a\"b\\c\n\u0001é😀","t":true,"u":1.8446744073709552e19,"whole":2.0}"#
        );
        let mut back: Value = text.parse().unwrap();
        back["nan"] = Value::Float(f64::NAN);
        assert_eq!(back["s"], v["s"]);
        assert_eq!(back["a"], v["a"]);
        assert_eq!(r#""\ud83d\ude00 \u00e9""#.parse::<Value>().unwrap(), "😀 é");
        assert_eq!(back.pointer("/a/1/x"), Some(&crate::json!([])));
        for bad in ["", "{", "[1,]", "{\"a\" 1}", "tru", "1 2", "\"\\x\""] {
            assert!(bad.parse::<Value>().is_err(), "{bad}");
        }
    }
}
