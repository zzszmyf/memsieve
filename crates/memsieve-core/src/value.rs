//! Typed values, sortable encodings, JSON conversion and the Tag32 dictionary.

use crate::schema::ColumnType;
use hashbrown::HashMap;
use serde_json::Value as JsonValue;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

/// Dense row slot identifier within a table store.
pub type RowId = u32;

/// Interned string id used by [`ColumnType::Tag32`] columns.
pub type TagId = u32;

/// A typed, null-free column value.
///
/// Equality, hashing and ordering are based on the total-order sort key, so
/// `F64` values compare like [`f64::total_cmp`] (`-0.0 != 0.0`, all NaN equal).
#[derive(Clone, Copy, Debug)]
pub enum Value {
    /// 32-bit unsigned integer.
    U32(u32),
    /// 64-bit unsigned integer.
    U64(u64),
    /// 64-bit signed integer.
    I64(i64),
    /// 64-bit float, ordered by total order.
    F64(f64),
    /// Boolean.
    Bool(bool),
    /// Interned string identifier.
    Tag32(TagId),
}

impl Value {
    /// Column type of this value.
    pub fn ty(self) -> ColumnType {
        match self {
            Value::U32(_) => ColumnType::U32,
            Value::U64(_) => ColumnType::U64,
            Value::I64(_) => ColumnType::I64,
            Value::F64(_) => ColumnType::F64,
            Value::Bool(_) => ColumnType::Bool,
            Value::Tag32(_) => ColumnType::Tag32,
        }
    }

    /// Sortable unsigned key; unsigned comparison of these keys matches the
    /// logical ordering of values of the same type.
    pub fn sort_key(self) -> u64 {
        match self {
            Value::U32(v) => v as u64,
            Value::U64(v) => v,
            Value::I64(v) => (v as u64) ^ (1u64 << 63),
            Value::F64(v) => f64_sort_key(v),
            Value::Bool(v) => u64::from(v),
            Value::Tag32(v) => v as u64,
        }
    }

    fn rank(self) -> u8 {
        match self {
            Value::U32(_) => 0,
            Value::U64(_) => 1,
            Value::I64(_) => 2,
            Value::F64(_) => 3,
            Value::Bool(_) => 4,
            Value::Tag32(_) => 5,
        }
    }

    /// Appends the fixed-width, memcomparable big-endian encoding of this
    /// value to `out`. Concatenating encodings preserves lexicographic order.
    pub fn encode_sortable(self, out: &mut Vec<u8>) {
        match self.ty().encoded_width() {
            1 => out.push(self.sort_key() as u8),
            4 => out.extend_from_slice(&(self.sort_key() as u32).to_be_bytes()),
            _ => out.extend_from_slice(&self.sort_key().to_be_bytes()),
        }
    }

    /// Appends the bitwise-complemented sortable encoding, reversing order.
    pub fn encode_sortable_reversed(self, out: &mut Vec<u8>) {
        let start = out.len();
        self.encode_sortable(out);
        for b in &mut out[start..] {
            *b = !*b;
        }
    }

    /// Appends the sortable encoding of a composite key.
    pub fn encode_values(values: &[Value], out: &mut Vec<u8>) {
        for v in values {
            v.encode_sortable(out);
        }
    }

    /// Decodes a JSON literal according to `ty`. `Tag32` strings are looked up
    /// in `dict`; raw integer ids are also accepted.
    pub fn from_json(
        ty: ColumnType,
        json: &JsonValue,
        dict: Option<&Dictionary>,
    ) -> Result<Value, ValueError> {
        match ty {
            ColumnType::U32 => {
                let v = json_u64(json, ty)?;
                if v > u64::from(u32::MAX) {
                    return Err(ValueError::OutOfRange {
                        ty,
                        value: v.to_string(),
                    });
                }
                Ok(Value::U32(v as u32))
            }
            ColumnType::U64 => Ok(Value::U64(json_u64(json, ty)?)),
            ColumnType::I64 => {
                if let Some(v) = json.as_i64() {
                    Ok(Value::I64(v))
                } else if let Some(v) = json.as_u64() {
                    if v <= i64::MAX as u64 {
                        Ok(Value::I64(v as i64))
                    } else {
                        Err(ValueError::OutOfRange {
                            ty,
                            value: v.to_string(),
                        })
                    }
                } else {
                    Err(ValueError::type_mismatch(ty, json_kind(json)))
                }
            }
            ColumnType::F64 => match json.as_f64() {
                Some(v) if json.is_number() => Ok(Value::F64(v)),
                _ => Err(ValueError::type_mismatch(ty, json_kind(json))),
            },
            ColumnType::Bool => match json.as_bool() {
                Some(v) => Ok(Value::Bool(v)),
                None => Err(ValueError::type_mismatch(ty, json_kind(json))),
            },
            ColumnType::Tag32 => {
                if let Some(s) = json.as_str() {
                    let d = dict.ok_or_else(|| ValueError::UnknownTag(s.to_string()))?;
                    let id = d
                        .lookup(s)
                        .ok_or_else(|| ValueError::UnknownTag(s.to_string()))?;
                    Ok(Value::Tag32(id))
                } else if let Some(v) = json.as_u64() {
                    if v <= u64::from(u32::MAX) {
                        Ok(Value::Tag32(v as u32))
                    } else {
                        Err(ValueError::OutOfRange {
                            ty,
                            value: v.to_string(),
                        })
                    }
                } else {
                    Err(ValueError::type_mismatch(ty, json_kind(json)))
                }
            }
        }
    }

    /// Converts to JSON. `Tag32` ids are resolved through `dict` when
    /// possible; otherwise the numeric id is emitted.
    pub fn to_json(self, dict: Option<&Dictionary>) -> JsonValue {
        match self {
            Value::U32(v) => JsonValue::from(v),
            Value::U64(v) => JsonValue::from(v),
            Value::I64(v) => JsonValue::from(v),
            Value::F64(v) => serde_json::Number::from_f64(v)
                .map(JsonValue::Number)
                .unwrap_or(JsonValue::Null),
            Value::Bool(v) => JsonValue::Bool(v),
            Value::Tag32(id) => match dict.and_then(|d| d.resolve(id)) {
                Some(s) => JsonValue::String(s.to_string()),
                None => JsonValue::from(id),
            },
        }
    }
}

/// Appends the sortable encoding of a composite key.
pub fn encode_values(values: &[Value], out: &mut Vec<u8>) {
    Value::encode_values(values, out);
}

/// Appends the reversed sortable encoding of a composite key.
pub fn encode_values_reversed(values: &[Value], out: &mut Vec<u8>) {
    for v in values {
        v.encode_sortable_reversed(out);
    }
}

/// Converts an `f64` to a key whose unsigned ordering matches
/// [`f64::total_cmp`].
#[inline]
pub fn f64_sort_key(v: f64) -> u64 {
    let bits = v.to_bits();
    if bits & (1u64 << 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.rank() == other.rank() && self.sort_key() == other.sort_key()
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.rank().hash(state);
        self.sort_key().hash(state);
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank()
            .cmp(&other.rank())
            .then_with(|| self.sort_key().cmp(&other.sort_key()))
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::U32(v) => write!(f, "{v}"),
            Value::U64(v) => write!(f, "{v}"),
            Value::I64(v) => write!(f, "{v}"),
            Value::F64(v) => write!(f, "{v}"),
            Value::Bool(v) => write!(f, "{v}"),
            Value::Tag32(v) => write!(f, "tag#{v}"),
        }
    }
}

/// Borrowed-style reference to a column value. Values are POD/copyable, so
/// reading a value never allocates.
#[derive(Clone, Copy, Debug)]
pub enum ValueRef<'a> {
    /// 32-bit unsigned integer.
    U32(u32),
    /// 64-bit unsigned integer.
    U64(u64),
    /// 64-bit signed integer.
    I64(i64),
    /// 64-bit float.
    F64(f64),
    /// Boolean.
    Bool(bool),
    /// Interned string id.
    Tag32(TagId),
    /// Missing/dead slot (only returned by infallible accessors).
    Null,
    /// Borrowed value.
    Borrowed(&'a Value),
}

impl ValueRef<'_> {
    /// Materializes the referenced value, if any.
    pub fn to_value(self) -> Option<Value> {
        match self {
            ValueRef::U32(v) => Some(Value::U32(v)),
            ValueRef::U64(v) => Some(Value::U64(v)),
            ValueRef::I64(v) => Some(Value::I64(v)),
            ValueRef::F64(v) => Some(Value::F64(v)),
            ValueRef::Bool(v) => Some(Value::Bool(v)),
            ValueRef::Tag32(v) => Some(Value::Tag32(v)),
            ValueRef::Null => None,
            ValueRef::Borrowed(v) => Some(*v),
        }
    }
}

impl From<Value> for ValueRef<'static> {
    fn from(v: Value) -> Self {
        match v {
            Value::U32(x) => ValueRef::U32(x),
            Value::U64(x) => ValueRef::U64(x),
            Value::I64(x) => ValueRef::I64(x),
            Value::F64(x) => ValueRef::F64(x),
            Value::Bool(x) => ValueRef::Bool(x),
            Value::Tag32(x) => ValueRef::Tag32(x),
        }
    }
}

impl<'a> From<&'a Value> for ValueRef<'a> {
    fn from(v: &'a Value) -> Self {
        ValueRef::Borrowed(v)
    }
}

impl PartialEq for ValueRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.to_value() == other.to_value()
    }
}

impl PartialEq<Value> for ValueRef<'_> {
    fn eq(&self, other: &Value) -> bool {
        self.to_value() == Some(*other)
    }
}

impl PartialEq<ValueRef<'_>> for Value {
    fn eq(&self, other: &ValueRef<'_>) -> bool {
        Some(*self) == other.to_value()
    }
}

/// Errors converting JSON literals or values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValueError {
    /// JSON literal has a different type than the column.
    #[error("expected {expected}, got {got}")]
    TypeMismatch {
        /// Column type expected.
        expected: ColumnType,
        /// Description of the JSON literal.
        got: String,
    },
    /// Integer does not fit the target type.
    #[error("value out of range for {ty}: {value}")]
    OutOfRange {
        /// Target column type.
        ty: ColumnType,
        /// Offending value.
        value: String,
    },
    /// A tag string is not present in the dictionary.
    #[error("unknown tag string: {0}")]
    UnknownTag(String),
    /// JSON literal cannot be represented for the column type.
    #[error("unsupported JSON literal for column type {ty}")]
    UnsupportedLiteral {
        /// Target column type.
        ty: ColumnType,
    },
}

impl ValueError {
    /// Constructs a [`ValueError::TypeMismatch`].
    pub fn type_mismatch(expected: ColumnType, got: impl Into<String>) -> Self {
        ValueError::TypeMismatch {
            expected,
            got: got.into(),
        }
    }
}

fn json_kind(json: &JsonValue) -> &'static str {
    match json {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(n) => {
            if n.is_i64() || n.is_u64() {
                "integer number"
            } else {
                "non-integer number"
            }
        }
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

fn json_u64(json: &JsonValue, ty: ColumnType) -> Result<u64, ValueError> {
    match json.as_u64() {
        Some(v) => Ok(v),
        None => Err(ValueError::type_mismatch(ty, json_kind(json))),
    }
}

/// Append-only string dictionary backing `Tag32` columns.
///
/// Ids are dense, start at zero and are never reused or removed, so a
/// dictionary can be shared by every table and snapshot in an engine and ids
/// remain stable across snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Dictionary {
    strings: Vec<String>,
    map: HashMap<String, u32>,
}

impl Dictionary {
    /// Creates an empty dictionary.
    pub fn new() -> Self {
        Self::default()
    }

    /// Rebuilds a dictionary from an ordered string list (snapshot load).
    ///
    /// Returns an error if any string appears twice, preserving the
    /// append-only unique-id invariant.
    pub(crate) fn from_raw_strings(strings: Vec<String>) -> Result<Self, String> {
        let mut map = HashMap::with_capacity(strings.len());
        for (i, s) in strings.iter().enumerate() {
            let id = u32::try_from(i).map_err(|_| "dictionary too large".to_string())?;
            if map.insert(s.clone(), id).is_some() {
                return Err(format!("duplicate dictionary string {s:?}"));
            }
        }
        Ok(Self { strings, map })
    }

    /// Returns the existing id for `s`, or appends it and returns the new id.
    pub fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.map.get(s) {
            return id;
        }
        let id = self.strings.len() as u32;
        let owned = s.to_string();
        self.strings.push(owned.clone());
        self.map.insert(owned, id);
        id
    }

    /// Looks up an existing id without mutating the dictionary.
    pub fn lookup(&self, s: &str) -> Option<u32> {
        self.map.get(s).copied()
    }

    /// Resolves an id to its string.
    pub fn resolve(&self, id: u32) -> Option<&str> {
        self.strings.get(id as usize).map(String::as_str)
    }

    /// Number of interned strings.
    pub fn len(&self) -> usize {
        self.strings.len()
    }

    /// True when no strings have been interned.
    pub fn is_empty(&self) -> bool {
        self.strings.is_empty()
    }

    /// All interned strings ordered by id.
    pub fn strings(&self) -> &[String] {
        &self.strings
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_f64s() -> Vec<f64> {
        vec![
            f64::NEG_INFINITY,
            -1e300,
            -1.5,
            -0.0,
            0.0,
            1e-300,
            1.5,
            1e300,
            f64::INFINITY,
            f64::NAN,
            -f64::NAN,
        ]
    }

    #[test]
    fn f64_sort_key_is_monotonic_with_total_cmp() {
        let vals = sample_f64s();
        for a in &vals {
            for b in &vals {
                assert_eq!(
                    Value::F64(*a).cmp(&Value::F64(*b)),
                    a.total_cmp(b),
                    "a={a:?} b={b:?}"
                );
            }
        }
    }

    #[test]
    fn sort_key_orders_each_type() {
        assert!(Value::U32(1).sort_key() < Value::U32(2).sort_key());
        assert!(Value::U64(1).sort_key() < Value::U64(u64::MAX).sort_key());
        assert!(Value::I64(i64::MIN).sort_key() < Value::I64(-1).sort_key());
        assert!(Value::I64(-1).sort_key() < Value::I64(0).sort_key());
        assert!(Value::I64(0).sort_key() < Value::I64(i64::MAX).sort_key());
        assert_eq!(Value::I64(0).sort_key(), 1u64 << 63);
        assert!(Value::Bool(false).sort_key() < Value::Bool(true).sort_key());
        assert!(Value::Tag32(1).sort_key() < Value::Tag32(2).sort_key());
    }

    #[test]
    fn eq_and_hash_use_total_order() {
        assert_ne!(Value::F64(-0.0), Value::F64(0.0));
        assert_eq!(Value::F64(f64::NAN), Value::F64(f64::NAN));
        assert_ne!(Value::U32(1), Value::U64(1));
        let mut set = std::collections::HashSet::new();
        set.insert(Value::F64(f64::NAN));
        assert!(set.contains(&Value::F64(f64::NAN)));
    }

    #[test]
    fn sortable_encoding_order_matches_values() {
        let enc = |v: Value| {
            let mut out = Vec::new();
            v.encode_sortable(&mut out);
            assert_eq!(out.len(), v.ty().encoded_width());
            out
        };
        assert!(enc(Value::U32(4)) < enc(Value::U32(5)));
        assert!(enc(Value::I64(-2)) < enc(Value::I64(1)));
        assert!(enc(Value::Bool(false)) < enc(Value::Bool(true)));
        assert!(enc(Value::Tag32(0)) < enc(Value::Tag32(u32::MAX)));
        let vals = sample_f64s();
        for a in &vals {
            for b in &vals {
                let expected = a.total_cmp(b);
                assert_eq!(enc(Value::F64(*a)).cmp(&enc(Value::F64(*b))), expected);
            }
        }
    }

    #[test]
    fn composite_encoding_is_concatenation() {
        let mut a = Vec::new();
        Value::U32(7).encode_sortable(&mut a);
        Value::I64(-3).encode_sortable(&mut a);
        let mut b = Vec::new();
        encode_values(&[Value::U32(7), Value::I64(-3)], &mut b);
        assert_eq!(a, b);
        assert_eq!(a.len(), 4 + 8);
    }

    #[test]
    fn reversed_encoding_reverses_order() {
        let mut a = Vec::new();
        Value::U32(1).encode_sortable_reversed(&mut a);
        let mut b = Vec::new();
        Value::U32(2).encode_sortable_reversed(&mut b);
        assert!(a > b);
    }

    #[test]
    fn dictionary_interns_append_only() {
        let mut d = Dictionary::new();
        assert!(d.is_empty());
        let a = d.intern("alpha");
        let b = d.intern("beta");
        assert_eq!(a, 0);
        assert_eq!(b, 1);
        assert_eq!(d.intern("alpha"), a);
        assert_eq!(d.lookup("beta"), Some(b));
        assert_eq!(d.lookup("missing"), None);
        assert_eq!(d.resolve(a), Some("alpha"));
        assert_eq!(d.resolve(2), None);
        assert_eq!(d.len(), 2);
        assert_eq!(d.strings(), &["alpha".to_string(), "beta".to_string()]);
    }

    #[test]
    fn json_round_trip_all_types() {
        let mut dict = Dictionary::new();
        let alp = dict.intern("alpha");
        let cases = [
            (ColumnType::U32, json!(42), Value::U32(42)),
            (ColumnType::U64, json!(u64::MAX), Value::U64(u64::MAX)),
            (ColumnType::I64, json!(-9), Value::I64(-9)),
            (ColumnType::F64, json!(1.5), Value::F64(1.5)),
            (ColumnType::F64, json!(2.0), Value::F64(2.0)),
            (ColumnType::Bool, json!(true), Value::Bool(true)),
            (ColumnType::Tag32, json!("alpha"), Value::Tag32(alp)),
        ];
        for (ty, j, v) in cases {
            assert_eq!(Value::from_json(ty, &j, Some(&dict)).unwrap(), v);
            assert_eq!(v.to_json(Some(&dict)), j);
        }
        assert_eq!(
            Value::from_json(ColumnType::Tag32, &json!(alp), Some(&dict)).unwrap(),
            Value::Tag32(alp)
        );
        assert_eq!(Value::Tag32(alp).to_json(None), json!(alp));
        assert_eq!(
            Value::from_json(ColumnType::F64, &json!(2), Some(&dict)).unwrap(),
            Value::F64(2.0)
        );
    }

    #[test]
    fn json_conversion_errors_are_descriptive() {
        let dict = Dictionary::new();
        assert!(matches!(
            Value::from_json(ColumnType::Tag32, &json!("nope"), Some(&dict)),
            Err(ValueError::UnknownTag(_))
        ));
        assert!(matches!(
            Value::from_json(ColumnType::U32, &json!(-1), None),
            Err(ValueError::TypeMismatch { .. })
        ));
        assert!(matches!(
            Value::from_json(ColumnType::U32, &json!(5_000_000_000u64), None),
            Err(ValueError::OutOfRange { .. })
        ));
        assert!(matches!(
            Value::from_json(ColumnType::U64, &json!("1"), None),
            Err(ValueError::TypeMismatch { .. })
        ));
        assert!(matches!(
            Value::from_json(ColumnType::Bool, &json!(1), None),
            Err(ValueError::TypeMismatch { .. })
        ));
        assert!(matches!(
            Value::from_json(ColumnType::F64, &json!(null), None),
            Err(ValueError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn value_ref_compares_with_value() {
        assert_eq!(ValueRef::U64(3), Value::U64(3));
        assert_eq!(Value::U64(3), ValueRef::U64(3));
        assert_ne!(ValueRef::Null, Value::U64(3));
        let v = Value::I64(-1);
        assert_eq!(ValueRef::Borrowed(&v).to_value(), Some(Value::I64(-1)));
        assert_eq!(ValueRef::Null.to_value(), None);
    }

    #[test]
    fn type_mismatch_helper() {
        assert_eq!(
            ValueError::type_mismatch(ColumnType::U32, "string"),
            ValueError::TypeMismatch {
                expected: ColumnType::U32,
                got: "string".to_string()
            }
        );
    }
}
