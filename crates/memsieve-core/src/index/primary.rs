//! Primary-key hash index.

use super::IndexError;
use crate::schema::ColumnType;
use crate::store::RowStore;
use crate::value::{RowId, Value};
use hashbrown::HashMap;
use std::borrow::Borrow;
use std::fmt;
use std::hash::{Hash, Hasher};

const INLINE_CAP: usize = 32;

/// Compact encoded composite key.
///
/// Keys up to 32 bytes are stored inline (no heap allocation); larger keys
/// spill to a boxed slice. Hashing and equality are defined on the raw byte
/// slice, and `Borrow<[u8]>` allows allocation-free lookups with a scratch
/// buffer.
#[derive(Clone)]
pub struct EncodedKey {
    inline: [u8; INLINE_CAP],
    len: usize,
    heap: Option<Box<[u8]>>,
}

impl EncodedKey {
    /// Creates a key from encoded bytes, storing small keys inline.
    pub fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= INLINE_CAP {
            let mut inline = [0u8; INLINE_CAP];
            inline[..bytes.len()].copy_from_slice(bytes);
            Self {
                inline,
                len: bytes.len(),
                heap: None,
            }
        } else {
            Self {
                inline: [0u8; INLINE_CAP],
                len: bytes.len(),
                heap: Some(bytes.to_vec().into_boxed_slice()),
            }
        }
    }

    /// Encoded bytes.
    pub fn as_slice(&self) -> &[u8] {
        match &self.heap {
            Some(h) => h,
            None => &self.inline[..self.len],
        }
    }

    /// True when the key is stored inline.
    pub fn is_inline(&self) -> bool {
        self.heap.is_none()
    }

    /// Length in bytes.
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    /// True when the key encodes zero bytes.
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}

impl fmt::Debug for EncodedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("EncodedKey").field(&self.as_slice()).finish()
    }
}

impl PartialEq for EncodedKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for EncodedKey {}

impl Hash for EncodedKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl Borrow<[u8]> for EncodedKey {
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

fn write_value_into(v: Value, out: &mut [u8]) {
    let key = v.sort_key();
    match v.ty().encoded_width() {
        1 => out[0] = key as u8,
        4 => out[..4].copy_from_slice(&(key as u32).to_be_bytes()),
        _ => out[..8].copy_from_slice(&key.to_be_bytes()),
    }
}

fn write_values_into(values: &[Value], out: &mut [u8]) {
    let mut pos = 0;
    for v in values {
        let w = v.ty().encoded_width();
        write_value_into(*v, &mut out[pos..pos + w]);
        pos += w;
    }
}

/// Encodes values into a composite key using the fixed-width sortable
/// encoding.
pub fn encode_key(values: &[Value]) -> EncodedKey {
    let width: usize = values.iter().map(|v| v.ty().encoded_width()).sum();
    let mut bytes = Vec::with_capacity(width);
    for v in values {
        v.encode_sortable(&mut bytes);
    }
    EncodedKey::from_slice(&bytes)
}

/// Hash index mapping composite primary keys to [`RowId`].
#[derive(Debug, Clone, Default)]
pub struct PrimaryIndex {
    key_types: Vec<ColumnType>,
    width: usize,
    map: HashMap<EncodedKey, RowId>,
}

impl PrimaryIndex {
    /// Creates an empty index for the given key column types.
    pub fn new(key_types: Vec<ColumnType>) -> Self {
        let width: usize = key_types.iter().map(|t| t.encoded_width()).sum();
        Self {
            key_types,
            width,
            map: HashMap::new(),
        }
    }

    /// Key column types.
    pub fn key_types(&self) -> &[ColumnType] {
        &self.key_types
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// True when the index is empty.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Removes all entries.
    pub fn clear(&mut self) {
        self.map.clear();
    }

    fn validate_key(&self, key: &[Value]) -> Result<(), IndexError> {
        if key.len() != self.key_types.len() {
            return Err(IndexError::KeyWidthMismatch {
                expected: self.key_types.len(),
                got: key.len(),
            });
        }
        for (col, (value, expected)) in key.iter().zip(&self.key_types).enumerate() {
            if value.ty() != *expected {
                return Err(IndexError::KeyTypeMismatch {
                    col,
                    expected: *expected,
                    got: value.ty(),
                });
            }
        }
        Ok(())
    }

    /// Encodes and validates a key, returning an inline key when possible.
    fn encode(&self, key: &[Value]) -> Result<EncodedKey, IndexError> {
        self.validate_key(key)?;
        if self.width <= 64 {
            let mut buf = [0u8; 64];
            write_values_into(key, &mut buf[..self.width]);
            Ok(EncodedKey::from_slice(&buf[..self.width]))
        } else {
            Ok(encode_key(key))
        }
    }

    /// Inserts a new key. Returns [`IndexError::DuplicateKey`] if present.
    pub fn insert(&mut self, key: &[Value], row_id: RowId) -> Result<(), IndexError> {
        let encoded = self.encode(key)?;
        if self.map.contains_key(encoded.as_slice()) {
            return Err(IndexError::DuplicateKey);
        }
        self.map.insert(encoded, row_id);
        Ok(())
    }

    /// Inserts or replaces a key, returning the previous row id.
    pub fn upsert(&mut self, key: &[Value], row_id: RowId) -> Result<Option<RowId>, IndexError> {
        let encoded = self.encode(key)?;
        Ok(self.map.insert(encoded, row_id))
    }

    /// Removes a key, returning its row id.
    pub fn erase(&mut self, key: &[Value]) -> Result<Option<RowId>, IndexError> {
        let encoded = self.encode(key)?;
        Ok(self.map.remove(encoded.as_slice()))
    }

    /// Looks up a key without allocating for keys up to 64 bytes.
    pub fn get(&self, key: &[Value]) -> Result<Option<RowId>, IndexError> {
        self.validate_key(key)?;
        if self.width <= 64 {
            let mut buf = [0u8; 64];
            write_values_into(key, &mut buf[..self.width]);
            Ok(self.map.get(&buf[..self.width] as &[u8]).copied())
        } else {
            let encoded = encode_key(key);
            Ok(self.map.get(encoded.as_slice()).copied())
        }
    }

    /// Looks up raw encoded key bytes.
    pub fn get_encoded(&self, bytes: &[u8]) -> Option<RowId> {
        self.map.get(bytes).copied()
    }

    /// True when the key is present.
    pub fn contains(&self, key: &[Value]) -> bool {
        self.get(key).ok().flatten().is_some()
    }

    /// Rebuilds the index from the live rows of `store`, reading columns
    /// `key_cols` in order.
    pub fn rebuild_from_columns(
        &mut self,
        store: &RowStore,
        key_cols: &[usize],
    ) -> Result<(), IndexError> {
        if key_cols.len() != self.key_types.len() {
            return Err(IndexError::KeyWidthMismatch {
                expected: self.key_types.len(),
                got: key_cols.len(),
            });
        }
        for (col, &expected) in key_cols.iter().enumerate() {
            let actual = store
                .schema()
                .column_type_at(col)
                .ok_or_else(|| IndexError::Invariant(format!("column {col} out of range")))?;
            if actual != self.key_types[col] {
                return Err(IndexError::KeyTypeMismatch {
                    col,
                    expected: self.key_types[col],
                    got: actual,
                });
            }
        }
        self.map.clear();
        let mut key = Vec::with_capacity(key_cols.len());
        for row in store.iter_live() {
            key.clear();
            for &col in key_cols {
                key.push(
                    store
                        .get_value_checked(row, col)
                        .map_err(|e| IndexError::Invariant(e.to_string()))?,
                );
            }
            self.insert(&key, row)?;
        }
        Ok(())
    }

    /// Verifies that every live row has exactly one index entry and every
    /// entry points at a matching live row.
    pub fn check_invariants(&self, store: &RowStore, key_cols: &[usize]) -> Result<(), String> {
        if key_cols.len() != self.key_types.len() {
            return Err(format!(
                "key column count {} != key type count {}",
                key_cols.len(),
                self.key_types.len()
            ));
        }
        if self.map.len() != store.live_count() {
            return Err(format!(
                "index has {} entries but store has {} live rows",
                self.map.len(),
                store.live_count()
            ));
        }
        for row in store.iter_live() {
            let mut key = Vec::with_capacity(key_cols.len());
            for &col in key_cols {
                key.push(
                    store
                        .get_value_checked(row, col)
                        .map_err(|e| e.to_string())?,
                );
            }
            let encoded = self.encode(&key).map_err(|e| e.to_string())?;
            match self.map.get(encoded.as_slice()) {
                Some(&found) if found == row => {}
                Some(&found) => return Err(format!("live row {row} maps to row {found} in index")),
                None => return Err(format!("live row {row} missing from index")),
            }
        }
        for (key, &row) in &self.map {
            if !store.is_alive(row) {
                return Err(format!("index entry points at dead row {row}"));
            }
            let mut expected_key = Vec::with_capacity(key_cols.len());
            for &col in key_cols {
                expected_key.push(
                    store
                        .get_value_checked(row, col)
                        .map_err(|e| e.to_string())?,
                );
            }
            let encoded = self.encode(&expected_key).map_err(|e| e.to_string())?;
            if encoded.as_slice() != key.as_slice() {
                return Err(format!("index entry for row {row} has wrong key"));
            }
        }
        Ok(())
    }

    /// Approximate heap usage in bytes.
    pub fn memory_usage(&self) -> usize {
        let entry = std::mem::size_of::<EncodedKey>() + std::mem::size_of::<RowId>();
        let heap_keys: usize = self
            .map
            .keys()
            .filter(|k| !k.is_inline())
            .map(|k| k.len())
            .sum();
        self.map.capacity() * (entry + 1) + heap_keys
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};
    use crate::store::RowStore;
    use crate::value::Value;
    use proptest::prelude::*;
    use std::borrow::Borrow;
    use std::sync::Arc;

    #[test]
    fn single_key_operations() {
        let mut idx = PrimaryIndex::new(vec![ColumnType::U64]);
        assert_eq!(idx.len(), 0);
        assert!(idx.is_empty());
        idx.insert(&[Value::U64(10)], 5).unwrap();
        idx.insert(&[Value::U64(11)], 6).unwrap();
        assert_eq!(idx.get(&[Value::U64(10)]).unwrap(), Some(5));
        assert_eq!(idx.get(&[Value::U64(11)]).unwrap(), Some(6));
        assert_eq!(idx.get(&[Value::U64(12)]).unwrap(), None);
        assert!(idx.contains(&[Value::U64(10)]));
        assert!(!idx.contains(&[Value::U64(12)]));
        assert_eq!(idx.len(), 2);
        assert!(matches!(
            idx.insert(&[Value::U64(10)], 9),
            Err(IndexError::DuplicateKey)
        ));
        assert_eq!(idx.get(&[Value::U64(10)]).unwrap(), Some(5));
        assert_eq!(idx.upsert(&[Value::U64(10)], 9).unwrap(), Some(5));
        assert_eq!(idx.get(&[Value::U64(10)]).unwrap(), Some(9));
        assert_eq!(idx.erase(&[Value::U64(10)]).unwrap(), Some(9));
        assert_eq!(idx.erase(&[Value::U64(10)]).unwrap(), None);
        assert_eq!(idx.len(), 1);
        idx.clear();
        assert!(idx.is_empty());
        assert_eq!(idx.get(&[Value::U64(11)]).unwrap(), None);
    }

    #[test]
    fn all_column_types_and_composite_keys() {
        let mut idx = PrimaryIndex::new(vec![
            ColumnType::U32,
            ColumnType::U64,
            ColumnType::I64,
            ColumnType::F64,
            ColumnType::Bool,
            ColumnType::Tag32,
        ]);
        let key = vec![
            Value::U32(1),
            Value::U64(u64::MAX),
            Value::I64(-7),
            Value::F64(-0.5),
            Value::Bool(true),
            Value::Tag32(3),
        ];
        idx.insert(&key, 42).unwrap();
        assert_eq!(idx.get(&key).unwrap(), Some(42));
        let mut other = key.clone();
        other[3] = Value::F64(-0.0);
        assert_eq!(idx.get(&other).unwrap(), None);
        assert!(matches!(
            idx.get(&key[..2]),
            Err(IndexError::KeyWidthMismatch {
                expected: 6,
                got: 2
            })
        ));
        let mut wrong = key.clone();
        wrong[0] = Value::U64(1);
        assert!(matches!(
            idx.get(&wrong),
            Err(IndexError::KeyTypeMismatch { col: 0, .. })
        ));
    }

    #[test]
    fn small_keys_stay_inline() {
        let k = encode_key(&[Value::U64(7)]);
        assert!(k.is_inline());
        assert_eq!(k.as_slice().len(), 8);
        let big = encode_key(&[
            Value::U64(1),
            Value::U64(2),
            Value::U64(3),
            Value::U64(4),
            Value::U64(5),
        ]);
        assert!(!big.is_inline());
        assert_eq!(big.as_slice().len(), 40);
        // Borrowed lookup by raw bytes uses slice equality/hash.
        let mut idx = PrimaryIndex::new(vec![ColumnType::U32]);
        idx.insert(&[Value::U32(9)], 0).unwrap();
        let mut bytes = Vec::new();
        Value::U32(9).encode_sortable(&mut bytes);
        assert_eq!(idx.get_encoded(&bytes), Some(0));
        assert_eq!(idx.get_encoded(&[]), None);
        let borrowed: &[u8] = &bytes;
        assert_eq!(idx.map.get(borrowed), Some(&0));
        let _: &[u8] = k.borrow();
    }

    fn test_schema() -> Arc<TableSchema> {
        Arc::new(
            TableSchema::builder("t")
                .columns([
                    ("a", ColumnType::U32),
                    ("b", ColumnType::I64),
                    ("v", ColumnType::U64),
                ])
                .primary_key(["a", "b"])
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn rebuild_from_columns_and_invariants() {
        let schema = test_schema();
        let mut store = RowStore::new(Arc::clone(&schema));
        let mut idx = PrimaryIndex::new(vec![ColumnType::U32, ColumnType::I64]);
        for i in 0..20u32 {
            let vals = vec![
                Value::U32(i % 5),
                Value::I64(i as i64 - 10),
                Value::U64(i as u64),
            ];
            let row = store.insert_row(&vals).unwrap();
            idx.insert(&vals[..2], row).unwrap();
        }
        idx.rebuild_from_columns(&store, schema.primary_key_columns())
            .unwrap();
        idx.check_invariants(&store, schema.primary_key_columns())
            .unwrap();
        assert_eq!(idx.len(), 20);
        for i in 0..20u32 {
            let key = [Value::U32(i % 5), Value::I64(i as i64 - 10)];
            assert_eq!(idx.get(&key).unwrap(), Some(i));
        }
        // injected corruption is detected
        idx.map.insert(EncodedKey::from_slice(b"junk"), 0);
        assert!(idx
            .check_invariants(&store, schema.primary_key_columns())
            .is_err());
    }

    #[test]
    fn rebuild_after_delete() {
        let schema = test_schema();
        let mut store = RowStore::new(Arc::clone(&schema));
        let mut idx = PrimaryIndex::new(vec![ColumnType::U32, ColumnType::I64]);
        let r0 = store
            .insert_row(&[Value::U32(1), Value::I64(1), Value::U64(0)])
            .unwrap();
        let r1 = store
            .insert_row(&[Value::U32(1), Value::I64(2), Value::U64(0)])
            .unwrap();
        idx.insert(&[Value::U32(1), Value::I64(1)], r0).unwrap();
        idx.insert(&[Value::U32(1), Value::I64(2)], r1).unwrap();
        store.delete_row(r0).unwrap();
        idx.erase(&[Value::U32(1), Value::I64(1)]).unwrap();
        let mut rebuilt = PrimaryIndex::new(vec![ColumnType::U32, ColumnType::I64]);
        rebuilt
            .rebuild_from_columns(&store, schema.primary_key_columns())
            .unwrap();
        assert_eq!(rebuilt.len(), idx.len());
        assert_eq!(
            rebuilt.get(&[Value::U32(1), Value::I64(2)]).unwrap(),
            Some(r1)
        );
        assert_eq!(rebuilt.get(&[Value::U32(1), Value::I64(1)]).unwrap(), None);
        rebuilt
            .check_invariants(&store, schema.primary_key_columns())
            .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]
        #[test]
        fn incremental_maintenance_equals_rebuild(keys in prop::collection::vec((any::<u32>(), any::<i64>(), any::<u64>()), 0..80)) {
            let schema = test_schema();
            let mut store = RowStore::new(Arc::clone(&schema));
            let mut inc = PrimaryIndex::new(vec![ColumnType::U32, ColumnType::I64]);
            let mut inserted: Vec<((u32, i64), RowId)> = Vec::new();
            for (a, b, v) in keys {
                let vals = vec![Value::U32(a), Value::I64(b), Value::U64(v)];
                if inc.get(&vals[..2]).unwrap().is_none() {
                    let row = store.insert_row(&vals).unwrap();
                    inc.insert(&vals[..2], row).unwrap();
                    inserted.push(((a, b), row));
                }
            }
            // delete a deterministic subset
            for (i, ((a, b), row)) in inserted.iter().enumerate() {
                if i % 3 == 0 {
                    store.delete_row(*row).unwrap();
                    inc.erase(&[Value::U32(*a), Value::I64(*b)]).unwrap();
                }
            }
            let mut fresh = PrimaryIndex::new(vec![ColumnType::U32, ColumnType::I64]);
            fresh.rebuild_from_columns(&store, schema.primary_key_columns()).unwrap();
            prop_assert_eq!(inc.len(), fresh.len());
            for ((a, b), _) in &inserted {
                let key = [Value::U32(*a), Value::I64(*b)];
                prop_assert_eq!(inc.get(&key).unwrap(), fresh.get(&key).unwrap());
            }
            inc.check_invariants(&store, schema.primary_key_columns()).map_err(proptest::test_runner::TestCaseError::fail)?;
            fresh.check_invariants(&store, schema.primary_key_columns()).map_err(proptest::test_runner::TestCaseError::fail)?;
        }
    }
}
