//! Primary-key hash index.

use super::{mix_hash, shard_bits_for, IndexError};
use crate::schema::ColumnType;
use crate::snapshot::codec::{self, BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::store::RowStore;
use crate::value::{RowId, Value};
use hashbrown::HashMap;
use std::borrow::Borrow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};
use std::sync::Arc;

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

/// Sharded copy-on-write hash index mapping composite primary keys to
/// [`RowId`].
///
/// Keys are partitioned into a power-of-two number of shards by a hash of the
/// encoded key. The shard vector holds `Arc<HashMap>`s: cloning the index is
/// cheap (one `Arc` bump per shard) and insert/erase clone only the touched
/// shard. Shard count grows automatically (rehashing) so large tables keep
/// ~[`PRIMARY_ENTRIES_PER_SHARD`] entries per shard and small sparse batches
/// touch only a small fraction of the index.
#[derive(Debug, Clone)]
pub struct PrimaryIndex {
    key_types: Vec<ColumnType>,
    width: usize,
    shard_bits: u32,
    shards: Arc<Vec<Option<Arc<ShardMap>>>>,
    len: usize,
}

/// One primary-index shard: a hash map plus cached heap bytes of keys that
/// spilled out of the inline representation, so memory accounting is O(1)
/// per shard instead of iterating every entry.
#[derive(Debug, Clone)]
struct ShardMap {
    map: HashMap<EncodedKey, RowId>,
    heap_key_bytes: usize,
}

impl ShardMap {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            heap_key_bytes: 0,
        }
    }

    fn with_capacity(entries: usize) -> Self {
        Self {
            map: HashMap::with_capacity_and_hasher(entries, Default::default()),
            heap_key_bytes: 0,
        }
    }

    fn insert(&mut self, key: EncodedKey, row: RowId) -> Option<RowId> {
        let heap_len = if key.is_inline() { 0 } else { key.len() };
        let prev = self.map.insert(key, row);
        if prev.is_none() {
            self.heap_key_bytes += heap_len;
        }
        prev
    }

    /// Inserts only if absent, hashing the key once.
    fn insert_if_absent(&mut self, key: EncodedKey, row: RowId) -> bool {
        let heap_len = if key.is_inline() { 0 } else { key.len() };
        match self.map.entry(key) {
            hashbrown::hash_map::Entry::Occupied(_) => false,
            hashbrown::hash_map::Entry::Vacant(slot) => {
                slot.insert(row);
                self.heap_key_bytes += heap_len;
                true
            }
        }
    }

    fn remove(&mut self, key: &[u8]) -> Option<RowId> {
        let removed = self.map.remove(key);
        if removed.is_some() && key.len() > INLINE_CAP {
            self.heap_key_bytes -= key.len();
        }
        removed
    }

    fn memory_usage(&self) -> usize {
        let entry = std::mem::size_of::<EncodedKey>() + std::mem::size_of::<RowId>();
        self.map.capacity() * (entry + 1) + self.heap_key_bytes
    }
}

/// Target number of entries per shard before rehashing.
pub const PRIMARY_ENTRIES_PER_SHARD: usize = 32;

impl Default for PrimaryIndex {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl PrimaryIndex {
    /// Creates an empty index for the given key column types.
    pub fn new(key_types: Vec<ColumnType>) -> Self {
        let width: usize = key_types.iter().map(|t| t.encoded_width()).sum();
        Self {
            key_types,
            width,
            shard_bits: 0,
            shards: Arc::new(vec![None]),
            len: 0,
        }
    }

    /// Key column types.
    pub fn key_types(&self) -> &[ColumnType] {
        &self.key_types
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True when the index is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Removes all entries.
    pub fn clear(&mut self) {
        self.shard_bits = 0;
        self.shards = Arc::new(vec![None]);
        self.len = 0;
    }

    #[inline]
    fn shard_index(&self, bytes: &[u8]) -> usize {
        let mask = (1usize << self.shard_bits) - 1;
        (mix_hash(bytes) as usize) & mask
    }

    fn ensure_shard_map(&mut self, idx: usize) -> &mut ShardMap {
        let shards = Arc::make_mut(&mut self.shards);
        let slot = shards[idx].get_or_insert_with(|| Arc::new(ShardMap::new()));
        Arc::make_mut(slot)
    }

    fn maybe_grow(&mut self) {
        let needed_shards = (self.len + 1).div_ceil(PRIMARY_ENTRIES_PER_SHARD);
        if needed_shards > (1usize << self.shard_bits) {
            self.rehash(shard_bits_for(self.len + 1, PRIMARY_ENTRIES_PER_SHARD));
        }
    }

    fn rehash(&mut self, new_bits: u32) {
        let new_len = 1usize << new_bits;
        let old = std::mem::replace(&mut self.shards, Arc::new(vec![None; new_len]));
        self.shard_bits = new_bits;
        let mask = new_len - 1;
        let mut new_shards: Vec<Option<Arc<ShardMap>>> = vec![None; new_len];
        for shard in old.iter().flatten() {
            for (key, row) in &shard.map {
                let idx = (mix_hash(key.as_slice()) as usize) & mask;
                let slot = new_shards[idx].get_or_insert_with(|| Arc::new(ShardMap::new()));
                Arc::make_mut(slot).insert(key.clone(), *row);
            }
        }
        self.shards = Arc::new(new_shards);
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

    /// Pre-grows the shard table for `additional` more entries.
    ///
    /// Subsequent inserts up to that size avoid the incremental rehash
    /// cascade (bulk preloads call this with the expected row count).
    pub fn reserve(&mut self, additional: usize) {
        let target = shard_bits_for(
            self.len.saturating_add(additional),
            PRIMARY_ENTRIES_PER_SHARD,
        );
        if target > self.shard_bits {
            self.rehash(target);
        }
    }

    /// Inserts a single-column key without building a key vector.
    ///
    /// Returns `Ok(false)` if the key already exists (no mutation).
    pub fn try_insert_single(&mut self, value: Value, row_id: RowId) -> Result<bool, IndexError> {
        if self.key_types.len() != 1 {
            return Err(IndexError::KeyWidthMismatch {
                expected: 1,
                got: self.key_types.len(),
            });
        }
        if value.ty() != self.key_types[0] {
            return Err(IndexError::KeyTypeMismatch {
                col: 0,
                expected: self.key_types[0],
                got: value.ty(),
            });
        }
        let mut buf = [0u8; 8];
        write_value_into(value, &mut buf[..self.width]);
        let bytes = &buf[..self.width];
        self.maybe_grow();
        let idx = self.shard_index(bytes);
        if !self
            .ensure_shard_map(idx)
            .insert_if_absent(EncodedKey::from_slice(bytes), row_id)
        {
            return Ok(false);
        }
        self.len += 1;
        Ok(true)
    }

    /// Inserts a new key. Returns [`IndexError::DuplicateKey`] if present.
    pub fn insert(&mut self, key: &[Value], row_id: RowId) -> Result<(), IndexError> {
        let encoded = self.encode(key)?;
        let idx = self.shard_index(encoded.as_slice());
        if self.shards[idx]
            .as_ref()
            .is_some_and(|m| m.map.contains_key(encoded.as_slice()))
        {
            return Err(IndexError::DuplicateKey);
        }
        self.maybe_grow();
        let idx = self.shard_index(encoded.as_slice());
        self.ensure_shard_map(idx).insert(encoded, row_id);
        self.len += 1;
        Ok(())
    }

    /// Inserts or replaces a key, returning the previous row id.
    pub fn upsert(&mut self, key: &[Value], row_id: RowId) -> Result<Option<RowId>, IndexError> {
        let encoded = self.encode(key)?;
        let idx = self.shard_index(encoded.as_slice());
        let existed = self.shards[idx]
            .as_ref()
            .is_some_and(|m| m.map.contains_key(encoded.as_slice()));
        if !existed {
            self.maybe_grow();
        }
        let idx = self.shard_index(encoded.as_slice());
        let prev = self.ensure_shard_map(idx).insert(encoded, row_id);
        if prev.is_none() {
            self.len += 1;
        }
        Ok(prev)
    }

    /// Removes a key, returning its row id.
    pub fn erase(&mut self, key: &[Value]) -> Result<Option<RowId>, IndexError> {
        let encoded = self.encode(key)?;
        let idx = self.shard_index(encoded.as_slice());
        let Some(shard) = self.shards[idx].as_ref() else {
            return Ok(None);
        };
        if !shard.map.contains_key(encoded.as_slice()) {
            return Ok(None);
        }
        let (removed, empty) = {
            let map = self.ensure_shard_map(idx);
            let removed = map.remove(encoded.as_slice());
            (removed, map.map.is_empty())
        };
        if empty {
            Arc::make_mut(&mut self.shards)[idx] = None;
        }
        if removed.is_some() {
            self.len -= 1;
        }
        Ok(removed)
    }

    /// Looks up a single-column key without building a key slice.
    ///
    /// Returns a key-width/type error if this index is not a single-column
    /// index or `value` has the wrong type.
    pub fn get_single(&self, value: Value) -> Result<Option<RowId>, IndexError> {
        if self.key_types.len() != 1 {
            return Err(IndexError::KeyWidthMismatch {
                expected: 1,
                got: self.key_types.len(),
            });
        }
        if value.ty() != self.key_types[0] {
            return Err(IndexError::KeyTypeMismatch {
                col: 0,
                expected: self.key_types[0],
                got: value.ty(),
            });
        }
        let mut buf = [0u8; 8];
        write_value_into(value, &mut buf[..self.width]);
        Ok(self.get_encoded(&buf[..self.width]))
    }

    /// Looks up a key without allocating for keys up to 64 bytes.
    pub fn get(&self, key: &[Value]) -> Result<Option<RowId>, IndexError> {
        self.validate_key(key)?;
        if self.width <= 64 {
            let mut buf = [0u8; 64];
            write_values_into(key, &mut buf[..self.width]);
            let bytes = &buf[..self.width];
            Ok(self.get_encoded(bytes))
        } else {
            let encoded = encode_key(key);
            Ok(self.get_encoded(encoded.as_slice()))
        }
    }

    /// Looks up raw encoded key bytes.
    pub fn get_encoded(&self, bytes: &[u8]) -> Option<RowId> {
        let idx = self.shard_index(bytes);
        self.shards[idx]
            .as_ref()
            .and_then(|m| m.map.get(bytes).copied())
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
        for col in 0..key_cols.len() {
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
        self.clear();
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
        let mut total = 0usize;
        for shard in self.shards.iter() {
            let Some(shard) = shard else { continue };
            total += shard.map.len();
            for (key, &row) in shard.map.iter() {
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
        }
        if total != self.len {
            return Err(format!(
                "index shard entries {total} disagree with len {}",
                self.len
            ));
        }
        if self.len != store.live_count() {
            return Err(format!(
                "index has {} entries but store has {} live rows",
                self.len,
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
            match self.get_encoded(encoded.as_slice()) {
                Some(found) if found == row => {}
                Some(found) => return Err(format!("live row {row} maps to row {found} in index")),
                None => return Err(format!("live row {row} missing from index")),
            }
        }
        Ok(())
    }

    /// Logical and unique heap usage computed in one pass over shards.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let meta = self.shards.capacity() * std::mem::size_of::<Option<Arc<ShardMap>>>()
            + std::mem::size_of::<Self>();
        // The shard vector itself is copy-on-write; when it is shared with a
        // cloned index none of the inner shard maps are exclusively owned.
        let outer_unique = Arc::strong_count(&self.shards) == 1;
        let mut logical = meta;
        let mut unique = meta;
        for shard in self.shards.iter().flatten() {
            let memory = shard.memory_usage();
            logical += memory;
            if outer_unique && Arc::strong_count(shard) == 1 {
                unique += memory;
            }
        }
        (logical, unique)
    }

    /// Approximate heap usage in bytes (sharing counted in full).
    pub fn memory_usage(&self) -> usize {
        self.memory_usage_pair().0
    }

    /// Heap bytes exclusively owned by this index instance.
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Deep copy that unshares every shard map.
    pub fn deep_clone(&self) -> Self {
        Self {
            key_types: self.key_types.clone(),
            width: self.width,
            shard_bits: self.shard_bits,
            shards: Arc::new(
                self.shards
                    .iter()
                    .map(|s| s.as_ref().map(|m| Arc::new((**m).clone())))
                    .collect(),
            ),
            len: self.len,
        }
    }

    /// Writes the shard layout and every `(encoded key, RowId)` entry.
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        w.u32(self.key_types.len() as u32)?;
        for &ty in &self.key_types {
            w.u8(codec::type_tag(ty))?;
        }
        w.u32(self.width as u32)?;
        w.u32(self.shard_bits)?;
        w.u64(self.len as u64)?;
        let shard_count = 1usize << self.shard_bits;
        w.u32(shard_count as u32)?;
        for shard in self.shards.iter() {
            match shard {
                None => w.u8(0)?,
                Some(map) => {
                    w.u8(1)?;
                    w.u64(map.map.len() as u64)?;
                    for (key, &row) in &map.map {
                        let bytes = key.as_slice();
                        w.u32(bytes.len() as u32)?;
                        w.bytes(bytes)?;
                        w.u32(row)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads a primary index written by [`write_snapshot`](Self::write_snapshot),
    /// pre-sizing each shard map to its stored entry count and verifying that
    /// keys/types/shards/rows agree with the restored store.
    pub(crate) fn read_snapshot<R: Read>(
        r: &mut BinReader<R>,
        key_types: Vec<ColumnType>,
        store: &RowStore,
    ) -> Result<Self, SnapshotError> {
        let ntypes = r.u32("primary key type count")? as usize;
        if ntypes != key_types.len() {
            return Err(SnapshotError::Schema(format!(
                "primary key has {ntypes} columns in snapshot, schema has {}",
                key_types.len()
            )));
        }
        for &expected in &key_types {
            let tag = r.u8("primary key type")?;
            let got = codec::type_from_tag(tag).ok_or_else(|| {
                SnapshotError::Corrupt(format!("unknown primary key type tag {tag}"))
            })?;
            if got != expected {
                return Err(SnapshotError::Schema(format!(
                    "primary key type mismatch: snapshot has {got}, schema has {expected}"
                )));
            }
        }
        let width = r.u32("primary key width")? as usize;
        let expected_width: usize = key_types.iter().map(|t| t.encoded_width()).sum();
        if width != expected_width {
            return Err(SnapshotError::Schema(format!(
                "primary key width mismatch: snapshot has {width}, schema has {expected_width}"
            )));
        }
        let shard_bits = r.u32("primary shard bits")?;
        let len_u64 = r.u64("primary entry count")?;
        if len_u64 > u64::from(u32::MAX) {
            return Err(SnapshotError::Corrupt(format!(
                "primary index entry count {len_u64} exceeds row-id space"
            )));
        }
        let len = len_u64 as usize;
        if len != store.live_count() {
            return Err(SnapshotError::Corrupt(format!(
                "primary index has {len} entries but store has {} live rows",
                store.live_count()
            )));
        }
        let shard_count = r.u32("primary shard count")? as usize;
        if shard_bits > 24
            || shard_count != 1usize << shard_bits
            || shard_count as u64 > r.remaining()
            || shard_count > (len.max(1).next_power_of_two().saturating_mul(2)).max(64)
        {
            return Err(SnapshotError::Corrupt(format!(
                "invalid primary shard layout: shard_bits={shard_bits}, shard_count={shard_count}"
            )));
        }
        let mask = shard_count - 1;
        let mut shards: Vec<Option<Arc<ShardMap>>> = Vec::with_capacity(shard_count);
        let mut total = 0usize;
        for shard_idx in 0..shard_count {
            match r.u8("primary shard presence")? {
                0 => shards.push(None),
                1 => {
                    let entry_u64 = r.u64("primary shard entry count")?;
                    if entry_u64 > u64::from(u32::MAX) {
                        return Err(SnapshotError::Corrupt(format!(
                            "primary shard {shard_idx} entry count {entry_u64} out of range"
                        )));
                    }
                    let entry_count = entry_u64 as usize;
                    let min_bytes = entry_count.saturating_mul(width + 8) as u64;
                    if min_bytes > r.remaining() {
                        return Err(SnapshotError::Corrupt(format!(
                            "primary shard {shard_idx} entry count {entry_count} exceeds remaining snapshot bytes"
                        )));
                    }
                    let mut map = ShardMap::with_capacity(entry_count);
                    for _ in 0..entry_count {
                        let key_len = r.u32("primary key length")? as usize;
                        if key_len != width {
                            return Err(SnapshotError::Corrupt(format!(
                                "primary key length {key_len} does not match key width {width}"
                            )));
                        }
                        let key_bytes = r.bytes(key_len, "primary key bytes")?;
                        let row = r.u32("primary key row id")?;
                        if row as usize >= store.row_count() || !store.is_alive(row) {
                            return Err(SnapshotError::Corrupt(format!(
                                "primary index entry points at non-live row {row}"
                            )));
                        }
                        let expected_shard = (mix_hash(&key_bytes) as usize) & mask;
                        if expected_shard != shard_idx {
                            return Err(SnapshotError::Corrupt(format!(
                                "primary key entry stored in shard {shard_idx}, expected shard {expected_shard}"
                            )));
                        }
                        if map
                            .insert(EncodedKey::from_slice(&key_bytes), row)
                            .is_some()
                        {
                            return Err(SnapshotError::Corrupt(
                                "duplicate primary key entry in snapshot".into(),
                            ));
                        }
                    }
                    total += entry_count;
                    shards.push(Some(Arc::new(map)));
                }
                other => {
                    return Err(SnapshotError::Corrupt(format!(
                        "invalid primary shard presence byte {other}"
                    )))
                }
            }
        }
        if total != len {
            return Err(SnapshotError::Corrupt(format!(
                "primary index shard entries {total} disagree with entry count {len}"
            )));
        }
        Ok(Self {
            key_types,
            width,
            shard_bits,
            shards: Arc::new(shards),
            len,
        })
    }

    #[cfg(test)]
    fn inject_raw(&mut self, bytes: &[u8], row: RowId) {
        let key = EncodedKey::from_slice(bytes);
        let idx = self.shard_index(bytes);
        self.ensure_shard_map(idx).insert(key, row);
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
        assert_eq!(idx.get_encoded(borrowed), Some(0));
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
        idx.inject_raw(b"junk", 0);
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
        #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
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

    #[test]
    fn snapshot_round_trip_restores_shard_memory_accounting() {
        use crate::snapshot::codec::{BinReader, BinWriter};
        let schema = Arc::new(
            TableSchema::builder("t")
                .columns([
                    ("a", ColumnType::U64),
                    ("b", ColumnType::U64),
                    ("c", ColumnType::U64),
                    ("d", ColumnType::U64),
                    ("e", ColumnType::U64),
                ])
                .primary_key(["a"])
                .build()
                .unwrap(),
        );
        let mut store = RowStore::new(Arc::clone(&schema));
        let key_types = vec![
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
        ];
        let mut idx = PrimaryIndex::new(key_types.clone());
        let mut keys = Vec::new();
        for i in 0..200u64 {
            let base = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let key = vec![
                Value::U64(base),
                Value::U64(base.wrapping_add(1)),
                Value::U64(base.wrapping_add(2)),
                Value::U64(base.wrapping_add(3)),
                Value::U64(base.wrapping_add(4)),
            ];
            let row = store.insert_row(&key).unwrap();
            idx.insert(&key, row).unwrap();
            keys.push(key);
        }
        let mut bytes = Vec::new();
        {
            let mut w = BinWriter::new(&mut bytes);
            idx.write_snapshot(&mut w).unwrap();
        }
        let mut r = BinReader::new(&bytes[..], bytes.len() as u64);
        let mut loaded = PrimaryIndex::read_snapshot(&mut r, key_types, &store).unwrap();
        assert_eq!(loaded.len(), 200);
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(loaded.get(key).unwrap(), Some(i as RowId));
        }
        // 5 x u64 composite keys (40 bytes) spill to the heap; the cached
        // ShardMap::heap_key_bytes field must reflect them after load.
        let heap_bytes = |idx: &PrimaryIndex| -> usize {
            idx.shards.iter().flatten().map(|m| m.heap_key_bytes).sum()
        };
        assert_eq!(heap_bytes(&loaded), 200 * 40);
        let before = loaded.memory_usage();
        loaded.erase(&keys[0]).unwrap();
        let after = loaded.memory_usage();
        assert_eq!(heap_bytes(&loaded), 199 * 40);
        assert!(before > after);
        assert_eq!(loaded.len(), 199);
    }

    #[test]
    fn shard_memory_tracks_heap_keys_and_sharing() {
        let mut idx = PrimaryIndex::new(vec![
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
            ColumnType::U64,
        ]);
        let keys: Vec<[Value; 5]> = (0..200u64)
            .map(|i| {
                [
                    Value::U64(i),
                    Value::U64(i + 1),
                    Value::U64(i + 2),
                    Value::U64(i + 3),
                    Value::U64(i + 4),
                ]
            })
            .collect();
        for (i, k) in keys.iter().enumerate() {
            idx.insert(k, i as RowId).unwrap();
        }
        let full = idx.memory_usage();
        assert!(full > 0);
        let clone = idx.clone();
        assert_eq!(clone.memory_usage(), full);
        assert!(clone.unique_memory_usage() < full);
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(idx.erase(k).unwrap(), Some(i as RowId));
        }
        assert!(idx.memory_usage() < full);
        let empty_after = idx.memory_usage();
        idx.deep_clone();
        assert!(empty_after >= std::mem::size_of::<PrimaryIndex>());
    }
}
