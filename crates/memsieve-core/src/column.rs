//! Typed column storage (`SoA`) with copy-on-write leaf chunks.
//!
//! Columns are stored as a vector of immutable leaf chunks
//! (`Vec<Arc<Chunk>>`). Cloning a [`ColumnData`] copies only the small vector
//! of chunk pointers; mutating a row clones just the touched leaf chunk
//! (`Arc::make_mut`), so an incremental batch over a large table allocates
//! memory proportional to the touched chunks rather than the whole column.

use crate::schema::ColumnType;
use crate::snapshot::codec::{self, BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::store::{StoreError, CHUNK_SIZE};
use crate::value::{Value, ValueRef};
use std::io::{Read, Write};
use std::sync::Arc;

/// Rows per copy-on-write leaf chunk.
///
/// The coarse [`CHUNK_SIZE`] (`8192`) remains the documented structural-sharing
/// boundary (`row_chunk` helpers); columns use smaller leaves so that sparse
/// random updates copy only a small fraction of a coarse chunk.
pub const LEAF_CHUNK_SIZE: usize = 64;

#[derive(Debug, Clone, PartialEq)]
enum Chunk {
    U32(Vec<u32>),
    U64(Vec<u64>),
    I64(Vec<i64>),
    F64(Vec<f64>),
    Bool(Vec<bool>),
    Tag32(Vec<u32>),
}

impl Chunk {
    fn new(ty: ColumnType) -> Self {
        match ty {
            ColumnType::U32 => Chunk::U32(Vec::with_capacity(LEAF_CHUNK_SIZE)),
            ColumnType::U64 => Chunk::U64(Vec::with_capacity(LEAF_CHUNK_SIZE)),
            ColumnType::I64 => Chunk::I64(Vec::with_capacity(LEAF_CHUNK_SIZE)),
            ColumnType::F64 => Chunk::F64(Vec::with_capacity(LEAF_CHUNK_SIZE)),
            ColumnType::Bool => Chunk::Bool(Vec::with_capacity(LEAF_CHUNK_SIZE)),
            ColumnType::Tag32 => Chunk::Tag32(Vec::with_capacity(LEAF_CHUNK_SIZE)),
        }
    }

    fn with_capacity(ty: ColumnType, cap: usize) -> Self {
        match ty {
            ColumnType::U32 => Chunk::U32(Vec::with_capacity(cap)),
            ColumnType::U64 => Chunk::U64(Vec::with_capacity(cap)),
            ColumnType::I64 => Chunk::I64(Vec::with_capacity(cap)),
            ColumnType::F64 => Chunk::F64(Vec::with_capacity(cap)),
            ColumnType::Bool => Chunk::Bool(Vec::with_capacity(cap)),
            ColumnType::Tag32 => Chunk::Tag32(Vec::with_capacity(cap)),
        }
    }

    fn ty(&self) -> ColumnType {
        match self {
            Chunk::U32(_) => ColumnType::U32,
            Chunk::U64(_) => ColumnType::U64,
            Chunk::I64(_) => ColumnType::I64,
            Chunk::F64(_) => ColumnType::F64,
            Chunk::Bool(_) => ColumnType::Bool,
            Chunk::Tag32(_) => ColumnType::Tag32,
        }
    }

    fn len(&self) -> usize {
        match self {
            Chunk::U32(v) | Chunk::Tag32(v) => v.len(),
            Chunk::U64(v) => v.len(),
            Chunk::I64(v) => v.len(),
            Chunk::F64(v) => v.len(),
            Chunk::Bool(v) => v.len(),
        }
    }

    fn capacity(&self) -> usize {
        match self {
            Chunk::U32(v) | Chunk::Tag32(v) => v.capacity(),
            Chunk::U64(v) => v.capacity(),
            Chunk::I64(v) => v.capacity(),
            Chunk::F64(v) => v.capacity(),
            Chunk::Bool(v) => v.capacity(),
        }
    }

    fn element_size(&self) -> usize {
        match self {
            Chunk::U32(_) | Chunk::Tag32(_) => 4,
            Chunk::U64(_) | Chunk::I64(_) | Chunk::F64(_) => 8,
            Chunk::Bool(_) => 1,
        }
    }

    fn memory_usage(&self) -> usize {
        self.capacity() * self.element_size()
    }

    fn push(&mut self, value: Value) -> Result<(), StoreError> {
        match (self, value) {
            (Chunk::U32(v), Value::U32(x)) => v.push(x),
            (Chunk::U64(v), Value::U64(x)) => v.push(x),
            (Chunk::I64(v), Value::I64(x)) => v.push(x),
            (Chunk::F64(v), Value::F64(x)) => v.push(x),
            (Chunk::Bool(v), Value::Bool(x)) => v.push(x),
            (Chunk::Tag32(v), Value::Tag32(x)) => v.push(x),
            (chunk, value) => {
                return Err(StoreError::TypeMismatch {
                    col: usize::MAX,
                    expected: chunk.ty(),
                    got: value.ty(),
                })
            }
        }
        Ok(())
    }

    fn set(&mut self, offset: usize, value: Value) -> Result<(), StoreError> {
        let ty = self.ty();
        if offset >= self.len() {
            return Err(StoreError::RowOutOfRange(offset as u32));
        }
        if value.ty() != ty {
            return Err(StoreError::TypeMismatch {
                col: usize::MAX,
                expected: ty,
                got: value.ty(),
            });
        }
        match (self, value) {
            (Chunk::U32(v), Value::U32(x)) => v[offset] = x,
            (Chunk::U64(v), Value::U64(x)) => v[offset] = x,
            (Chunk::I64(v), Value::I64(x)) => v[offset] = x,
            (Chunk::F64(v), Value::F64(x)) => v[offset] = x,
            (Chunk::Bool(v), Value::Bool(x)) => v[offset] = x,
            (Chunk::Tag32(v), Value::Tag32(x)) => v[offset] = x,
            _ => unreachable!("type checked above"),
        }
        Ok(())
    }

    fn get(&self, offset: usize) -> Option<Value> {
        match self {
            Chunk::U32(v) => v.get(offset).map(|&x| Value::U32(x)),
            Chunk::U64(v) => v.get(offset).map(|&x| Value::U64(x)),
            Chunk::I64(v) => v.get(offset).map(|&x| Value::I64(x)),
            Chunk::F64(v) => v.get(offset).map(|&x| Value::F64(x)),
            Chunk::Bool(v) => v.get(offset).map(|&x| Value::Bool(x)),
            Chunk::Tag32(v) => v.get(offset).map(|&x| Value::Tag32(x)),
        }
    }

    fn get_ref(&self, offset: usize) -> ValueRef<'_> {
        match self {
            Chunk::U32(v) => v.get(offset).map_or(ValueRef::Null, |&x| ValueRef::U32(x)),
            Chunk::U64(v) => v.get(offset).map_or(ValueRef::Null, |&x| ValueRef::U64(x)),
            Chunk::I64(v) => v.get(offset).map_or(ValueRef::Null, |&x| ValueRef::I64(x)),
            Chunk::F64(v) => v.get(offset).map_or(ValueRef::Null, |&x| ValueRef::F64(x)),
            Chunk::Bool(v) => v.get(offset).map_or(ValueRef::Null, |&x| ValueRef::Bool(x)),
            Chunk::Tag32(v) => v
                .get(offset)
                .map_or(ValueRef::Null, |&x| ValueRef::Tag32(x)),
        }
    }

    fn reserve(&mut self, additional: usize) {
        match self {
            Chunk::U32(v) | Chunk::Tag32(v) => v.reserve(additional),
            Chunk::U64(v) => v.reserve(additional),
            Chunk::I64(v) => v.reserve(additional),
            Chunk::F64(v) => v.reserve(additional),
            Chunk::Bool(v) => v.reserve(additional),
        }
    }

    fn append_le(&self, out: &mut Vec<u8>) {
        match self {
            Chunk::U32(v) | Chunk::Tag32(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
            Chunk::U64(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
            Chunk::I64(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_le_bytes());
                }
            }
            Chunk::F64(v) => {
                for &x in v {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
            Chunk::Bool(v) => {
                for &x in v {
                    out.push(u8::from(x));
                }
            }
        }
    }

    fn from_le(ty: ColumnType, raw: &[u8], len: usize, ctx: &str) -> Result<Self, SnapshotError> {
        let mut out = Chunk::with_capacity(ty, LEAF_CHUNK_SIZE);
        debug_assert_eq!(raw.len(), len * ty.encoded_width());
        match &mut out {
            Chunk::U32(v) | Chunk::Tag32(v) => {
                for i in 0..len {
                    let off = i * 4;
                    v.push(u32::from_le_bytes([
                        raw[off],
                        raw[off + 1],
                        raw[off + 2],
                        raw[off + 3],
                    ]));
                }
            }
            Chunk::U64(v) => {
                for i in 0..len {
                    let off = i * 8;
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&raw[off..off + 8]);
                    v.push(u64::from_le_bytes(b));
                }
            }
            Chunk::I64(v) => {
                for i in 0..len {
                    let off = i * 8;
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&raw[off..off + 8]);
                    v.push(i64::from_le_bytes(b));
                }
            }
            Chunk::F64(v) => {
                for i in 0..len {
                    let off = i * 8;
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&raw[off..off + 8]);
                    v.push(f64::from_bits(u64::from_le_bytes(b)));
                }
            }
            Chunk::Bool(v) => {
                for (i, &b) in raw.iter().enumerate().take(len) {
                    match b {
                        0 => v.push(false),
                        1 => v.push(true),
                        other => {
                            return Err(SnapshotError::Corrupt(format!(
                                "{ctx}: invalid bool byte {other} at row {i}"
                            )))
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Chunked copy-on-write storage for one column.
///
/// Leaf chunks hold up to [`LEAF_CHUNK_SIZE`] values; every non-last chunk is
/// full. Cloning shares all chunks; `set`/`push` copy only the touched chunk
/// via `Arc::make_mut`.
#[derive(Debug, PartialEq)]
pub struct ColumnData {
    ty: ColumnType,
    chunks: Vec<Arc<Chunk>>,
    len: usize,
    /// Cached logical heap bytes of chunks plus the chunk-pointer vector.
    memory_bytes: usize,
}

impl Clone for ColumnData {
    fn clone(&self) -> Self {
        let mut chunks = Vec::with_capacity(self.chunks.capacity());
        chunks.extend(self.chunks.iter().cloned());
        Self {
            ty: self.ty,
            chunks,
            len: self.len,
            memory_bytes: self.memory_bytes,
        }
    }
}

impl ColumnData {
    /// Creates an empty column of the given type.
    pub fn new(ty: ColumnType) -> Self {
        Self {
            ty,
            chunks: Vec::new(),
            len: 0,
            memory_bytes: 0,
        }
    }

    /// Column type.
    pub fn ty(&self) -> ColumnType {
        self.ty
    }

    /// Size in bytes of one stored element.
    pub fn element_size(&self) -> usize {
        match self.ty {
            ColumnType::U32 | ColumnType::Tag32 => 4,
            ColumnType::U64 | ColumnType::I64 | ColumnType::F64 => 8,
            ColumnType::Bool => 1,
        }
    }

    /// Number of rows (including dead slots) stored.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True when the column has no rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of leaf chunks currently held.
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Number of leaf chunks shared with another snapshot (`Arc` strong count
    /// greater than one).
    pub fn shared_chunk_count(&self) -> usize {
        self.chunks
            .iter()
            .filter(|c| Arc::strong_count(c) > 1)
            .count()
    }

    /// Reserves capacity for at least `additional` more rows.
    pub fn reserve(&mut self, additional: usize) {
        if additional == 0 {
            return;
        }
        if self.chunks.is_empty() {
            let cap = additional.max(LEAF_CHUNK_SIZE);
            self.chunks
                .push(Arc::new(Chunk::with_capacity(self.ty, cap)));
            self.memory_bytes = self.chunks[0].memory_usage()
                + self.chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
            return;
        }
        let last = self.chunks.len() - 1;
        let before = self.chunks[last].memory_usage();
        Arc::make_mut(&mut self.chunks[last]).reserve(additional);
        let after = self.chunks[last].memory_usage();
        self.memory_bytes = self.memory_bytes - before + after;
    }

    /// Removes all rows, keeping type.
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.len = 0;
        self.memory_bytes = self.chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
    }

    /// Appends one value, checking its type.
    pub fn push(&mut self, value: Value) -> Result<(), StoreError> {
        if value.ty() != self.ty {
            return Err(StoreError::TypeMismatch {
                col: usize::MAX,
                expected: self.ty,
                got: value.ty(),
            });
        }
        let need_new_chunk = self
            .chunks
            .last()
            .is_none_or(|c| c.len() >= LEAF_CHUNK_SIZE);
        if need_new_chunk {
            let mut chunk = Chunk::new(self.ty);
            chunk.push(value)?;
            let chunk_mem = chunk.memory_usage();
            let before_vec_cap = self.chunks.capacity();
            self.chunks.push(Arc::new(chunk));
            let after_vec_cap = self.chunks.capacity();
            self.memory_bytes +=
                chunk_mem + (after_vec_cap - before_vec_cap) * std::mem::size_of::<Arc<Chunk>>();
        } else {
            let last = self.chunks.len() - 1;
            let before = self.chunks[last].memory_usage();
            Arc::make_mut(&mut self.chunks[last]).push(value)?;
            let after = self.chunks[last].memory_usage();
            self.memory_bytes = self.memory_bytes - before + after;
        }
        self.len += 1;
        Ok(())
    }

    /// Overwrites the value at `row`, checking its type and bounds.
    pub fn set(&mut self, row: usize, value: Value) -> Result<(), StoreError> {
        if row >= self.len {
            return Err(StoreError::RowOutOfRange(row as u32));
        }
        if value.ty() != self.ty {
            return Err(StoreError::TypeMismatch {
                col: usize::MAX,
                expected: self.ty,
                got: value.ty(),
            });
        }
        let ci = row / LEAF_CHUNK_SIZE;
        let offset = row % LEAF_CHUNK_SIZE;
        let chunk = self
            .chunks
            .get_mut(ci)
            .ok_or(StoreError::RowOutOfRange(row as u32))?;
        let before = chunk.memory_usage();
        Arc::make_mut(chunk).set(offset, value)?;
        let after = chunk.memory_usage();
        self.memory_bytes = self.memory_bytes - before + after;
        Ok(())
    }

    /// Returns the value at `row`, if in range.
    pub fn get(&self, row: usize) -> Option<Value> {
        let ci = row / LEAF_CHUNK_SIZE;
        let offset = row % LEAF_CHUNK_SIZE;
        self.chunks.get(ci).and_then(|c| c.get(offset))
    }

    /// Returns a non-allocating view of the value at `row`.
    pub fn get_ref(&self, row: usize) -> ValueRef<'_> {
        let ci = row / LEAF_CHUNK_SIZE;
        let offset = row % LEAF_CHUNK_SIZE;
        self.chunks
            .get(ci)
            .map_or(ValueRef::Null, |c| c.get_ref(offset))
    }

    /// Logical and unique heap memory attributed to this column, sharing one
    /// pass over the leaf chunks.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let unique_chunks: usize = self
            .chunks
            .iter()
            .filter(|c| Arc::strong_count(c) == 1)
            .map(|c| c.memory_usage())
            .sum();
        let vec_bytes = self.chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
        (self.memory_bytes, unique_chunks + vec_bytes)
    }

    /// Logical heap memory attributed to this column (all chunks plus the
    /// chunk-pointer vector), counting shared chunks in full.
    pub fn memory_usage(&self) -> usize {
        self.memory_bytes
    }

    /// Heap bytes exclusively owned by this column instance: unshared chunks
    /// plus its private chunk-pointer vector.
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Forces every leaf chunk to be uniquely owned (copy-on-write barrier).
    pub fn deep_clone(&self) -> Self {
        let chunks: Vec<Arc<Chunk>> = self
            .chunks
            .iter()
            .map(|c| Arc::new((**c).clone()))
            .collect();
        let memory_bytes = chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
            + chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
        Self {
            ty: self.ty,
            chunks,
            len: self.len,
            memory_bytes,
        }
    }

    /// Assembles a column from already-decoded leaf chunks and recomputes the
    /// cached memory accounting from the actual buffer capacities.
    fn from_chunks(ty: ColumnType, chunks: Vec<Arc<Chunk>>, len: usize) -> Self {
        let memory_bytes = chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
            + chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
        Self {
            ty,
            chunks,
            len,
            memory_bytes,
        }
    }

    /// Writes the column block: type tag, length, chunk count and raw
    /// little-endian typed values for each leaf chunk.
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        w.u8(codec::type_tag(self.ty))?;
        w.u64(self.len as u64)?;
        w.u32(self.chunks.len() as u32)?;
        let mut buf = Vec::with_capacity(LEAF_CHUNK_SIZE * self.element_size());
        for chunk in &self.chunks {
            w.u32(chunk.len() as u32)?;
            buf.clear();
            chunk.append_le(&mut buf);
            w.bytes(&buf)?;
        }
        Ok(())
    }

    /// Reads a column block written by [`write_snapshot`](Self::write_snapshot),
    /// validating the stored type and chunk layout against the schema.
    pub(crate) fn read_snapshot<R: Read>(
        r: &mut BinReader<R>,
        expected_ty: ColumnType,
        expected_len: usize,
        ctx: &str,
    ) -> Result<Self, SnapshotError> {
        let tag = r.u8(ctx)?;
        let ty = codec::type_from_tag(tag).ok_or_else(|| {
            SnapshotError::Corrupt(format!("{ctx}: unknown column type tag {tag}"))
        })?;
        if ty != expected_ty {
            return Err(SnapshotError::Schema(format!(
                "{ctx}: stored column type {ty} does not match schema type {expected_ty}"
            )));
        }
        let len_u64 = r.u64(ctx)?;
        if len_u64 != expected_len as u64 {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: column length {len_u64} does not match table row count {expected_len}"
            )));
        }
        let chunk_count = r.u32(ctx)? as usize;
        let expected_chunks = expected_len.div_ceil(LEAF_CHUNK_SIZE);
        if chunk_count != expected_chunks {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: has {chunk_count} leaf chunks, expected {expected_chunks}"
            )));
        }
        let width = ty.encoded_width();
        let mut chunks = Vec::with_capacity(chunk_count);
        let mut remaining = expected_len;
        for ci in 0..chunk_count {
            let clen = r.u32(ctx)? as usize;
            let want = remaining.min(LEAF_CHUNK_SIZE);
            if clen != want {
                return Err(SnapshotError::Corrupt(format!(
                    "{ctx}: leaf chunk {ci} has {clen} values, expected {want}"
                )));
            }
            let need = clen
                .checked_mul(width)
                .ok_or_else(|| SnapshotError::Corrupt(format!("{ctx}: chunk size overflow")))?;
            let raw = r.bytes(need, ctx)?;
            let chunk = Chunk::from_le(ty, &raw, clen, ctx)?;
            chunks.push(Arc::new(chunk));
            remaining -= clen;
        }
        Ok(Self::from_chunks(ty, chunks, expected_len))
    }
}

// Keep the coarse chunk size referenced from this module's docs/tests.
const _: () = assert!(CHUNK_SIZE > LEAF_CHUNK_SIZE);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ColumnType;
    use crate::store::StoreError;
    use crate::value::{Value, ValueRef};

    #[test]
    fn push_get_set_all_types() {
        let mut c = ColumnData::new(ColumnType::U32);
        assert_eq!(c.ty(), ColumnType::U32);
        c.push(Value::U32(7)).unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(c.get(0), Some(Value::U32(7)));
        assert_eq!(c.get(1), None);
        c.set(0, Value::U32(9)).unwrap();
        assert_eq!(c.get(0), Some(Value::U32(9)));
        assert!(matches!(
            c.set(0, Value::U64(1)),
            Err(StoreError::TypeMismatch { .. })
        ));
        assert!(matches!(
            c.set(5, Value::U32(1)),
            Err(StoreError::RowOutOfRange(_))
        ));
    }

    #[test]
    fn push_type_mismatch() {
        let mut c = ColumnData::new(ColumnType::Bool);
        let err = c.push(Value::U32(1)).unwrap_err();
        assert!(matches!(
            err,
            StoreError::TypeMismatch {
                expected: ColumnType::Bool,
                got: ColumnType::U32,
                ..
            }
        ));
        assert_eq!(c.len(), 0);
    }

    #[test]
    fn column_types_and_widths() {
        for ty in [
            ColumnType::U32,
            ColumnType::U64,
            ColumnType::I64,
            ColumnType::F64,
            ColumnType::Bool,
            ColumnType::Tag32,
        ] {
            let c = ColumnData::new(ty);
            assert_eq!(c.ty(), ty);
            assert!(c.is_empty());
        }
        assert_eq!(ColumnData::new(ColumnType::Bool).element_size(), 1);
        assert_eq!(ColumnData::new(ColumnType::U32).element_size(), 4);
        assert_eq!(ColumnData::new(ColumnType::F64).element_size(), 8);
    }

    #[test]
    fn memory_usage_grows_with_capacity() {
        let mut c = ColumnData::new(ColumnType::U64);
        let before = c.memory_usage();
        c.reserve(100);
        let after = c.memory_usage();
        assert!(after >= before + 100 * 8);
    }

    #[test]
    fn get_ref_and_values() {
        let mut c = ColumnData::new(ColumnType::I64);
        c.push(Value::I64(-3)).unwrap();
        assert_eq!(c.get_ref(0), ValueRef::I64(-3));
        assert_eq!(c.get_ref(1), ValueRef::Null);
        assert_eq!(c.get_ref(0), Value::I64(-3));
    }

    #[test]
    fn clear_resets_len_but_keeps_type() {
        let mut c = ColumnData::new(ColumnType::Tag32);
        c.push(Value::Tag32(1)).unwrap();
        c.clear();
        assert_eq!(c.len(), 0);
        assert_eq!(c.ty(), ColumnType::Tag32);
    }

    #[test]
    fn chunked_storage_spans_leaf_boundaries() {
        let mut c = ColumnData::new(ColumnType::U64);
        for i in 0..(LEAF_CHUNK_SIZE as u64 * 3 + 5) {
            c.push(Value::U64(i)).unwrap();
        }
        let n = LEAF_CHUNK_SIZE * 3 + 5;
        assert_eq!(c.len(), n);
        assert_eq!(c.chunk_count(), 4);
        for i in 0..n {
            assert_eq!(c.get(i), Some(Value::U64(i as u64)));
        }
        c.set(LEAF_CHUNK_SIZE * 2 - 1, Value::U64(42)).unwrap();
        assert_eq!(
            c.get(LEAF_CHUNK_SIZE * 2 - 2),
            Some(Value::U64((LEAF_CHUNK_SIZE * 2 - 2) as u64))
        );
        assert_eq!(c.get(LEAF_CHUNK_SIZE * 2 - 1), Some(Value::U64(42)));
        assert_eq!(
            c.get(LEAF_CHUNK_SIZE * 2),
            Some(Value::U64((LEAF_CHUNK_SIZE * 2) as u64))
        );
    }

    #[test]
    fn cached_memory_usage_matches_chunk_recompute() {
        fn recompute(c: &ColumnData) -> usize {
            c.chunks.iter().map(|ch| ch.memory_usage()).sum::<usize>()
                + c.chunks.capacity() * std::mem::size_of::<Arc<Chunk>>()
        }
        let mut c = ColumnData::new(ColumnType::U64);
        assert_eq!(c.memory_usage(), recompute(&c));
        c.reserve(100);
        assert_eq!(c.memory_usage(), recompute(&c));
        for i in 0..(LEAF_CHUNK_SIZE as u64 * 4 + 7) {
            c.push(Value::U64(i)).unwrap();
            assert_eq!(c.memory_usage(), recompute(&c));
        }
        let mut d = c.clone();
        assert_eq!(d.memory_usage(), recompute(&d));
        d.set(LEAF_CHUNK_SIZE + 3, Value::U64(99)).unwrap();
        assert_eq!(d.memory_usage(), recompute(&d));
        assert_eq!(c.memory_usage(), recompute(&c));
        d.reserve(50);
        assert_eq!(d.memory_usage(), recompute(&d));
        let deep = d.deep_clone();
        assert_eq!(deep.memory_usage(), recompute(&deep));
        d.clear();
        assert_eq!(d.memory_usage(), recompute(&d));
    }

    #[test]
    fn from_chunks_recomputes_cached_memory() {
        let mut c = ColumnData::new(ColumnType::F64);
        for i in 0..130u64 {
            c.push(Value::F64(i as f64)).unwrap();
        }
        let chunks: Vec<Arc<Chunk>> = c.chunks.to_vec();
        let rebuilt = ColumnData::from_chunks(ColumnType::F64, chunks, c.len());
        let recomputed = rebuilt
            .chunks
            .iter()
            .map(|ch| ch.memory_usage())
            .sum::<usize>()
            + rebuilt.chunks.capacity() * std::mem::size_of::<Arc<Chunk>>();
        assert_eq!(rebuilt.memory_usage(), recomputed);
        assert_eq!(rebuilt.get(129), Some(Value::F64(129.0)));
    }

    #[test]
    fn clone_shares_chunks_until_mutated() {
        let mut c = ColumnData::new(ColumnType::U64);
        for i in 0..(LEAF_CHUNK_SIZE as u64 * 4) {
            c.push(Value::U64(i)).unwrap();
        }
        let mut d = c.clone();
        assert_eq!(c.shared_chunk_count(), 4);
        assert!(d.unique_memory_usage() < d.memory_usage());
        d.set(LEAF_CHUNK_SIZE + 3, Value::U64(12345)).unwrap();
        assert_eq!(d.shared_chunk_count(), 3);
        assert_eq!(
            c.get(LEAF_CHUNK_SIZE + 3),
            Some(Value::U64((LEAF_CHUNK_SIZE + 3) as u64))
        );
        assert_eq!(d.get(LEAF_CHUNK_SIZE + 3), Some(Value::U64(12345)));
    }
}
