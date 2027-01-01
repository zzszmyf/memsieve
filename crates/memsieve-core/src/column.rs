//! Typed column storage (`SoA`).

use crate::schema::ColumnType;
use crate::store::StoreError;
use crate::value::{Value, ValueRef};

/// Contiguous typed storage for one column.
///
/// Columns are stored flat in v1; [`crate::store::CHUNK_SIZE`] documents the
/// row-chunk boundary that structural sharing (issue #15) will use without
/// changing this public API.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    /// 32-bit unsigned integers.
    U32(Vec<u32>),
    /// 64-bit unsigned integers.
    U64(Vec<u64>),
    /// 64-bit signed integers.
    I64(Vec<i64>),
    /// 64-bit floats.
    F64(Vec<f64>),
    /// Booleans.
    Bool(Vec<bool>),
    /// Interned string ids.
    Tag32(Vec<u32>),
}

impl ColumnData {
    /// Creates an empty column of the given type.
    pub fn new(ty: ColumnType) -> Self {
        match ty {
            ColumnType::U32 => ColumnData::U32(Vec::new()),
            ColumnType::U64 => ColumnData::U64(Vec::new()),
            ColumnType::I64 => ColumnData::I64(Vec::new()),
            ColumnType::F64 => ColumnData::F64(Vec::new()),
            ColumnType::Bool => ColumnData::Bool(Vec::new()),
            ColumnType::Tag32 => ColumnData::Tag32(Vec::new()),
        }
    }

    /// Column type.
    pub fn ty(&self) -> ColumnType {
        match self {
            ColumnData::U32(_) => ColumnType::U32,
            ColumnData::U64(_) => ColumnType::U64,
            ColumnData::I64(_) => ColumnType::I64,
            ColumnData::F64(_) => ColumnType::F64,
            ColumnData::Bool(_) => ColumnType::Bool,
            ColumnData::Tag32(_) => ColumnType::Tag32,
        }
    }

    /// Size in bytes of one stored element.
    pub fn element_size(&self) -> usize {
        match self {
            ColumnData::U32(_) | ColumnData::Tag32(_) => 4,
            ColumnData::U64(_) | ColumnData::I64(_) | ColumnData::F64(_) => 8,
            ColumnData::Bool(_) => 1,
        }
    }

    /// Number of rows (including dead slots) stored.
    pub fn len(&self) -> usize {
        match self {
            ColumnData::U32(v) | ColumnData::Tag32(v) => v.len(),
            ColumnData::U64(v) => v.len(),
            ColumnData::I64(v) => v.len(),
            ColumnData::F64(v) => v.len(),
            ColumnData::Bool(v) => v.len(),
        }
    }

    /// True when the column has no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Reserves capacity for at least `additional` more rows.
    pub fn reserve(&mut self, additional: usize) {
        match self {
            ColumnData::U32(v) | ColumnData::Tag32(v) => v.reserve(additional),
            ColumnData::U64(v) => v.reserve(additional),
            ColumnData::I64(v) => v.reserve(additional),
            ColumnData::F64(v) => v.reserve(additional),
            ColumnData::Bool(v) => v.reserve(additional),
        }
    }

    /// Removes all rows, keeping capacity and type.
    pub fn clear(&mut self) {
        match self {
            ColumnData::U32(v) | ColumnData::Tag32(v) => v.clear(),
            ColumnData::U64(v) => v.clear(),
            ColumnData::I64(v) => v.clear(),
            ColumnData::F64(v) => v.clear(),
            ColumnData::Bool(v) => v.clear(),
        }
    }

    /// Appends one value, checking its type.
    pub fn push(&mut self, value: Value) -> Result<(), StoreError> {
        match (self, value) {
            (ColumnData::U32(v), Value::U32(x)) => v.push(x),
            (ColumnData::U64(v), Value::U64(x)) => v.push(x),
            (ColumnData::I64(v), Value::I64(x)) => v.push(x),
            (ColumnData::F64(v), Value::F64(x)) => v.push(x),
            (ColumnData::Bool(v), Value::Bool(x)) => v.push(x),
            (ColumnData::Tag32(v), Value::Tag32(x)) => v.push(x),
            (col, value) => {
                return Err(StoreError::TypeMismatch {
                    col: usize::MAX,
                    expected: col.ty(),
                    got: value.ty(),
                })
            }
        }
        Ok(())
    }

    /// Overwrites the value at `row`, checking its type and bounds.
    pub fn set(&mut self, row: usize, value: Value) -> Result<(), StoreError> {
        let ty = self.ty();
        if row >= self.len() {
            return Err(StoreError::RowOutOfRange(row as u32));
        }
        if value.ty() != ty {
            return Err(StoreError::TypeMismatch {
                col: usize::MAX,
                expected: ty,
                got: value.ty(),
            });
        }
        match (self, value) {
            (ColumnData::U32(v), Value::U32(x)) => v[row] = x,
            (ColumnData::U64(v), Value::U64(x)) => v[row] = x,
            (ColumnData::I64(v), Value::I64(x)) => v[row] = x,
            (ColumnData::F64(v), Value::F64(x)) => v[row] = x,
            (ColumnData::Bool(v), Value::Bool(x)) => v[row] = x,
            (ColumnData::Tag32(v), Value::Tag32(x)) => v[row] = x,
            _ => unreachable!("type checked above"),
        }
        Ok(())
    }

    /// Returns the value at `row`, if in range.
    pub fn get(&self, row: usize) -> Option<Value> {
        match self {
            ColumnData::U32(v) => v.get(row).map(|&x| Value::U32(x)),
            ColumnData::U64(v) => v.get(row).map(|&x| Value::U64(x)),
            ColumnData::I64(v) => v.get(row).map(|&x| Value::I64(x)),
            ColumnData::F64(v) => v.get(row).map(|&x| Value::F64(x)),
            ColumnData::Bool(v) => v.get(row).map(|&x| Value::Bool(x)),
            ColumnData::Tag32(v) => v.get(row).map(|&x| Value::Tag32(x)),
        }
    }

    /// Returns a non-allocating view of the value at `row`.
    pub fn get_ref(&self, row: usize) -> ValueRef<'_> {
        match self {
            ColumnData::U32(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::U32(x)),
            ColumnData::U64(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::U64(x)),
            ColumnData::I64(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::I64(x)),
            ColumnData::F64(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::F64(x)),
            ColumnData::Bool(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::Bool(x)),
            ColumnData::Tag32(v) => v.get(row).map_or(ValueRef::Null, |&x| ValueRef::Tag32(x)),
        }
    }

    /// Heap memory attributed to this column.
    pub fn memory_usage(&self) -> usize {
        let cap = match self {
            ColumnData::U32(v) | ColumnData::Tag32(v) => v.capacity(),
            ColumnData::U64(v) => v.capacity(),
            ColumnData::I64(v) => v.capacity(),
            ColumnData::F64(v) => v.capacity(),
            ColumnData::Bool(v) => v.capacity(),
        };
        cap * self.element_size()
    }
}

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
}
