//! Binary columnar snapshot format (`MSNP`, issue #28).
//!
//! The snapshot is a single little-endian, versioned, self-describing file
//! that can be restored without parsing NDJSON or rebuilding indexes:
//!
//! ```text
//! offset  size  field
//! 0       4     magic "MSNP"
//! 4       4     format version (u32, currently 1)
//! 8       4     flags (u32, must be 0)
//! 12      4     endianness marker 0x01020304 (u32, written LE)
//! 16      8     catalog generation (u64)
//! 24      8     schema fingerprint (u64, FNV-1a over table schemas)
//! 32      ...   dictionary: u32 count, then [u32 len + UTF-8 bytes]
//! ...     ...   tables: u32 count, then table blocks (schema JSON, row
//!               store columns + liveness + free list, primary index shards,
//!               cluster index chunks, bitmap postings)
//! EOF-4   4     CRC32 (IEEE, crc32fast) of every preceding byte
//! ```
//!
//! All multi-byte integers and raw column values are little-endian. `f64`
//! column values are stored as their IEEE-754 bit pattern (`to_bits`) so NaN
//! payloads and `-0.0` round-trip exactly.
//!
//! Loading builds a fresh [`Catalog`] and publishes it only after the footer
//! checksum and all structural checks pass, so a corrupt or truncated file
//! never leaves a partially restored engine behind. Posting lists are
//! materialized on save (delta postings are flattened into base roaring
//! bitmaps) and restored as base postings. The CRC32 detects accidental
//! corruption; it is not a cryptographic authenticity check.

use crate::engine::{Catalog, Engine, TableSnapshot};
use crate::table::Table;
use crate::value::Dictionary;
use crc32fast::Hasher;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;

/// Magic bytes at the start of every snapshot file.
pub const SNAPSHOT_MAGIC: [u8; 4] = *b"MSNP";
/// Supported snapshot format version.
pub const SNAPSHOT_VERSION: u32 = 1;
/// Endianness marker written little-endian at offset 12.
pub const SNAPSHOT_ENDIAN_MARKER: u32 = 0x0102_0304;
/// Buffered I/O chunk size used for save and load.
const IO_BUFFER_BYTES: usize = 1 << 20;

/// Errors produced while saving or loading a binary snapshot.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// Underlying file system / stream I/O failure.
    #[error("snapshot I/O error: {0}")]
    Io(#[from] io::Error),
    /// File does not start with the `MSNP` magic.
    #[error("invalid snapshot: bad magic (expected MSNP)")]
    BadMagic,
    /// Version field is newer (or older) than this build supports.
    #[error("unsupported snapshot format version {0} (supported: {SNAPSHOT_VERSION})")]
    UnsupportedVersion(u32),
    /// Endianness marker does not match a little-endian snapshot.
    #[error("unsupported snapshot endianness marker 0x{0:08x}")]
    BadEndianness(u32),
    /// Embedded schema JSON or index metadata disagrees with the schema.
    #[error("snapshot schema error: {0}")]
    Schema(String),
    /// Structurally invalid, truncated or trailing data.
    #[error("corrupt snapshot: {0}")]
    Corrupt(String),
    /// Footer CRC32 disagrees with the file contents.
    #[error("snapshot checksum mismatch: expected 0x{expected:08x}, got 0x{actual:08x}")]
    ChecksumMismatch {
        /// CRC32 computed over the file body.
        expected: u32,
        /// CRC32 stored in the footer.
        actual: u32,
    },
}

/// Summary returned by [`Engine::save_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotInfo {
    /// Catalog generation stored in the snapshot.
    pub generation: u64,
    /// Number of tables written.
    pub tables: usize,
    /// Total live rows across all tables.
    pub live_rows: u64,
    /// Size of the final snapshot file in bytes.
    pub bytes: u64,
}

/// Low-level little-endian reader/writer helpers shared by the per-structure
/// snapshot codecs.
pub(crate) mod codec {
    use super::{SnapshotError, SNAPSHOT_ENDIAN_MARKER};
    use crate::schema::ColumnType;
    use crate::value::Value;
    use std::io::{self, Read, Write};

    /// Column type tag byte used in snapshot blocks.
    pub(crate) fn type_tag(ty: ColumnType) -> u8 {
        match ty {
            ColumnType::U32 => 1,
            ColumnType::U64 => 2,
            ColumnType::I64 => 3,
            ColumnType::F64 => 4,
            ColumnType::Bool => 5,
            ColumnType::Tag32 => 6,
        }
    }

    /// Parses a column type tag byte.
    pub(crate) fn type_from_tag(tag: u8) -> Option<ColumnType> {
        match tag {
            1 => Some(ColumnType::U32),
            2 => Some(ColumnType::U64),
            3 => Some(ColumnType::I64),
            4 => Some(ColumnType::F64),
            5 => Some(ColumnType::Bool),
            6 => Some(ColumnType::Tag32),
            _ => None,
        }
    }

    /// Little-endian writer with typed helpers.
    pub(crate) struct BinWriter<W: Write> {
        inner: W,
    }

    impl<W: Write> BinWriter<W> {
        pub(crate) fn new(inner: W) -> Self {
            Self { inner }
        }

        pub(crate) fn u8(&mut self, v: u8) -> Result<(), SnapshotError> {
            self.write_all(&[v])?;
            Ok(())
        }

        pub(crate) fn u32(&mut self, v: u32) -> Result<(), SnapshotError> {
            self.write_all(&v.to_le_bytes())?;
            Ok(())
        }

        pub(crate) fn u64(&mut self, v: u64) -> Result<(), SnapshotError> {
            self.write_all(&v.to_le_bytes())?;
            Ok(())
        }

        pub(crate) fn bytes(&mut self, bytes: &[u8]) -> Result<(), SnapshotError> {
            self.write_all(bytes)?;
            Ok(())
        }

        /// Writes a length-prefixed (u32) string.
        pub(crate) fn str(&mut self, s: &str) -> Result<(), SnapshotError> {
            let len = u32::try_from(s.len()).map_err(|_| {
                SnapshotError::Schema(format!("string of {} bytes is too long", s.len()))
            })?;
            self.u32(len)?;
            self.bytes(s.as_bytes())
        }
    }

    impl<W: Write> Write for BinWriter<W> {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }

    /// Little-endian reader with bounds checks against the known file length.
    pub(crate) struct BinReader<R: Read> {
        inner: R,
        pos: u64,
        total: u64,
    }

    impl<R: Read> BinReader<R> {
        pub(crate) fn new(inner: R, total: u64) -> Self {
            Self {
                inner,
                pos: 0,
                total,
            }
        }

        /// Bytes not yet consumed (saturating).
        pub(crate) fn remaining(&self) -> u64 {
            self.total.saturating_sub(self.pos)
        }

        fn ensure_remaining(&self, need: u64, ctx: &str) -> Result<(), SnapshotError> {
            if need > self.remaining() {
                return Err(SnapshotError::Corrupt(format!(
                    "{ctx} needs {need} bytes but only {} remain (truncated or corrupt snapshot)",
                    self.remaining()
                )));
            }
            Ok(())
        }

        /// Fills `buf`, mapping short reads to a clear truncation error.
        pub(crate) fn read_exact_ctx(
            &mut self,
            buf: &mut [u8],
            ctx: &str,
        ) -> Result<(), SnapshotError> {
            let mut offset = 0usize;
            while offset < buf.len() {
                match self.read(&mut buf[offset..]) {
                    Ok(0) => {
                        return Err(SnapshotError::Corrupt(format!(
                            "truncated snapshot: unexpected end of file while reading {ctx}"
                        )))
                    }
                    Ok(n) => offset += n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(SnapshotError::Io(e)),
                }
            }
            Ok(())
        }

        pub(crate) fn u8(&mut self, ctx: &str) -> Result<u8, SnapshotError> {
            let mut b = [0u8; 1];
            self.read_exact_ctx(&mut b, ctx)?;
            Ok(b[0])
        }

        pub(crate) fn u32(&mut self, ctx: &str) -> Result<u32, SnapshotError> {
            let mut b = [0u8; 4];
            self.read_exact_ctx(&mut b, ctx)?;
            Ok(u32::from_le_bytes(b))
        }

        pub(crate) fn u64(&mut self, ctx: &str) -> Result<u64, SnapshotError> {
            let mut b = [0u8; 8];
            self.read_exact_ctx(&mut b, ctx)?;
            Ok(u64::from_le_bytes(b))
        }

        /// Reads a length-prefixed (u32) byte blob after checking it fits in
        /// the remaining file bytes (bounds allocation for corrupt inputs).
        pub(crate) fn bytes(&mut self, len: usize, ctx: &str) -> Result<Vec<u8>, SnapshotError> {
            self.ensure_remaining(len as u64, ctx)?;
            let mut out = vec![0u8; len];
            self.read_exact_ctx(&mut out, ctx)?;
            Ok(out)
        }

        /// Reads a length-prefixed (u32) UTF-8 string.
        pub(crate) fn string(&mut self, ctx: &str) -> Result<String, SnapshotError> {
            let len = self.u32(ctx)? as usize;
            let bytes = self.bytes(len, ctx)?;
            String::from_utf8(bytes)
                .map_err(|e| SnapshotError::Corrupt(format!("invalid UTF-8 in {ctx}: {e}")))
        }
    }

    impl<R: Read> Read for BinReader<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.pos = self.pos.saturating_add(n as u64);
            Ok(n)
        }
    }

    /// Encodes one bitmap-index value as a type tag plus fixed-width LE bytes.
    pub(crate) fn write_value<W: Write>(
        w: &mut BinWriter<W>,
        v: Value,
    ) -> Result<(), SnapshotError> {
        w.u8(type_tag(v.ty()))?;
        match v {
            Value::U32(x) => w.u32(x),
            Value::U64(x) => w.u64(x),
            Value::I64(x) => w.u64(x as u64),
            Value::F64(x) => w.u64(x.to_bits()),
            Value::Bool(x) => w.u8(u8::from(x)),
            Value::Tag32(x) => w.u32(x),
        }
    }

    /// Decodes one bitmap-index value, validating its type against `expected`.
    pub(crate) fn read_value<R: Read>(
        r: &mut BinReader<R>,
        expected: ColumnType,
    ) -> Result<Value, SnapshotError> {
        let tag = r.u8("bitmap value type tag")?;
        let ty = type_from_tag(tag)
            .ok_or_else(|| SnapshotError::Corrupt(format!("unknown value type tag {tag}")))?;
        if ty != expected {
            return Err(SnapshotError::Schema(format!(
                "bitmap value type {ty} does not match column type {expected}"
            )));
        }
        match expected {
            ColumnType::U32 => Ok(Value::U32(r.u32("bitmap value")?)),
            ColumnType::U64 => Ok(Value::U64(r.u64("bitmap value")?)),
            ColumnType::I64 => Ok(Value::I64(r.u64("bitmap value")? as i64)),
            ColumnType::F64 => Ok(Value::F64(f64::from_bits(r.u64("bitmap value")?))),
            ColumnType::Bool => match r.u8("bitmap value")? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(SnapshotError::Corrupt(format!(
                    "invalid boolean value byte {other} in bitmap posting"
                ))),
            },
            ColumnType::Tag32 => Ok(Value::Tag32(r.u32("bitmap value")?)),
        }
    }

    // Keep the marker constant visible from this module's helpers/tests.
    const _: () = assert!(SNAPSHOT_ENDIAN_MARKER == 0x0102_0304);
}

use codec::BinReader;
use codec::BinWriter;

/// Streams writes through `inner` while updating a CRC32 hasher.
struct HashingWriter<'a, W: Write> {
    inner: &'a mut W,
    hasher: &'a mut Hasher,
}

impl<W: Write> Write for HashingWriter<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// Streams reads from `inner` while updating a CRC32 hasher.
struct HashingReader<'a, R: Read> {
    inner: &'a mut R,
    hasher: &'a mut Hasher,
}

impl<R: Read> Read for HashingReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

fn fnv1a64(bytes: &[u8], mut hash: u64) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn schema_fingerprint(tables: &BTreeMap<String, Arc<TableSnapshot>>) -> Result<u64, SnapshotError> {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for (name, table) in tables {
        let schema_json = serde_json::to_string(table.schema())
            .map_err(|e| SnapshotError::Schema(format!("serialize schema: {e}")))?;
        hash = fnv1a64(&(name.len() as u32).to_le_bytes(), hash);
        hash = fnv1a64(name.as_bytes(), hash);
        hash = fnv1a64(&(schema_json.len() as u32).to_le_bytes(), hash);
        hash = fnv1a64(schema_json.as_bytes(), hash);
    }
    Ok(hash)
}

fn write_body<W: Write>(w: &mut BinWriter<W>, catalog: &Catalog) -> Result<u64, SnapshotError> {
    let fingerprint = schema_fingerprint(catalog.tables())?;
    w.bytes(&SNAPSHOT_MAGIC)?;
    w.u32(SNAPSHOT_VERSION)?;
    w.u32(0)?;
    w.u32(SNAPSHOT_ENDIAN_MARKER)?;
    w.u64(catalog.generation())?;
    w.u64(fingerprint)?;

    let dict = catalog.dictionary();
    let dict_len = u32::try_from(dict.len())
        .map_err(|_| SnapshotError::Schema("dictionary too large".into()))?;
    w.u32(dict_len)?;
    for s in dict.strings() {
        w.str(s)?;
    }

    let table_count = u32::try_from(catalog.tables().len())
        .map_err(|_| SnapshotError::Schema("too many tables".into()))?;
    w.u32(table_count)?;
    let mut live_rows = 0u64;
    for table in catalog.tables().values() {
        live_rows += table.live_count() as u64;
        table.table().write_snapshot(w)?;
    }
    Ok(live_rows)
}

fn temp_path(path: &Path) -> std::path::PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "snapshot".to_string());
    path.with_file_name(format!(".{name}.tmp-{}", std::process::id()))
}

fn read_file_snapshot(path: &Path) -> Result<(Engine, u64), SnapshotError> {
    let file = File::open(path)?;
    let total = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(IO_BUFFER_BYTES, file);
    let mut hasher = Hasher::new();
    let (catalog, live_rows) = {
        let mut hreader = HashingReader {
            inner: &mut reader,
            hasher: &mut hasher,
        };
        let mut r = BinReader::new(&mut hreader, total);
        let mut magic = [0u8; 4];
        r.read_exact_ctx(&mut magic, "magic")?;
        if magic != SNAPSHOT_MAGIC {
            return Err(SnapshotError::BadMagic);
        }
        let version = r.u32("format version")?;
        if version != SNAPSHOT_VERSION {
            return Err(SnapshotError::UnsupportedVersion(version));
        }
        let flags = r.u32("flags")?;
        if flags != 0 {
            return Err(SnapshotError::Corrupt(format!(
                "unsupported snapshot flags 0x{flags:08x}"
            )));
        }
        let endian = r.u32("endianness marker")?;
        if endian != SNAPSHOT_ENDIAN_MARKER {
            return Err(SnapshotError::BadEndianness(endian));
        }
        let generation = r.u64("generation")?;
        let stored_fingerprint = r.u64("schema fingerprint")?;

        let dict_len = r.u32("dictionary length")? as usize;
        if (dict_len as u64) * 4 > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "dictionary length {dict_len} exceeds remaining data"
            )));
        }
        let mut strings = Vec::with_capacity(dict_len);
        for i in 0..dict_len {
            strings.push(r.string(&format!("dictionary string {i}"))?);
        }
        let dictionary = Dictionary::from_raw_strings(strings)
            .map_err(|e| SnapshotError::Corrupt(format!("invalid dictionary: {e}")))?;

        let table_count = r.u32("table count")? as usize;
        if (table_count as u64) * 8 > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "table count {table_count} exceeds remaining data"
            )));
        }
        let mut tables: BTreeMap<String, Arc<TableSnapshot>> = BTreeMap::new();
        let mut live_rows = 0u64;
        for i in 0..table_count {
            let table = Table::read_snapshot(&mut r).map_err(|e| annotate_table_error(e, i))?;
            let name = table.schema().name().to_string();
            if tables.contains_key(&name) {
                return Err(SnapshotError::Corrupt(format!(
                    "duplicate table '{name}' in snapshot"
                )));
            }
            live_rows += table.live_count() as u64;
            tables.insert(name, Arc::new(TableSnapshot::new(table)));
        }

        let computed = schema_fingerprint(&tables)?;
        if computed != stored_fingerprint {
            return Err(SnapshotError::Schema(format!(
                "schema fingerprint mismatch: header has 0x{stored_fingerprint:016x}, file content has 0x{computed:016x}"
            )));
        }
        let catalog = Catalog::from_parts(generation, tables, Arc::new(dictionary));
        (catalog, live_rows)
    };
    // Footer CRC32 is not covered by the hash.
    let expected_crc = hasher.finalize();
    let mut crc_bytes = [0u8; 4];
    match reader.read_exact(&mut crc_bytes) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(SnapshotError::Corrupt(
                "truncated snapshot: missing checksum footer".into(),
            ))
        }
        Err(e) => return Err(SnapshotError::Io(e)),
    }
    let actual_crc = u32::from_le_bytes(crc_bytes);
    if actual_crc != expected_crc {
        return Err(SnapshotError::ChecksumMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    let mut trailing = [0u8; 1];
    match reader.read(&mut trailing) {
        Ok(0) => {}
        Ok(_) => {
            return Err(SnapshotError::Corrupt(
                "trailing bytes after snapshot checksum".into(),
            ))
        }
        Err(e) => return Err(SnapshotError::Io(e)),
    }
    let engine = Engine::from_catalog(Arc::new(catalog));
    Ok((engine, live_rows))
}

fn annotate_table_error(err: SnapshotError, index: usize) -> SnapshotError {
    match err {
        SnapshotError::Schema(msg) => SnapshotError::Schema(format!("table block {index}: {msg}")),
        SnapshotError::Corrupt(msg) => {
            SnapshotError::Corrupt(format!("table block {index}: {msg}"))
        }
        other => other,
    }
}

impl Engine {
    /// Saves the current catalog snapshot (generation, dictionary and all
    /// tables) to `path` in the binary `MSNP` format.
    ///
    /// The write is streamed through a 1 MiB buffer directly from an immutable
    /// snapshot, so peak memory stays bounded regardless of table size. The
    /// file is written to a sibling temporary file and renamed into place only
    /// on success.
    pub fn save_snapshot(&self, path: impl AsRef<Path>) -> Result<SnapshotInfo, SnapshotError> {
        let path = path.as_ref();
        let snapshot = self.snapshot();
        let tmp = temp_path(path);
        let result = (|| -> Result<SnapshotInfo, SnapshotError> {
            let file = File::create(&tmp)?;
            let mut buf = BufWriter::with_capacity(IO_BUFFER_BYTES, file);
            let mut hasher = Hasher::new();
            let live_rows = {
                let mut hw = HashingWriter {
                    inner: &mut buf,
                    hasher: &mut hasher,
                };
                let mut w = BinWriter::new(&mut hw);
                write_body(&mut w, &snapshot)?
            };
            let crc = hasher.finalize();
            buf.write_all(&crc.to_le_bytes())?;
            buf.flush()?;
            let file = buf
                .into_inner()
                .map_err(|e| SnapshotError::Io(e.into_error()))?;
            let bytes = file.metadata()?.len();
            drop(file);
            Ok(SnapshotInfo {
                generation: snapshot.generation(),
                tables: snapshot.tables().len(),
                live_rows,
                bytes,
            })
        })();
        match result {
            Ok(info) => {
                fs::rename(&tmp, path)?;
                Ok(info)
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                Err(e)
            }
        }
    }

    /// Loads a binary snapshot file into a brand-new [`Engine`].
    ///
    /// The catalog generation, dictionary and all tables are restored exactly
    /// as saved. Any error (I/O, bad magic, unsupported version, schema
    /// mismatch, truncation, corruption or checksum mismatch) is returned
    /// without producing a partial engine.
    pub fn load_snapshot(path: impl AsRef<Path>) -> Result<Engine, SnapshotError> {
        let (engine, _live_rows) = read_file_snapshot(path.as_ref())?;
        Ok(engine)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_tags_round_trip() {
        for ty in [
            crate::schema::ColumnType::U32,
            crate::schema::ColumnType::U64,
            crate::schema::ColumnType::I64,
            crate::schema::ColumnType::F64,
            crate::schema::ColumnType::Bool,
            crate::schema::ColumnType::Tag32,
        ] {
            assert_eq!(codec::type_from_tag(codec::type_tag(ty)), Some(ty));
        }
        assert_eq!(codec::type_from_tag(0), None);
        assert_eq!(codec::type_from_tag(255), None);
    }

    #[test]
    fn fingerprint_depends_on_table_schemas() {
        use crate::schema::{ColumnType, TableSchema};
        let schema = TableSchema::builder("t")
            .columns([("k", ColumnType::U32)])
            .primary_key(["k"])
            .build()
            .unwrap();
        let mut tables = BTreeMap::new();
        tables.insert(
            "t".to_string(),
            Arc::new(TableSnapshot::new(Table::new(schema.clone()))),
        );
        let a = schema_fingerprint(&tables).unwrap();
        let schema2 = TableSchema::builder("t")
            .columns([("k", ColumnType::U64)])
            .primary_key(["k"])
            .build()
            .unwrap();
        let mut tables2 = BTreeMap::new();
        tables2.insert(
            "t".to_string(),
            Arc::new(TableSnapshot::new(Table::new(schema2))),
        );
        assert_ne!(a, schema_fingerprint(&tables2).unwrap());
    }
}
