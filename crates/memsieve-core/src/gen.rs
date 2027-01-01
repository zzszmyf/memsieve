//! Deterministic dataset generator (ad-like `items` and `campaigns` tables).

use crate::schema::{ClusterKey, ColumnType, TableSchema};
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::Path;

/// Number of distinct tag values in the generated `items` table.
pub const ITEM_TAG_COUNT: u64 = 64;

/// Schema of the generated `items` fact table.
pub fn items_schema() -> TableSchema {
    TableSchema::builder("items")
        .columns([
            ("id", ColumnType::U64),
            ("campaign_id", ColumnType::U32),
            ("status", ColumnType::U32),
            ("region", ColumnType::U32),
            ("bid", ColumnType::U64),
            ("tag", ColumnType::Tag32),
            ("score", ColumnType::F64),
        ])
        .primary_key(["id"])
        .cluster_key(ClusterKey::new(["campaign_id"], ["bid"], false))
        .bitmap_columns(["status", "region", "tag"])
        .build()
        .expect("items schema is valid")
}

/// Schema of the generated `campaigns` dimension table.
pub fn campaigns_schema() -> TableSchema {
    TableSchema::builder("campaigns")
        .columns([
            ("id", ColumnType::U32),
            ("active", ColumnType::Bool),
            ("budget", ColumnType::U64),
            ("name", ColumnType::Tag32),
        ])
        .primary_key(["id"])
        .bitmap_columns(["active"])
        .build()
        .expect("campaigns schema is valid")
}

/// Generator configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenConfig {
    /// PRNG seed; identical seeds produce byte-identical files.
    pub seed: u64,
    /// Number of `items` rows.
    pub items: usize,
    /// Number of `campaigns` rows.
    pub campaigns: usize,
}

impl Default for GenConfig {
    fn default() -> Self {
        Self {
            seed: 42,
            items: 1_000_000,
            campaigns: 10_000,
        }
    }
}

/// Small deterministic SplitMix64 PRNG (no external dependency).
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Seeds the generator.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Next 64-bit output.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Next value in `0..bound` (returns 0 when `bound == 0`).
    pub fn next_below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next_u64() % bound
        }
    }

    /// Next value in `[0, 1)` with 53 bits of precision.
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }
}

fn item_tag(idx: u64) -> String {
    format!("tag-{:02}", idx % ITEM_TAG_COUNT)
}

fn campaign_name(id: usize) -> String {
    format!("campaign-{id:04}")
}

/// Writes `rows` generated `items` rows as NDJSON to `w`.
///
/// `campaigns` is the dimension-table size used to bound `campaign_id`
/// (`0..campaigns`, or always 0 when `campaigns == 0`).
pub fn write_items_ndjson<W: Write>(
    w: &mut W,
    seed: u64,
    rows: usize,
    campaigns: usize,
) -> io::Result<()> {
    let mut rng = SplitMix64::new(seed ^ 0x1000_0000_0000_0000);
    let campaign_bound = campaigns.max(1) as u64;
    for id in 0..rows {
        let campaign_id = rng.next_below(campaign_bound);
        let status = rng.next_below(4);
        let region = rng.next_below(100);
        let bid = rng.next_below(1_000_000);
        let tag_idx = rng.next_below(ITEM_TAG_COUNT);
        let score = rng.next_f64();
        writeln!(
            w,
            "{{\"id\":{id},\"campaign_id\":{campaign_id},\"status\":{status},\"region\":{region},\"bid\":{bid},\"tag\":\"{}\",\"score\":{score:.6}}}",
            item_tag(tag_idx)
        )?;
    }
    Ok(())
}

/// Writes `rows` generated `campaigns` rows as NDJSON to `w`.
pub fn write_campaigns_ndjson<W: Write>(w: &mut W, seed: u64, rows: usize) -> io::Result<()> {
    let mut rng = SplitMix64::new(seed ^ 0x2000_0000_0000_0000);
    for id in 0..rows {
        let active = rng.next_u64() & 1 == 0;
        let budget = rng.next_below(10_000_000);
        writeln!(
            w,
            "{{\"id\":{id},\"active\":{active},\"budget\":{budget},\"name\":\"{}\"}}",
            campaign_name(id)
        )?;
    }
    Ok(())
}

/// Writes `items.ndjson` and `campaigns.ndjson` into `dir`, creating it if
/// necessary.
pub fn write_dataset(dir: impl AsRef<Path>, cfg: &GenConfig) -> io::Result<()> {
    let dir = dir.as_ref();
    std::fs::create_dir_all(dir)?;
    {
        let file = File::create(dir.join("items.ndjson"))?;
        let mut w = BufWriter::new(file);
        write_items_ndjson(&mut w, cfg.seed, cfg.items, cfg.campaigns)?;
        w.flush()?;
    }
    {
        let file = File::create(dir.join("campaigns.ndjson"))?;
        let mut w = BufWriter::new(file);
        write_campaigns_ndjson(&mut w, cfg.seed, cfg.campaigns)?;
        w.flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn same_seed_is_byte_identical() {
        let mut a = Vec::new();
        let mut b = Vec::new();
        write_items_ndjson(&mut a, 42, 100, 10).unwrap();
        write_items_ndjson(&mut b, 42, 100, 10).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.iter().filter(|&&c| c == b'\n').count(), 100);

        let mut x = Vec::new();
        let mut y = Vec::new();
        write_items_ndjson(&mut x, 43, 100, 10).unwrap();
        write_items_ndjson(&mut y, 42, 100, 10).unwrap();
        assert_ne!(x, y);

        let mut c1 = Vec::new();
        let mut c2 = Vec::new();
        write_campaigns_ndjson(&mut c1, 42, 10).unwrap();
        write_campaigns_ndjson(&mut c2, 42, 10).unwrap();
        assert_eq!(c1, c2);
        let mut c3 = Vec::new();
        write_campaigns_ndjson(&mut c3, 43, 10).unwrap();
        assert_ne!(c1, c3);
    }

    #[test]
    fn row_counts_are_parameterized() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 1, 5, 2).unwrap();
        let lines: Vec<&str> = std::str::from_utf8(&buf).unwrap().lines().collect();
        assert_eq!(lines.len(), 5);
        let v: serde_json::Value = serde_json::from_str(lines[4]).unwrap();
        assert_eq!(v["id"], 4);
        assert!(v["campaign_id"].as_u64().unwrap() < 2);

        let mut cbuf = Vec::new();
        write_campaigns_ndjson(&mut cbuf, 1, 3).unwrap();
        assert_eq!(cbuf.iter().filter(|&&c| c == b'\n').count(), 3);
    }

    #[test]
    fn schemas_match_generated_columns() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 9, 1, 1).unwrap();
        let j: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&buf).unwrap().trim()).unwrap();
        let schema = items_schema();
        assert_eq!(schema.name(), "items");
        for c in schema.columns() {
            assert!(j.get(&c.name).is_some(), "missing {}", c.name);
        }
        let mut cbuf = Vec::new();
        write_campaigns_ndjson(&mut cbuf, 9, 1).unwrap();
        let cj: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&cbuf).unwrap().trim()).unwrap();
        for c in campaigns_schema().columns() {
            assert!(cj.get(&c.name).is_some(), "missing {}", c.name);
        }
    }

    #[test]
    fn write_dataset_creates_both_files() {
        let dir = std::env::temp_dir().join(format!(
            "memsieve-gen-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let cfg = GenConfig {
            seed: 5,
            items: 7,
            campaigns: 3,
        };
        write_dataset(&dir, &cfg).unwrap();
        let items = std::fs::read_to_string(dir.join("items.ndjson")).unwrap();
        let campaigns = std::fs::read_to_string(dir.join("campaigns.ndjson")).unwrap();
        assert_eq!(items.lines().count(), 7);
        assert_eq!(campaigns.lines().count(), 3);
        std::fs::remove_dir_all(&dir).ok();
        let _ = Cursor::new(&items);
    }
}
