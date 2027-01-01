//! `memsieve-gen`: write a deterministic NDJSON dataset.
//!
//! Usage: cargo run --example memsieve-gen -- [--seed N] [--items N]
//!        [--campaigns N] [--out DIR]

use memsieve_core::gen::{write_dataset, GenConfig};
use std::path::PathBuf;

fn main() {
    let mut cfg = GenConfig::default();
    let mut out = PathBuf::from("data");
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .unwrap_or_else(|| panic!("missing value for {name}"))
        };
        match arg.as_str() {
            "--seed" => cfg.seed = value("--seed").parse().expect("valid seed"),
            "--items" => cfg.items = value("--items").parse().expect("valid row count"),
            "--campaigns" => cfg.campaigns = value("--campaigns").parse().expect("valid row count"),
            "--out" => out = PathBuf::from(value("--out")),
            "-h" | "--help" => {
                println!("usage: memsieve-gen [--seed N] [--items N] [--campaigns N] [--out DIR]");
                return;
            }
            other => panic!("unknown argument: {other}"),
        }
    }
    write_dataset(&out, &cfg).expect("write dataset");
    println!(
        "wrote {} items and {} campaigns (seed {}) to {}",
        cfg.items,
        cfg.campaigns,
        cfg.seed,
        out.display()
    );
}
