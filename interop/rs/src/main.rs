use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use parquet::bloom_filter::Sbbf;
use serde_json::json;

fn run_validate_bloom(crystal_dir: &Path, rust_out_dir: &Path) -> Result<()> {
    fs::create_dir_all(rust_out_dir)
        .with_context(|| format!("creating {}", rust_out_dir.display()))?;

    // 1. Write official Parquet SBBF bytes (raw bitset + Thrift-framed Parquet form)
    //    inserting 0i64..999i64 and "service-0".."service-999" (XXH64 seed=0).
    let mut rust_sbbf = Sbbf::new_with_ndv_fpp(2000, 0.01)
        .map_err(|e| anyhow!("Sbbf::new_with_ndv_fpp failed: {e}"))?;
    for i in 0_i64..1000_i64 {
        rust_sbbf.insert(&i);
    }
    for i in 0..1000 {
        let s = format!("service-{i}");
        rust_sbbf.insert(&s.as_str());
    }

    let mut raw_bitset = Vec::new();
    rust_sbbf
        .write_bitset(&mut raw_bitset)
        .map_err(|e| anyhow!("Sbbf::write_bitset failed: {e}"))?;
    fs::write(rust_out_dir.join("rust_sbbf.bin"), &raw_bitset)?;

    let mut thrift_framed = Vec::new();
    rust_sbbf
        .write(&mut thrift_framed)
        .map_err(|e| anyhow!("Sbbf::write failed: {e}"))?;
    fs::write(rust_out_dir.join("rust_sbbf_parquet.bin"), &thrift_framed)?;

    // Self-verify round-trip
    let rt_raw = Sbbf::new(&raw_bitset);
    let rt_thrift = Sbbf::from_bytes(&thrift_framed)
        .map_err(|e| anyhow!("self-check Sbbf::from_bytes failed: {e}"))?;
    for i in 0_i64..1000_i64 {
        assert!(rt_raw.check(&i) && rt_thrift.check(&i));
    }
    for i in 0..1000 {
        let s = format!("service-{i}");
        assert!(rt_raw.check(&s.as_str()) && rt_thrift.check(&s.as_str()));
    }

    // 2. Read & verify Crystal-produced crystal_sbbf.bin
    let crystal_path = crystal_dir.join("crystal_sbbf.bin");
    let mut crystal_report = json!(null);
    let mut failure_msg: Option<String> = None;

    if crystal_dir != Path::new("-") && crystal_path.exists() {
        let bytes = fs::read(&crystal_path)
            .with_context(|| format!("reading {}", crystal_path.display()))?;

        let (sbbf, framing) = match Sbbf::from_bytes(&bytes) {
            Ok(s) => (s, "parquet_thrift_header"),
            Err(_) if bytes.len() >= 32 && bytes.len() % 32 == 0 => {
                (Sbbf::new(&bytes), "raw_bitset")
            }
            Err(e) => bail!(
                "crystal_sbbf.bin ({} bytes) is neither valid Parquet Thrift SBBF ({e}) nor 32-byte aligned raw bitset",
                bytes.len()
            ),
        };

        let mut str_hits = 0usize;
        for i in 0..1000 {
            let k = format!("key_{i}");
            if sbbf.check(&k.as_str()) {
                str_hits += 1;
            }
        }
        let mut i64_hits = 0usize;
        for i in 0_i64..1000_i64 {
            if sbbf.check(&i) {
                i64_hits += 1;
            }
        }

        let mut false_positives = 0usize;
        let probe_absent = 2000usize;
        for i in 100_000_i64..101_000_i64 {
            if sbbf.check(&i) {
                false_positives += 1;
            }
        }
        for i in 0..1000 {
            let k = format!("absent_key_{i}");
            if sbbf.check(&k.as_str()) {
                false_positives += 1;
            }
        }
        let fpp = false_positives as f64 / probe_absent as f64;

        let hash_mismatch = str_hits < 1000 || i64_hits < 1000;
        let diagnostic = if hash_mismatch {
            Some(format!(
                "Crystal SBBF mismatch under Parquet XXH64(seed=0): i64_hits={i64_hits}/1000, str_hits={str_hits}/1000, fpp={fpp:.4}"
            ))
        } else if fpp > 0.05 {
            Some(format!(
                "FPP too high: {fpp:.4} ({false_positives}/{probe_absent})"
            ))
        } else {
            None
        };

        crystal_report = json!({
            "file": "crystal_sbbf.bin",
            "bytes": bytes.len(),
            "framing": framing,
            "num_blocks": sbbf.num_blocks(),
            "str_hits": str_hits,
            "str_expected": 1000,
            "i64_hits": i64_hits,
            "i64_expected": 1000,
            "absent_probes": probe_absent,
            "false_positives": false_positives,
            "fpp": fpp,
            "hash_mismatch": hash_mismatch,
            "diagnostic": diagnostic,
        });

        if let Some(msg) = diagnostic {
            failure_msg = Some(msg);
        }
    }

    let report = json!({
        "command": "validate-bloom",
        "status": if failure_msg.is_none() { "ok" } else { "failed" },
        "rust_written": {
            "raw_bitset_file": "rust_sbbf.bin",
            "raw_bitset_bytes": raw_bitset.len(),
            "parquet_framed_file": "rust_sbbf_parquet.bin",
            "parquet_framed_bytes": thrift_framed.len(),
            "num_blocks": rust_sbbf.num_blocks(),
            "hash_algorithm": "XXH64(seed=0)"
        },
        "crystal": crystal_report
    });
    println!("{}", serde_json::to_string_pretty(&report)?);

    if let Some(msg) = failure_msg {
        bail!("{msg}");
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        bail!("usage: bloom_interop_rs <crystal_dir> <rust_out_dir>");
    }
    run_validate_bloom(&PathBuf::from(&args[1]), &PathBuf::from(&args[2]))
}
