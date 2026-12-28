//! cargo run --locked --release -p rtdb-format --example batch_probe
use rtdb_format::matching_iid_rows;
use rtdb_storage_encoding::id::Iid;
use std::{hint::black_box, time::Instant};

fn scalar(keys: &[[u8; 16]], probes: &[Iid]) -> Vec<(usize, usize)> {
    let mut hits = Vec::new();
    let mut cursor = 0;
    for (index, probe) in probes.iter().enumerate() {
        cursor += keys[cursor..].partition_point(|key| *key < probe.0);
        while keys.get(cursor) == Some(&probe.0) {
            hits.push((index, cursor));
            cursor += 1;
        }
        if cursor == keys.len() { break; }
    }
    hits
}

fn median(mut run: impl FnMut() -> Vec<(usize, usize)>) -> f64 {
    let mut samples = [0.0; 11];
    for sample in &mut samples {
        let start = Instant::now();
        for _ in 0..2000 { black_box(run()); }
        *sample = start.elapsed().as_secs_f64() * 1e9 / 2000.0;
    }
    samples.sort_by(f64::total_cmp);
    samples[5]
}

fn main() {
    let keys: Vec<_> = (0..4096u128).map(|i| (2 * i).to_be_bytes()).collect();
    for n in [1, 64, 256] {
        for stride in [3, 31] {
            let probes: Vec<_> = (0..n).map(|i| Iid((128u128 + i * stride).to_be_bytes())).collect();
            let before = || scalar(black_box(&keys), black_box(&probes));
            let after = || matching_iid_rows(black_box(&keys), black_box(&probes)).collect::<Vec<_>>();
            assert_eq!(before(), after());
            let (old, new) = (median(before), median(after));
            println!("keys={n} stride={stride} scalar={old:.1}ns merge={new:.1}ns speedup={:.3}x", old / new);
        }
    }
}
