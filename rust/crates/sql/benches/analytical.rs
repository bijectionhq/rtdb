//! Warm Arrow cursor workloads on both live and persisted inputs.
//! The optional arguments after `--` are a power of two row count (at least 4096) and sample count.
#[path = "../tests/support/analytical.rs"]
mod analytical;

use analytical::{CASES, Fixture};
use rtdb_value::error::Result;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if !args.iter().any(|arg| arg == "--bench") { return Ok(()); }
    let mut args = args.iter().filter(|arg| arg.as_str() != "--bench");
    let rows = args.next().map_or(16_384, |arg| arg.parse::<i64>().unwrap());
    let samples = args.next().map_or(31, |arg| arg.parse::<usize>().unwrap());
    assert!(samples > 0);
    let clock = rtdb_effects::system::monotonic();
    for persisted in [false, true] {
        let input = Fixture::load(rows, 256, persisted).await?;
        for case in CASES {
            let run = input.prepare(case)?;
            let expected = run.verify(0).await?;
            assert_eq!(run.verify(1).await?, expected);
            let mut timings = Vec::with_capacity(samples);
            let io = &input.io;
            let transfers = io.transfers();
            let bytes = io.transferred_bytes();
            let decodes = io.page_decodes();
            let hits = io.decoded_hits();
            for sample in 2..samples + 2 {
                let start = clock.now();
                let found = run.drain(sample, None).await?;
                timings.push(clock.now().saturating_duration_since(start));
                assert_eq!(found, expected, "{case:?}");
            }
            let transfers = io.transfers() - transfers;
            let bytes = io.transferred_bytes() - bytes;
            let decodes = io.page_decodes() - decodes;
            let hits = io.decoded_hits() - hits;
            assert_eq!(run.verify(samples + 2).await?, expected);
            timings.sort_unstable();
            let percentile = |p: usize| timings[(samples * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
            println!(
                "{case:?} persisted={persisted} input={rows} output={expected} n={samples} p50={:.1}us p95={:.1}us \
                 peak={}B transfers={transfers} bytes={bytes} decodes={decodes} hits={hits}",
                percentile(50), percentile(95), run.context.memory.peak_bytes(),
            );
        }
    }
    Ok(())
}
