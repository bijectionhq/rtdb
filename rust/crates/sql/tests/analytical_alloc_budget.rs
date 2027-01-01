//! Heap allocations for a warm open, parameter bind, Arrow drain and close.
//! A process-wide allocator requires this binary to contain just one test.
#[path = "support/allocations.rs"]
mod allocations;
#[path = "support/analytical.rs"]
mod analytical;

use allocations::{delta, snap};
use analytical::{CASES, Fixture};
use rtdb_value::error::Result;

#[tokio::test(flavor = "current_thread")]
async fn prepared_analytics_stay_below_row_and_payload_allocation_budgets() -> Result<()> {
    const ROWS: usize = 4096;
    const PAYLOAD: usize = 4096;
    const SAMPLES: usize = 5;
    let input = Fixture::load(ROWS as i64, PAYLOAD, false).await?;
    for case in CASES {
        let run = input.prepare(case)?;
        let rows = run.verify(0).await?;
        assert_eq!(run.verify(1).await?, rows);
        let mut counts = [0; SAMPLES];
        let mut bytes = [0; SAMPLES];
        for i in 0..SAMPLES {
            let start = snap();
            let found = run.drain(i + 2, None).await?;
            (counts[i], bytes[i]) = delta(start, snap());
            assert_eq!(found, rows, "{case:?}");
            assert_eq!(run.context.memory.used_bytes(), 0, "{case:?} retained a page");
        }
        assert_eq!(run.verify(SAMPLES + 2).await?, rows);
        counts.sort_unstable();
        bytes.sort_unstable();
        let calls = counts[SAMPLES / 2];
        let allocated = bytes[SAMPLES / 2];
        let peak = run.context.memory.peak_bytes();
        eprintln!("{case:?} {rows} rows, {calls} allocations, {allocated} bytes, peak charge {peak}");
        // An owned map and two field names per input row already exceed the count ceiling.
        // One copy of the omitted payload exceeds the byte ceiling.
        assert!(calls < (3 * ROWS) as u64, "{case:?} used {calls} allocations");
        assert!(allocated < (PAYLOAD * ROWS) as u64, "{case:?} allocated {allocated} bytes");
        assert!(peak < PAYLOAD * ROWS, "{case:?} charged {peak} bytes");
        assert_eq!(run.context.spill_peak_bytes(), 0, "{case:?}");
    }
    assert_eq!(input.io.page_decodes(), 0);
    drop(input);

    let indexed = Fixture::load(ROWS as i64, 256, true).await?;
    for case in CASES {
        let run = indexed.prepare(case)?;
        let rows = run.verify(0).await?;
        assert_eq!(run.verify(1).await?, rows);
        assert_eq!(run.context.memory.used_bytes(), 0, "{case:?} retained a persisted page");
        assert_eq!(run.context.spill_peak_bytes(), 0, "{case:?}");
    }
    assert!(indexed.io.page_decodes() > 0);
    Ok(())
}
