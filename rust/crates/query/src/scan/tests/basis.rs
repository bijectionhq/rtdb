
use super::{bounds, descriptor_scan, live_table_with_values};

use std::sync::Arc;

use rtdb_plan::{Expr, TemporalFilter};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{time::Interval, error::Result, logical::TimeUnit, timestamp::Timestamp, value::Value};

fn at(micros: i64) -> Expr {
    Expr::Literal(Value::Timestamp {
        value: micros,
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
}

#[tokio::test]
async fn scan_bounds_clamp_future_selectors_to_the_exact_cut() -> Result<()> {
    let (state, table, _) = live_table_with_values([Value::I64(1)]);
    let snapshot = state.snapshot();
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage);
    let cut = snapshot.tx_basis().unwrap().system_time;
    for selection in [
        TemporalFilter::Default,
        TemporalFilter::At(at(300)),
        TemporalFilter::FromTo {
            from: at(200),
            to: at(300),
        },
        TemporalFilter::Between {
            from: at(200),
            to: at(300),
        },
    ] {
        scan.system_time = selection;
        assert_eq!(
            bounds(&scan, &snapshot, &execution).await?.system_time,
            Interval::at(cut)?
        );
    }
    scan.system_time = TemporalFilter::All;
    assert_eq!(
        bounds(&scan, &snapshot, &execution).await?.system_time,
        Interval::new(Timestamp::MIN, cut.next()?)?
    );
    let upper = cut.next()?;
    for selection in [
        TemporalFilter::At(at(i64::MAX)),
        TemporalFilter::Between {
            from: at(300),
            to: at(200),
        },
    ] {
        scan.system_time = selection;
        assert_eq!(
            bounds(&scan, &snapshot, &execution).await?.system_time,
            Interval::new(upper, upper)?
        );
    }
    let uncapped = snapshot.with_system_time_cap(None)?;
    scan.system_time = TemporalFilter::Default;
    assert_eq!(
        bounds(&scan, &uncapped, &execution).await?.system_time,
        Interval::ALL
    );
    Ok(())
}
