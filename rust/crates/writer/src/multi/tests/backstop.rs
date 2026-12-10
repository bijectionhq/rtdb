//! The Logkeeper backstop of a database's unpublished-bytes bound U (SHARD-v2 R59): a writer opens only where the cell's
//! per-database Logkeeper quota is at least U, so Logkeeper never refuses a write before U's escrow does.

use rtdb_fold_persisted::catalog::Limits;
use rtdb_log::CellLimits;

use super::*;

/// The quota every test cell's logs name (`test_support::cell::LIMITS`, 64 MiB).
const QUOTA: u64 = 64 << 20;

fn unpublished(unpublished_bytes: u64) -> Limits {
    Limits { unpublished_bytes, l0_files_per_table: 64 }
}

/// Open: a database whose U the cell quota covers, exactly, opens its writer.
#[tokio::test]
async fn a_writer_opens_where_the_cell_quota_covers_its_unpublished_bound() {
    let cell = Cell::with_limits(unpublished(QUOTA));
    cell.create(DATABASE).await;
    assert!(cell.logs.writer(DATABASE, 1).await.is_ok(), "U equal to the cell quota opens");
}

/// U raised: a database whose U is raised past the cell quota is refused when its writer opens.
#[tokio::test]
async fn a_writer_whose_unpublished_bound_exceeds_the_cell_quota_is_refused_at_open() {
    let cell = Cell::with_limits(unpublished(QUOTA + 1));
    cell.create(DATABASE).await;
    let refused = cell.logs.writer(DATABASE, 1).await.err().expect("U above the cell quota is refused");
    assert_eq!(refused.code.name, rtdb_log::errors::QUOTA_BELOW_UNPUBLISHED.name);
}

/// Quota lowered: a database that opened under the cell quota is refused when a node configured with a lower quota
/// opens its writer again.
#[tokio::test]
async fn a_writer_reopened_under_a_cell_quota_lowered_below_its_unpublished_bound_is_refused() {
    let cell = Cell::with_limits(unpublished(QUOTA));
    cell.create(DATABASE).await;
    drop(cell.writer(DATABASE, 1).await);
    let lowered = cell.logs.clone().with_limits(CellLimits::from_quiet_ms(100, QUOTA - 1, 1 << 20));
    let refused = lowered.writer(DATABASE, 2).await.err().expect("a quota lowered below U is refused");
    assert_eq!(refused.code.name, rtdb_log::errors::QUOTA_BELOW_UNPUBLISHED.name);
}
