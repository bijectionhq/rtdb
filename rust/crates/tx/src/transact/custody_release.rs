use super::*;
use super::state::Rows;

pub const CUSTODY_RELEASE_NAMESPACE: [u8; 32] = *b"rtdb/v1/custody-release-receipt\0";

pub fn custody_writer_matches(fence: &CustodyWriterFence, head: &HeadState, set: &rtdb_fold_persisted::persisted::ReadSet, now: Timestamp) -> Result<Lookup<bool>> {
    super::receipts::lookup_view(set, head, |view| check_writer_fence(fence, view, now))
}

pub fn custody_writer_read_key(fence: &CustodyWriterFence, lineage_keys: &rtdb_keys::lineage::LineageKeys) -> rtdb_fold_persisted::persisted::ReadKey {
    db_writer::point(lineage_keys, &fence.table, &fence.id)
}

pub(super) fn check_writer_fence(fence: &CustodyWriterFence, rows: &dyn Rows, now: Timestamp) -> Result<bool> {
    let current = now.max(rows.head().system_time);
    for valid_at in [fence.valid_at, current] {
        if rows.row(&fence.table, &fence.id, valid_at)?.and_then(|row| row.written()) != Some(fence.written) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn check_writer_requirement(requirement: &Guard, rows: &dyn Rows, now: Timestamp) -> Result<bool> {
    let Guard::Version { table, id, valid_at: Some(valid_at), expect: Version::Written(written) } = requirement else {
        return Ok(false);
    };
    check_writer_fence(&CustodyWriterFence { table: table.clone(), id: id.clone(), valid_at: *valid_at, written: *written }, rows, now)
}
