use rtdb_format::log_record::{ContinuingRecord as Record, shard::ShardId};
use rtdb_history::Entry;
use rtdb_writer::writer::row_deadlines::{AutomaticExpiryEdits, DeadlineBatch, DeadlineEdits};

#[test]
fn a_shard_group_without_deadline_edits_uses_an_ordinary_append() {
    let edits = DeadlineEdits::of_frame(&Record::Beacon, &Entry::default(), &AutomaticExpiryEdits::default(), &rtdb_format::log_record::AlignedRecordFacts).unwrap()
        .map(|edits| edits.by_shard(ShardId(1)));
    assert!(DeadlineBatch::from_frames(vec![edits]).is_none());
}
