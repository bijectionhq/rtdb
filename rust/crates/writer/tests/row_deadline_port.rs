use rtdb_format::log_record::{ContinuingRecord as Record};
use rtdb_history::Entry;
use rtdb_writer::writer::row_deadlines::{AutomaticExpiryEdits, DeadlineBatch, DeadlineEdits};

#[test]
fn a_home_group_without_deadline_edits_uses_an_ordinary_append() {
    let edits = DeadlineEdits::of_frame(&Record::Beacon, &Entry::default(), &AutomaticExpiryEdits::default(), &rtdb_format::log_record::AlignedRecordFacts).unwrap();
    assert!(DeadlineBatch::from_frames(vec![edits]).is_none());
}
