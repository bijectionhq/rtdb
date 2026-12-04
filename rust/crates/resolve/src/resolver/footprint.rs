use rtdb_format::PlacedAttempt;

/// The attempt an open transaction resolves as: its placed attempt and the decision-clock slot it was given.
/// The resolver is its one writer: it sets both when it opens the transaction, and sets `clock_slot` again before
/// `finish_source` once the transaction has committed.
#[derive(Default)]
pub(super) struct Attempt {
    pub(super) placed: Option<PlacedAttempt>,
    pub(super) clock_slot: Option<rtdb_format::decision_clock::FundedClockSlot>,
}
