use rtdb_format::PlacedAttempt;

/// The attempt an open transaction resolves as.
#[derive(Default)]
pub(super) struct Attempt {
    pub(super) placed: Option<PlacedAttempt>,
}
