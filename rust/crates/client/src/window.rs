//! Passive state of one registration window and its recovery budget.
use std::{collections::BTreeSet, time::Duration};

use bijection_effects::Entropy;
use rtdb_value::error::{Anomaly, Kind, UnavailableKind};

use crate::{DatabaseSession, PageStep, Registration, retry::Sends, window_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_w39_step;

/// The dense interest numbers issued by one opening. Reopen from the
/// original cursor if a registration follows an unobserved page.
pub struct FeedWindow {
    after: u64,
    pending: BTreeSet<u64>,
}

impl FeedWindow {
    pub fn new(after: u64, count: std::num::NonZeroUsize) -> Self {
        Self { after, pending: (0..count.get() as u64).collect() }
    }

    pub fn register(&mut self, id: u64, after: u64) -> Registration {
        let step = window_step::registration(self.after == after, self.pending.contains(&id));
        if window_w39_step::takes(step) { self.pending.remove(&id); }
        step
    }

    pub fn ready(&self) -> bool { window_step::all_registered(self.pending.len()) }

    pub fn page(&self, own: bool, covers: bool) -> PageStep {
        window_step::page_step(self.pending.len(), own, covers)
    }
}

/// How long a feed stands before its end counts as a new outage.
pub(crate) const STANDING: Duration = Duration::from_secs(10);

/// One budget for broken openings of the same request. A feed that has
/// stood long enough is no longer a retry of the previous outage.
pub struct FeedRecovery<'a> {
    session: &'a DatabaseSession,
    budget: Option<Duration>,
    sends: Sends,
}

impl DatabaseSession {
    pub fn feed_recovery(&self, budget: Option<Duration>) -> FeedRecovery<'_> {
        FeedRecovery { session: self, budget, sends: Sends::new() }
    }
}

impl FeedRecovery<'_> {
    /// The caller has admitted an interruption, never a definitive refusal,
    /// restoration or history loss. None ends the attempt without a page.
    pub fn broken(&mut self, error: &Anomaly, standing: Duration, entropy: &dyn Entropy) -> Option<Duration> {
        if window_w39_step::is_new_outage(standing.as_nanos(), STANDING.as_nanos()) { self.sends = Sends::new(); }
        self.session.learn(error);
        self.sends.pause(error, self.budget, entropy)
    }

    /// The cursor remains unchanged and another registration is needed.
    pub fn gap(&mut self, entropy: &dyn Entropy) -> Option<Duration> {
        let gap = Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "Incomplete feed registration");
        self.broken(&gap, Duration::ZERO, entropy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    #[test]
    fn only_a_complete_registration_at_the_original_cursor_covers_a_page() {
        let mut window = FeedWindow::new(8, NonZeroUsize::new(2).unwrap());
        assert!(!window.ready());
        assert_eq!(window.register(0, 8), Registration::Take);
        assert!(!window.ready());
        assert_eq!(window.register(0, 8), Registration::Foreign);
        assert_eq!(window.register(1, 9), Registration::Reopen);
        assert!(!window.ready());
        assert_eq!(window.page(true, true), PageStep::Reopen);
        assert_eq!(window.register(1, 8), Registration::Take);
        assert!(window.ready());
        assert_eq!(window.page(false, true), PageStep::Uncovered);
        assert_eq!(window.page(true, false), PageStep::Uncovered);
        assert_eq!(window.page(true, true), PageStep::Answer);
    }
}
