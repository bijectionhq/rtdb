//! The one record of the row expiry due that an open database keeps armed. Its writer and its seat share it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::invitation_step::{Invited, after_fire, fired, seat_owes, writer_owes};

#[derive(Clone, Debug)]
pub struct ExpiryInvitation(Arc<Mutex<Invited>>);

impl Default for ExpiryInvitation {
    fn default() -> Self { Self(Arc::new(Mutex::new(Invited::Never))) }
}

impl ExpiryInvitation {
    fn invited(&self) -> MutexGuard<'_, Invited> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Another node may have settled the due before this seat opened.
    pub(super) fn forget(&self) { *self.invited() = Invited::Never; }

    /// Claims the arm that the writer owes before it appends a row that expires at `row`. A fire meets the claim, so it keeps
    /// a due that this arm finds standing.
    pub(in crate::pipeline) fn claim(&self, next: Option<i64>, row: i64, now: i64) -> Option<Arming> {
        let mut invited = self.invited();
        let at = writer_owes(*invited, next, row, now)?;
        *invited = Invited::At(at);
        Some(Arming { pending: Some(self.clone()), at })
    }

    /// When a visit of the seat has to arm the due for the expiry at `next`.
    pub fn owed(&self, next: i64, now: i64) -> Option<i64> { seat_owes(*self.invited(), next, now) }

    pub fn armed(&self, at: i64) { *self.invited() = Invited::At(at); }

    /// When the due comes again that found this writer alive, and `None` where it is settled.
    pub fn fired(&self, next: Option<i64>, now: i64) -> Option<i64> {
        let mut invited = self.invited();
        let again = fired(*invited, next, now);
        *invited = after_fire(again);
        again
    }
}

/// An arm on its way. Dropped without an answer, it leaves the due to the next visit of the seat.
pub(in crate::pipeline) struct Arming {
    pending: Option<ExpiryInvitation>,
    at: i64,
}

impl Arming {
    pub(in crate::pipeline) fn at(&self) -> i64 { self.at }

    pub(in crate::pipeline) fn answered(mut self) { self.pending = None; }
}

impl Drop for Arming {
    fn drop(&mut self) {
        if let Some(invitation) = &self.pending { *invitation.invited() = Invited::Unanswered; }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::invitation_step::REVIEW;

    #[test]
    fn a_held_seat_arms_one_row_expiry_due_and_moves_it_only_for_an_earlier_row() {
        let (now, month) = (1_000_000, 2_592_000_000_000);
        let seat = ExpiryInvitation::default();
        let first = seat.owed(month, now).unwrap();
        assert_eq!(first, month + REVIEW);
        seat.armed(first);
        assert_eq!(seat.owed(month, now + 60_000_000), None);
        assert_eq!(seat.owed(month + 5, now), None, "a later row leaves it");
        let sooner = seat.owed(5_000_000, now).unwrap();
        assert_eq!(sooner, 5_000_000 + REVIEW);
        seat.armed(sooner);
        assert_eq!(seat.owed(5_000_000, sooner + 10), None, "its fire names the next one");
        assert!(seat.owed(5_000_000, sooner + REVIEW).is_some());
    }

    #[test]
    fn the_writer_arms_before_its_first_expiring_row_and_leaves_a_failed_arm_to_the_seat() {
        let now = 1_000;
        let shared = ExpiryInvitation::default();
        let arming = shared.claim(None, 9_000, now).unwrap();
        assert_eq!(arming.at(), 9_000 + REVIEW);
        assert!(shared.claim(None, 8_000, now).is_none(), "one arm at a time");
        drop(arming);
        assert!(shared.claim(None, 8_000, now).is_none());
        assert_eq!(shared.owed(8_000, now), Some(8_000 + REVIEW));

        shared.forget();
        shared.claim(None, 9_000, now).unwrap().answered();
        assert_eq!(shared.owed(9_000, now), None);
        assert!(shared.claim(None, 9_500, now).is_none());
    }

    #[test]
    fn only_a_dropped_claim_leaves_the_new_due_to_the_seat() {
        let shared = ExpiryInvitation::default();
        let pending = shared.claim(None, 100, 0).unwrap();
        assert_eq!(shared.fired(Some(90), 10), Some(90 + REVIEW));
        pending.answered();
        assert_eq!(shared.owed(90, 20), None);
        shared.forget();
        let pending = shared.claim(None, 100, 0).unwrap();
        assert_eq!(shared.fired(Some(90), 10), Some(90 + REVIEW));
        drop(pending);
        assert_eq!(shared.owed(90, 20), Some(90 + REVIEW));
    }

    #[test]
    fn a_due_that_comes_while_the_first_row_is_appended_stays() {
        let shared = ExpiryInvitation::default();
        shared.claim(None, 9_000, 1_000).unwrap().answered();
        assert_eq!(shared.fired(None, 2_000), Some(9_000 + REVIEW));
        assert_eq!(shared.fired(None, 9_000 + REVIEW), None);
        assert!(shared.claim(None, 9_000 + 2 * REVIEW, 9_000 + REVIEW).is_some(), "a settled due is armed again");
    }
}
