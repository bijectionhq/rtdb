//! An answer a client transport may take: the erasure closure it was read under was rechecked after the read, or no
//! erase can reach what it says.

use std::sync::Arc;

use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{DeliveryGrant, RegionServed, RelayWitness};
use crate::feeds::AdapterReadDelivery;

#[path = "cleared_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cleared_step;

/// A computed answer together with the view it was read from. Only [`Self::clear`] turns it into something a transport
/// takes, so a value cannot be paired with the check of another read.
#[must_use = "an answer leaves only after its closure check"]
pub struct Answer<T> {
    value: T,
    delivery: Arc<dyn AdapterReadDelivery>,
}

impl<T> Answer<T> {
    /// Called by a capture with the view it read `value` from.
    pub(crate) fn captured(value: T, delivery: Arc<dyn AdapterReadDelivery>) -> Self {
        Self { value, delivery }
    }

    /// The reply rendered from this answer, which still owes the same check.
    pub fn render<U, E>(self, render: impl FnOnce(T) -> std::result::Result<U, E>) -> std::result::Result<Answer<U>, E> {
        Ok(Answer { value: render(self.value)?, delivery: self.delivery })
    }

    /// Rechecks the closure of the view the answer was read from and takes the custody its delivery needs.
    pub async fn clear(self, cancellation: &CancellationToken) -> Result<Cleared<T>> {
        let grant = self.delivery.grant(cancellation).await?.into_transport();
        let (value, grants) = cleared_step::clear(self.value, grant);
        Ok(Cleared { value, grants })
    }
}

/// Why no erase can reach a reply. An erase removes the rows of a unit, so a reply that says nothing about any row
/// owes no closure check. Each case names the whole content of the reply it exempts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoErasable {
    /// The generation counter of a common record the database defines or of a key the caller named, never its content.
    GlobalGenerations,
    /// Raised fence numbers and confirmed incarnations under digests the fencing application derived.
    FenceRegister,
    /// Commit metering: a scope the application chose for its meter, with a count. A meter binds no unit.
    OwnerCounters,
    /// The declared key column's name, the lane's hash range and the change positions a reaction has consumed.
    /// A position is a commit version with the digest of a table name, a row address and an ordinal, never of a value.
    ReactionLane,
    /// A reaction's lane count and layout generation.
    ReactionLayout,
    /// The name, lease and coverage counts of an index under construction.
    IndexCoverage,
    /// The positions and times below which a database no longer restores or retains history, and who holds them.
    HistoryFloors,
    /// Where databases are served and how far their signed logs reach: routes, scopes, head versions, positions, seals,
    /// frame digests and restore markers.
    Directory,
    /// The selection a fork was born with, as the forking caller stated it: tables, places and id ranges, never read
    /// from a row.
    ForkFilter,
    /// The bytes a database retains.
    Footprint,
    /// The groups and counters a database declared for its census, its cut and its suspension identity, with no total, or
    /// the totals of a birth root that holds no row.
    CensusRegister,
    /// The fence lineages an actor enrolled, by the names it gave them.
    FenceEnrollments,
}

/// A check made outside the view a value was read from, after the value was computed. Each case names the whole check,
/// and only the code that makes it states it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Judged {
    /// Every listed row stands at its database's current head: its deadline slot is there, which an erase of that database
    /// cancels in its own commit, and where the database inherits erases, the row itself under the family mask in force.
    StandingRows,
}

/// A value whose closure check has passed, with the custody that check left, or a value no erase can reach.
///
/// A closure check reads this cell's ledgers, and a cell that another region replaced learns of no later erase. So every
/// constructor of a value an erase can reach spends the [`RegionServed`] that its check returned, and an answer of another
/// node carries the keeper witness of the node that asked for it.
#[must_use = "a cleared answer is spent by the transport that takes it"]
pub struct Cleared<T> {
    value: T,
    grants: Vec<DeliveryGrant>,
}

impl<T: std::fmt::Debug> std::fmt::Debug for Cleared<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cleared").field("value", &self.value).finish_non_exhaustive()
    }
}

impl<T> Cleared<T> {
    /// A reply no erase can reach, for the reason `_why` states.
    pub fn unerasable(value: T, _why: NoErasable) -> Self {
        Self { value, grants: Vec::new() }
    }

    /// A value the check `_by` names has just passed, in the cell `_region` was asked of after that check.
    pub fn judged(value: T, _by: Judged, _region: RegionServed) -> Self {
        Self { value, grants: Vec::new() }
    }

    /// A value whose fork-family check has just passed. Only the check itself calls this.
    pub(crate) fn checked(value: T, _region: RegionServed) -> Self {
        Self { value, grants: Vec::new() }
    }

    /// A value computed at the recorded head `reader` was opened at, once the masks it read under still hold every
    /// committed erase of its family. `None` where an erase is ahead of them or of the head.
    pub async fn under_recorded_masks(value: T, reader: &rtdb_writer::WriterHandle, recorded: u64) -> Result<Option<Self>> {
        let region = reader.confirm_recorded_masks(recorded).await?;
        Ok(cleared_step::confirmed(value, region).map(|(answer, witness)| Self::checked(answer, witness)))
    }

    /// An answer another node cleared before it sent it, under the keeper witness it carries. The release minted from
    /// that witness bounds how long this node may forward it.
    pub fn relayed(value: T, _witness: &RelayWitness) -> Self {
        Self { value, grants: Vec::new() }
    }

    /// An answer no read produced, for a test of what a transport does with one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(value: T) -> Self {
        Self { value, grants: Vec::new() }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    /// The value, and its passed check for the reply built from it ([`Cleared::over`]).
    pub fn split(self) -> (T, Cleared<()>) {
        let (value, grants) = cleared_step::split(self.value, self.grants);
        (value, Cleared { value: (), grants })
    }

    /// The value and the custody its transport holds and checks until the handoff.
    pub fn into_parts(self) -> (T, Vec<DeliveryGrant>) {
        (self.value, self.grants)
    }
}

impl Cleared<()> {
    /// The checks of both values, for a reply that holds both.
    pub fn and(self, other: Self) -> Self {
        Self { value: (), grants: cleared_step::joined(self.grants, other.grants) }
    }

    /// The earliest transport deadline of the custody the check left.
    pub fn transport_deadline(&self) -> Option<super::DeliveryCutoff> {
        self.grants.iter().fold(None, |held, grant| {
            match cleared_step::deadline(held, grant.transport_deadline()) {
                cleared_step::Deadline::Ready(deadline) => deadline,
                cleared_step::Deadline::Compare(a, b) => Some(a.earlier(&b)),
            }
        })
    }

    /// The reply built from the value this check covered.
    pub fn over<U>(self, reply: U) -> Cleared<U> {
        let (value, grants) = cleared_step::over(self.grants, reply);
        Cleared { value, grants }
    }
}

impl<T, E> Cleared<std::result::Result<T, E>> {
    /// The cleared answer of a read that produced one, or the read's refusal.
    pub fn transpose(self) -> std::result::Result<Cleared<T>, E> {
        let (value, grants) = cleared_step::transpose(self.value, self.grants)?;
        Ok(Cleared { value, grants })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::Anomaly;

    use super::*;
    use crate::feeds::AdapterReadGrant;

    struct Advanced;

    #[test]
    fn a_successful_reply_keeps_both_grant_sequences_in_order() {
        let grants = cleared_step::joined(vec![1, 2], vec![2, 3]);
        let reply = cleared_step::transpose(Ok::<_, u64>("reply"), grants);
        assert_eq!(reply, Ok(("reply", vec![1, 2, 2, 3])));
        let refused = cleared_step::transpose(Err::<u64, _>(17), vec![1, 2]);
        assert_eq!(refused, Err(17));
    }

    #[async_trait::async_trait]
    impl AdapterReadDelivery for Advanced {
        async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
            Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, "A family erase followed the read"))
        }
    }

    #[tokio::test]
    async fn an_answer_whose_closure_advanced_never_clears_even_when_rendered() {
        let answer = Answer::captured(7_u64, Arc::new(Advanced));
        let rendered = answer.render(|value| Ok::<_, ()>(value.to_string())).unwrap();
        let refused = rendered.clear(&CancellationToken::new()).await.err().expect("the advanced closure refuses");
        assert_eq!(refused.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    }

    #[test]
    fn a_reply_no_erase_reaches_holds_no_custody() {
        let (value, grants) = Cleared::unerasable(3, NoErasable::GlobalGenerations).into_parts();
        assert_eq!((value, grants.len()), (3, 0));
    }
}
