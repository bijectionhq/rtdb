//! An answer a client transport may take: the erasure closure it was read under was rechecked after the read, or no
//! erase can reach what it says.

use std::sync::Arc;

use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use rtdb_domain::region_answer::RegionServed;
use crate::delivery::adapter::AdapterReadDelivery;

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

    pub async fn clear(self, cancellation: &CancellationToken) -> Result<Cleared<T>> {
        let region = self.delivery.grant(cancellation).await?;
        Ok(Cleared::checked(self.value, region))
    }
}

/// Why no erase can reach a reply. An erase removes the rows of a unit, so a reply that says nothing about any row
/// owes no closure check. Each case names the whole content of the reply it exempts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoErasable {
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
    /// The cut of the table totals of a database and its suspension identity, with no total, or the totals of a birth root
    /// that holds no row.
    TableTotals,
}

/// A check made outside the view a value was read from, after the value was computed. Each case names the whole check,
/// and only the code that makes it states it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Judged {
    /// Every listed row stands at its database's current head: its deadline slot is there, which an erase of that database
    /// cancels in its own commit, and where the database inherits erases, the row itself under the family mask in force.
    StandingRows,
}

/// A value whose closure check has passed, or a value no erase can reach.
///
/// A closure check reads this cell's ledgers, and a cell that another region replaced learns of no later erase. So every
/// constructor of a value an erase can reach requires the [`RegionServed`] returned by the check.
#[must_use = "a cleared answer is spent by the transport that takes it"]
pub struct Cleared<T> {
    value: T,
}

impl<T: std::fmt::Debug> std::fmt::Debug for Cleared<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cleared").field("value", &self.value).finish_non_exhaustive()
    }
}

impl<T> Cleared<T> {
    /// A reply no erase can reach, for the reason `_why` states.
    pub fn unerasable(value: T, _why: NoErasable) -> Self {
        Self { value }
    }

    /// A value the check `_by` names has just passed, in the cell `_region` was asked of after that check.
    pub fn judged(value: T, _by: Judged, _region: RegionServed) -> Self {
        Self { value }
    }

    /// A value whose fork-family check has just passed. Only the check itself calls this.
    pub(crate) fn checked(value: T, _region: RegionServed) -> Self {
        Self { value }
    }

    /// A value computed at the recorded head `reader` was opened at, once the masks it read under still hold every
    /// committed erase of its family. `None` where an erase is ahead of them or of the head.
    pub async fn under_recorded_masks(value: T, reader: &rtdb_writer::WriterHandle, recorded: u64) -> Result<Option<Self>> {
        let region = reader.confirm_recorded_masks(recorded).await?;
        Ok(region.map(|witness| Self::checked(value, witness)))
    }

    /// An answer no read produced, for a test of what a transport does with one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(value: T) -> Self {
        Self { value }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    /// The value, and its passed check for the reply built from it ([`Cleared::over`]).
    pub fn split(self) -> (T, Cleared<()>) {
        (self.value, Cleared { value: () })
    }

    pub fn into_value(self) -> T {
        self.value
    }
}

impl Cleared<()> {
    pub fn and(self, _other: Self) -> Self { self }

    pub fn over<U>(self, reply: U) -> Cleared<U> {
        Cleared { value: reply }
    }
}

impl<T, E> Cleared<std::result::Result<T, E>> {
    pub fn transpose(self) -> std::result::Result<Cleared<T>, E> {
        self.value.map(|value| Cleared { value })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::Anomaly;

    use super::*;
    struct Advanced;

    #[async_trait::async_trait]
    impl AdapterReadDelivery for Advanced {
        async fn grant(&self, _: &CancellationToken) -> Result<RegionServed> {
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
    fn a_refusal_survives_rendering_a_checked_result() {
        let answer = Cleared::unerasable(Err::<u64, _>(17), NoErasable::HistoryFloors);
        assert_eq!(answer.transpose().unwrap_err(), 17);
    }
}
