//! What stands in the database of a pending erase now and can hold its purge.
//!
//! A client learns from it at its first question that somebody has to act: the handler of an enrolled wake, or whoever
//! declared a census entry. The erase job establishes later what really holds the erase, once every kept root reflects it. So a hold
//! named here may be gone by then, and one that this look does not find can hold the erase all the same: a wake that
//! only an older checkpoint of the enrollments keeps, a root, an upload, a key lease, a log frame, and everything of another member of
//! the family.

use std::collections::BTreeSet;

pub use rtdb_erasure::CensusEntry;
use rtdb_value::{coord::Version, error::Result, id::TableRef};
use uuid::Uuid;

use super::{DatabaseHandle, handle_step, read_capture::UnopenedHead};

/// The most holds one answer names.
const LISTED: usize = 32;
/// The most pages of the erase's ledger entry one answer reads.
const LEDGER_PAGES: usize = 16;
/// The most deadline slots one answer reads.
const SLOTS: usize = 4096;

/// What one bounded look found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StandingHolds {
    pub holds: BTreeSet<StandingHold>,
    /// Whether more can stand than `holds` names: a bound ended the look, or a part of it could not be read.
    pub more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StandingHold {
    /// A wake of `enrollment` names the place of an erased row, and its handler has not consumed it.
    Wake { enrollment: Uuid },
    /// A census declaration names the key or the place of an erased row, and no live row has it.
    Census(CensusEntry),
}

impl StandingHolds {
    /// Bounds the list. What it leaves out counts as more.
    fn listed(holds: BTreeSet<StandingHold>, whole: bool) -> Self {
        let more = handle_step::more_holds(whole, holds.len(), LISTED);
        Self { holds: holds.into_iter().take(LISTED).collect(), more }
    }
}

impl DatabaseHandle {
    /// What stands at `head` and can hold the pending erase at `position` of this database. A look that fails names nothing and
    /// says that more can stand: the state of the erase does not depend on it.
    pub(crate) async fn standing_holds(&self, position: u64, head: &UnopenedHead) -> StandingHolds {
        self.look_for_holds(position, head).await.unwrap_or_else(|error| {
            tracing::warn!(position, code = %error.code.name, "What can hold a pending erase could not be read, so its status names none");
            StandingHolds::listed(BTreeSet::new(), false)
        })
    }

    async fn look_for_holds(&self, position: u64, head: &UnopenedHead) -> Result<StandingHolds> {
        let site = self.writes.erase_site().await?;
        let named = rtdb_erase_ledger::erase_ledger::named_rows(
            site.store.as_ref(), &site.domain, site.database, position, LEDGER_PAGES,
        ).await?;
        let tables: BTreeSet<TableRef> = named.places.iter().map(|(table, _)| table.clone()).collect();
        let places = head.erased_places(named.places);
        let mut holds = BTreeSet::new();
        let wakes = site.standing_wakes(Version(position), &places, &tables, SLOTS, LISTED).await?
            .map(|wakes| {
                holds.extend(wakes.enrollments.into_iter().map(|enrollment| StandingHold::Wake { enrollment }));
                wakes.whole
            });
        let whole = handle_step::hold_scan_complete(named.whole, wakes);
        holds.extend(head.census_names_of(position, &named.subjects, &places).into_iter().map(StandingHold::Census));
        Ok(StandingHolds::listed(holds, whole))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_report_requires_both_scans_to_rule_out_further_holds() {
        for ledger in [false, true] {
            for wakes in [None, Some(false), Some(true)] {
                let whole = handle_step::hold_scan_complete(ledger, wakes);
                let report = StandingHolds::listed(BTreeSet::new(), whole);
                assert!(report.holds.is_empty());
                assert_eq!(report.more, !(ledger && wakes == Some(true)));
            }
        }
    }

    #[test]
    fn a_list_that_leaves_a_hold_out_says_that_more_stand() {
        let wakes = |count: usize| (0..count as u128).map(|id| StandingHold::Wake { enrollment: Uuid::from_u128(id) }).collect::<BTreeSet<_>>();
        assert_eq!(StandingHolds::listed(wakes(LISTED), true), StandingHolds { holds: wakes(LISTED), more: false });
        assert_eq!(StandingHolds::listed(wakes(LISTED + 1), true), StandingHolds { holds: wakes(LISTED), more: true });
        assert_eq!(StandingHolds::listed(wakes(1), false), StandingHolds { holds: wakes(1), more: true }, "a bounded look found one");
    }
}
