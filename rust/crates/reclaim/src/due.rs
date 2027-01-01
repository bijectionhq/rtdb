//! Pure derivation of due items (`Erase`, `Collect`, `Dispose`) consumed by Pass C's due agent (Pass D §2, §3.2, N6).

use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::evidence::{CheckedEnding, EndingKind};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;

/// A background pass item derived purely from folded state and collection/ledger evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DueItem {
    Erase { issuer: Uuid, due: Timestamp },
    Collect { database: Uuid },
    Dispose { database: Uuid, due: Option<Timestamp> },
}

/// Projected state used by [`due_items`] to derive what Pass C's due agent should schedule.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DueEvidence {
    pub database: Uuid,
    /// Earliest legal deadline per issuer for any erase whose physical pass is still owed.
    pub owed_erases: Vec<(Uuid, Timestamp)>,
    /// Whether this database has pending retirement records, expired claims, or superseded root objects.
    pub collection_pending: bool,
    /// Checked ending of this database, if its log head has ended.
    pub ending: Option<CheckedEnding>,
    /// Whether disposal has not yet reached `Gone`.
    pub disposal_remaining: bool,
}

/// Derives the sorted, deduplicated set of due items for `evidence.database`.
pub fn due_items(evidence: &DueEvidence) -> Vec<DueItem> {
    let mut items = Vec::new();
    push_erases(evidence, &mut items);
    if evidence.collection_pending {
        items.push(DueItem::Collect { database: evidence.database });
    }
    if let Some(ending) = due_step::undisposed(evidence.ending, evidence.disposal_remaining) {
        push_disposal(evidence, ending, &mut items);
    }
    items
}

/// The owed erases, in the order of their issuers and each at its earliest deadline.
fn push_erases(evidence: &DueEvidence, items: &mut Vec<DueItem>) {
    let mut earliest_by_issuer: std::collections::BTreeMap<Uuid, Timestamp> = std::collections::BTreeMap::new();
    for &(issuer, deadline) in &evidence.owed_erases {
        earliest_by_issuer
            .entry(issuer)
            .and_modify(|existing| *existing = Timestamp(due_step::earliest_due(existing.0, deadline.0)))
            .or_insert(deadline);
    }
    items.extend(earliest_by_issuer.into_iter().map(|(issuer, due)| DueItem::Erase { issuer, due }));
}

/// Only a drop holds its database until a stated time.
fn push_disposal(evidence: &DueEvidence, ending: CheckedEnding, items: &mut Vec<DueItem>) {
    let due = match ending.kind() {
        EndingKind::Dropped { retain_until } => retain_until,
        EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => None,
    };
    items.push(DueItem::Dispose { database: evidence.database, due });
}

#[cfg(test)]
mod tests {
    use super::*;

    const DB: Uuid = Uuid::from_u128(1);
    const ANCESTOR: Uuid = Uuid::from_u128(2);

    #[test]
    fn due_items_deduplicates_erases_by_earliest_deadline_and_emits_collect_and_dispose() {
        let items = due_items(&DueEvidence {
            database: DB,
            owed_erases: vec![(DB, Timestamp(50)), (DB, Timestamp(20)), (ANCESTOR, Timestamp(30))],
            collection_pending: true,
            ending: Some(CheckedEnding::dropped(DB, 9, Some(Timestamp(100)))),
            disposal_remaining: true,
        });
        assert_eq!(
            items,
            vec![
                DueItem::Erase { issuer: DB, due: Timestamp(20) },
                DueItem::Erase { issuer: ANCESTOR, due: Timestamp(30) },
                DueItem::Collect { database: DB },
                DueItem::Dispose { database: DB, due: Some(Timestamp(100)) },
            ]
        );
    }

    #[test]
    fn retention_hold_never_defers_erasure_and_applies_only_to_dropped_endings() {
        let items = due_items(&DueEvidence {
            database: DB,
            owed_erases: vec![(DB, Timestamp(50))],
            collection_pending: false,
            ending: Some(CheckedEnding::dropped(DB, 9, Some(Timestamp(1_000)))),
            disposal_remaining: true,
        });
        assert_eq!(
            items,
            vec![
                DueItem::Erase { issuer: DB, due: Timestamp(50) },
                DueItem::Dispose { database: DB, due: Some(Timestamp(1_000)) },
            ]
        );

        for ending in [
            CheckedEnding::lost(DB, 9, Some(ANCESTOR)).unwrap(),
            CheckedEnding::unborn(DB),
            CheckedEnding::unsealed_fork(DB, 0).unwrap(),
        ] {
            let items = due_items(&DueEvidence {
                database: DB,
                owed_erases: vec![(DB, Timestamp(50))],
                collection_pending: false,
                ending: Some(ending),
                disposal_remaining: true,
            });
            assert_eq!(
                items,
                vec![
                    DueItem::Erase { issuer: DB, due: Timestamp(50) },
                    DueItem::Dispose { database: DB, due: None },
                ]
            );
        }
    }
}
