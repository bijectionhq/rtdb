//! Project the collection ledger evidence into the duties of a committed head.

use rtdb_fold_contract::obligations::{DeriveInput, Disposition, derive};
use rtdb_history::attachment::due::DueSet;

/// Derives a [`DueSet`] by invoking Pass D's pure [`rtdb_reclaim::due_items`] directly and
/// projecting its `DueItem::{Erase, Collect, Dispose}` items into Pass C's [`derive`] (Pass D §2, N6).
pub fn derive_from_reclaim(
    evidence: &rtdb_reclaim::DueEvidence,
    extra: &DeriveInput,
    disposition: Disposition,
) -> DueSet {
    let mut input = extra.clone();
    for item in rtdb_reclaim::due_items(evidence) {
        match item {
            rtdb_reclaim::DueItem::Erase { due, .. } => {
                input.owe_erase(due.0);
            }
            rtdb_reclaim::DueItem::Collect { .. } => {
                input.needs_collect = true;
            }
            rtdb_reclaim::DueItem::Dispose { due, .. } => {
                input.owe_disposal(due.map(|time| time.0));
            }
        }
    }
    derive(&input, disposition)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_contract::obligations::EndDisposition;
    use rtdb_history::attachment::due::{DueKey, DuePurpose};
    use uuid::Uuid;

    #[test]
    fn derive_from_reclaim_projects_erase_collect_and_dispose_items() {
        use rtdb_reclaim::{CheckedEnding, DueEvidence};
        use rtdb_value::timestamp::Timestamp;

        let db = Uuid::from_u128(10);
        let ancestor = Uuid::from_u128(11);
        let evidence = DueEvidence {
            database: db,
            owed_erases: vec![(db, Timestamp(500)), (ancestor, Timestamp(200))],
            collection_pending: true,
            ending: Some(CheckedEnding::dropped(db, 9, Some(Timestamp(900)))),
            disposal_remaining: true,
        };

        let serving = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Serving).by_key();
        assert_eq!(serving.get(&DueKey::Erase), Some(&DuePurpose::Erase { due_at_micros: Some(200) }));
        assert_eq!(serving.get(&DueKey::Collect), Some(&DuePurpose::Collect { due_at_micros: None }));
        assert!(!serving.contains_key(&DueKey::Dispose));

        let dropped = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Ended(EndDisposition::Dropped)).by_key();
        assert_eq!(dropped.get(&DueKey::Dispose), Some(&DuePurpose::Dispose { at_micros: 900 }));
        assert!(!dropped.contains_key(&DueKey::Erase));
    }
}
