use std::sync::Arc;

use rtdb_types::{Anomaly, Result, kernel::Lineage, rtdb_v1::Basis};

use super::{Cut, Defined, FoldMeta, FoldMetaLimits, Map};

impl FoldMeta {
    /// A fork child's fold metadata at the pinned position `at`, from `parent`'s at the pinned root.
    ///
    /// The child carries what describes the rows it inherits: (1) table definitions, custody groups and their placements,
    /// the store history floor and last store reading, the format floor and the history window.
    /// It starts fresh with what belongs to the parent's incarnation or tenure: (2) its head, lineage, store-writer
    /// fences, custody transfers, scoped and Store holds, attached databases, grants, fork pins and its erases' deadlines.
    /// It derives (3) its ancestors from the parent's.
    pub fn fork_child(
        parent: &FoldMeta, parent_id: [u8; 16], child: [u8; 16], at: u64, lineage: Lineage, limits: FoldMetaLimits,
    ) -> Result<Self> {
        let FoldMeta {
            head, // (2), but its system time is the child's cut's
            lineage: _, // (2)
            store_history_floor, // (1)
            last_store_reading, // (1)
            store_writer_fences: _, // (2)
            definitions, // (1)
            custody, // (1)
            custody_transfers: _, // (2)
            inherited_custody: _, // (2)
            latest_custody_revocation: _, // (2)
            used_custody_placements, // (1)
            scoped_holds: _, // (2)
            store_holds: _, // (2)
            attached: _, // (2)
            format_floor, // (1)
            grants: _, // (2)
            history_window_micros, // (1)
            ancestors: _, // (3)
            fork_pins: _, // (2)
            erase_by: _, // (2): the parent's erases before the fork are absent from the copy
            erasures_closed_through: _, // (2)
            changed_catalog: _, // (2)
            limits: _, // (2)
        } = parent;
        if head.basis.position() > at {
            return Err(Anomaly::fault("rtdb/fork-past-pin", "The pinned root's fold metadata runs past the pinned position"));
        }
        // A definition's basis only orders it against the child's own bases, which name the child's incarnation.
        let rebase = |basis: Basis| Basis::new(child, basis.position());
        let definitions = definitions.iter().map(|(table, history)| {
            let history = history.iter().map(|defined| {
                let mut defined = Defined { basis: rebase(defined.basis), ..defined.clone() };
                defined.carried.index_since.values_mut().for_each(|since| *since = rebase(*since));
                defined
            }).collect::<Vec<_>>();
            (table.clone(), Arc::new(history))
        }).collect::<Map<_, _>>();
        let custody = custody.iter().map(|(group, record)| (*group, Arc::new(record.in_child(child)))).collect::<Map<_, _>>();
        let fresh = FoldMeta::new(child).with_lineage(lineage).with_ancestors(parent_id, at, parent).with_limits(limits);
        let meta = FoldMeta {
            store_history_floor: *store_history_floor,
            last_store_reading: *last_store_reading,
            definitions,
            custody,
            used_custody_placements: used_custody_placements.clone(),
            format_floor: fresh.format_floor.max(*format_floor),
            history_window_micros: *history_window_micros,
            ..fresh
        };
        meta.advance(Cut { basis: Basis::new(child, at), system_time: head.system_time })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::{
        EntityId, Interval, TableRef, Timestamp,
        kernel::{Cut as KernelCut, Incarnation, Pos},
    };

    use super::*;
    use crate::fold_meta::{BranchTable, CustodyGroupAt, CustodyOccurrence, CustodyTarget, FoldMetaEffect};

    const PARENT: [u8; 16] = [1; 16];
    const CHILD: [u8; 16] = [2; 16];
    const PLACEMENT: [u8; 16] = [4; 16];

    fn timed(position: u64, time: i64) -> Cut {
        Cut { basis: Basis::new(PARENT, position), system_time: Timestamp(time) }
    }

    fn lineage(at: u64) -> Lineage {
        Lineage { predecessor: KernelCut { incarnation: Incarnation([1; 32]), through: Pos(at) }, evidence: [7; 32] }
    }

    fn parent() -> Result<FoldMeta> {
        let table = TableRef::new("public", "docs");
        FoldMeta::new(PARENT).advance(timed(1, 100))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { generation: 1, ..BranchTable::default() } })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [6; 16] })?
            .apply(FoldMetaEffect::ActivateCustodyOccurrence { group: [5; 16], occurrence: CustodyOccurrence {
                placement_id: PLACEMENT, target: CustodyTarget { table: TableRef::new("public", "secrets"), id: EntityId::Integer(1), valid: Interval::ALL },
                written: Basis::new(PARENT, 1), receipt_key: Vec::new(), ordinal: 0, carrier_sha256: [1; 32], envelope_sha256: [2; 32],
                reservation: None, link_sha256: None,
            } })?
            .advance(timed(2, 200))?
            .apply(FoldMetaEffect::Define { table, definition: BranchTable { generation: 2, ..BranchTable::default() } })?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: [6; 16] })?
            .apply(FoldMetaEffect::ReclaimStoreHistory { keep_from: 2 })?
            .apply(FoldMetaEffect::SetHistoryWindow { micros: 5 })?
            .apply(FoldMetaEffect::ForkPinned { child: [9; 16], pin: crate::fold_meta::PinnedRoot { at: 1, root: [3; 32] } })?
            .record_store_reading(Timestamp(150))?
            .raise_format_floor(3)
            .advance(timed(3, 300))
    }

    #[test]
    fn a_fork_child_carries_the_parents_definitions_custody_floors_and_window_and_starts_its_own_tenure_fresh() -> Result<()> {
        let parent = parent()?;
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, lineage(3), FoldMetaLimits::default())?;
        let table = TableRef::new("public", "docs");

        assert_eq!(child.head(), Cut { basis: Basis::new(CHILD, 3), system_time: Timestamp(300) });
        assert_eq!(child.definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1),
            "a read before the fork resolves the definition the parent had then");
        assert_eq!(child.table(&table).map(|definition| definition.generation), Some(2));
        assert_eq!(child.definition(&table, Basis::new(CHILD, 1)).map(|definition| definition.generation), Some(1));
        assert_eq!(child.defined_at(&table), Some(Basis::new(CHILD, 2)));
        assert_eq!(child.custody_group_at([5; 16], Timestamp(300)), Some(CustodyGroupAt::Live));
        assert_eq!(child.custody_group_at([6; 16], Timestamp(300)), Some(CustodyGroupAt::Revoked(Basis::new(CHILD, 2))));
        assert_eq!(child.custody_group_at([6; 16], Timestamp(150)), Some(CustodyGroupAt::Live));
        assert_eq!(child.custody_revocations().collect::<Vec<_>>(), [([6; 16], Basis::new(CHILD, 2))]);
        assert_eq!(child.store_history_floor(), parent.store_history_floor());
        assert_eq!(child.last_store_reading(), parent.last_store_reading());
        assert_eq!(child.format_floor(), 3);
        assert_eq!(child.history_window(), std::time::Duration::from_micros(5));
        assert_eq!(child.lineage(), Some(lineage(3)));
        assert_eq!(child.ancestors(), [crate::fold_meta::Ancestor { incarnation: PARENT, forked_at: 3, applied: 3 }]);

        let placed = child.custody_placement_at([5; 16], PLACEMENT, child.head().basis)?.and_then(|entry| entry.occurrence);
        assert_eq!(placed.map(|occurrence| occurrence.written), Some(Basis::new(PARENT, 1)),
            "an inherited placement keeps the basis its protected row names, and the child's cut reaches it");
        assert_eq!(child.custody_inventory([5; 16]).map(|inventory| inventory.placements), Some(1));

        assert_eq!(child.fork_pins().count(), 0);
        assert_eq!(child.latest_custody_revocation(), None);
        assert!(!child.has_store_writer_fence());
        assert_eq!(child.attached_databases().count(), 0);
        assert_eq!(child.changed_catalog(), None);
        Ok(())
    }

    #[test]
    fn a_fork_child_keys_inherited_custody_by_its_origin_and_its_own_by_itself() -> Result<()> {
        let parent = parent()?;
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, lineage(3), FoldMetaLimits::default())?
            .advance(Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [7; 16] })?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })?;
        assert_eq!(child.custody_origin([5; 16]), Some(PARENT));
        assert_eq!(child.custody_origin([7; 16]), Some(CHILD));
        assert_eq!(child.revoked_inherited_custody().collect::<Vec<_>>(), [[5; 16], [6; 16]]);
        assert_eq!(parent.custody_group_at([5; 16], Timestamp(300)), Some(CustodyGroupAt::Live), "the parent's fold is its own");
        Ok(())
    }

    #[test]
    fn a_pinned_root_whose_fold_runs_past_the_pin_is_refused() -> Result<()> {
        let refused = FoldMeta::fork_child(&parent()?, PARENT, CHILD, 2, lineage(2), FoldMetaLimits::default()).unwrap_err();
        assert_eq!(refused.code, "rtdb/fork-past-pin");
        Ok(())
    }
}
