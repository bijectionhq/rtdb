use std::sync::Arc;

use {rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis}, rtdb_budget::kernel::ForkEdge};

use super::{CensusRegisterAt, Cut, Defined, Definitions, FoldMeta, FoldMetaLimits, ForkCap, Head, Map, custody::Custody, lineage::Lineage, retention::Retention};

impl FoldMeta {
    /// Re-identifies a filtered birth image for an unflushed child's declared-loss successor.
    pub(crate) fn rebase_fork_birth(&self, database: [u8; 16]) -> Self {
        let rebase = |basis: Basis| Basis::new(database, basis.position());
        let mut next = self.clone();
        next.head.cut.basis = rebase(self.head.cut.basis);
        next.definitions.tables = self.definitions.tables.iter().map(|(table, history)| {
            let history = history.iter().map(|defined| {
                let mut defined = defined.clone();
                defined.basis = rebase(defined.basis);
                defined.carried.index_since.values_mut().for_each(|since| *since = rebase(*since));
                defined
            }).collect();
            (table.clone(), Arc::new(history))
        }).collect();
        next.custody.groups = self.custody.groups.iter()
            .map(|(group, record)| (*group, Arc::new(record.in_child(database)))).collect();
        next
    }

    /// A fork child's fold metadata at the pinned position `at`, from `parent`'s at the pinned root, as of `cut`: the
    /// parent's cut the child forks at, at or below `at`, or the root itself when `None`.
    ///
    /// The child carries what describes the rows it inherits: (1) table definitions and custody groups as they stood
    /// at the cut's system time, the custody placement high-water mark, the store history floor and last store reading, the
    /// format floor and the history window, and its lineage, so the child joins the parent's fork family.
    /// The placement high-water mark, the store floor and reading and the format floor are not versioned, so the child takes the
    /// root's: each only refuses more than the cut's would have.
    /// It starts fresh with what belongs to the parent's database id or writer epoch: (2) its head, fork edge, store-writer
    /// fences, custody transfers, scoped, Store and log holds, fork pins and its erases' deadlines.
    /// It derives (3) the ancestor and successor cursors from the parent's metadata, with the parent's cursor at the
    /// cut's position so the child applies every notice the parent wrote after the cut, including those inside the root.
    /// The child also inherits the parent's fork caps and adds its own when the cut is below the root.
    pub fn fork_child(
        parent: &FoldMeta, parent_id: [u8; 16], child: [u8; 16], at: u64, cut: Option<Cut>, edge: ForkEdge,
        limits: FoldMetaLimits,
    ) -> Result<Self> {
        let FoldMeta {
            head: Head {
                cut: head, // (2), but its system time is the child's cut's
                witnessed_lo: _, // (2): the child's own log witnesses its own now
            },
            lineage: Lineage {
                id: lineage, // (1)
                edge: _, // (2)
                depth: fork_depth, // (1), one deeper
                succeeds_loss: _, // (2): a loss successor's own forks succeed nothing
                ancestors: _, // (3)
                caps: fork_caps, // (3)
                restores: _, // (2): the parent's restores are positions of the parent's feed
                evicted_restore: _, // (2)
                fork_pins: _, // (2)
                kept_names: _, // (2)
            },
            definitions: Definitions {
                tables: definitions, // (1)
                changed: _, // (2)
            },
            custody: Custody {
                groups: custody, // (1)
                latest_revocation: _, // (2)
                placement_floor, // (1)
            },
            retention: Retention {
                scoped: _, // (2)
                pins: _, // (2)
                window_micros: history_window_micros, // (1)
            },
            admitted, // (1)
            erasure: _, // (2): the parent's erases before the fork are absent from the copy
            source, // (1): its owner stays the parent, so the child runs none of it
            shard_placement: _, // (2): the child is born at one shard (SHARD-v1 §8)
            census, // (1)
            census_registers, // (1)
            filtered_birth_census: _, // (2)
            limits: _, // (2)
            read_masks: _, // (2)
        } = parent;
        let fork_depth = fork_depth.checked_add(1).ok_or_else(fork_depth_overflow)?;
        if head.basis.position() > at {
            return Err(Anomaly::fault("rtdb/fork-past-pin", "The pinned root's fold metadata runs past the pinned position"));
        }
        if let Some(cut) = cut
            && (cut.basis.database_id() != parent_id || cut.basis.position() > at || cut.system_time > head.system_time)
        {
            return Err(Anomaly::incorrect("rtdb/fork-past-root", "A fork's cut must be the parent's, at or below its basis root"));
        }
        // A cut at the root's own head caps nothing.
        let cap = cut.filter(|cut| cut.system_time < head.system_time)
            .map(|cut| ForkCap { at, position: cut.basis.position(), system_time: cut.system_time });
        // A definition's basis only orders it against the child's own bases, which name the child's database id.
        let rebase = |basis: Basis| Basis::new(child, basis.position());
        let definitions = definitions.iter().filter_map(|(table, history)| {
            let history = history.iter().filter(|defined| cap.is_none_or(|cap| defined.set_by(cap.system_time))).map(|defined| {
                let mut defined = Defined { basis: rebase(defined.basis), ..defined.clone() };
                defined.carried.index_since.values_mut().for_each(|since| *since = rebase(*since));
                defined
            }).collect::<Vec<_>>();
            (!history.is_empty()).then(|| (table.clone(), Arc::new(history)))
        }).collect::<Map<_, _>>();
        let custody = custody.iter().filter_map(|(group, record)| {
            let record = match cap {
                Some(cap) => record.in_child_at(child, cap.position, cap.system_time)?,
                None => record.in_child(child),
            };
            Some((*group, Arc::new(record)))
        }).collect::<Map<_, _>>();
        let census_cutoff = cut.map_or(at, |cut| cut.basis.position());
        let mut census_registers: Vec<_> = census_registers.iter()
            .filter(|entry| entry.at <= census_cutoff)
            .cloned()
            .collect();
        if census_registers.is_empty() {
            census_registers.push(CensusRegisterAt {
                at: 0, time: rtdb_value::timestamp::Timestamp::MIN, register: parent.census_register_at(census_cutoff).clone(),
            });
        }
        let active_register = &census_registers.last().expect("nonempty").register;
        let census = if census.aggregate().register() == active_register {
            Arc::clone(census)
        } else {
            Arc::new(crate::census::CensusFold::empty(active_register.clone()))
        };
        let fork_caps = fork_caps.iter().copied().chain(cap).collect::<Vec<_>>();
        let fresh = FoldMeta::new(child).with_edge(edge).with_ancestors(parent_id, at, parent).with_limits(limits);
        let meta = FoldMeta {
            lineage: Lineage { id: *lineage, depth: fork_depth, caps: fork_caps, ..fresh.lineage.clone() },
            definitions: Definitions { tables: definitions, changed: None },
            custody: Custody { groups: custody, placement_floor: *placement_floor, ..Custody::default() },
            admitted: admitted.clone(),
            retention: Retention { window_micros: *history_window_micros, ..Retention::default() },
            source: source.fork_for_child(),
            census,
            census_registers: Arc::new(census_registers),
            ..fresh
        };
        meta.advance(Cut { basis: Basis::new(child, at), system_time: head.system_time })
    }
}

pub fn fork_depth_overflow() -> Anomaly {
    Anomaly::fault("rtdb/fork-depth", "Fork depth exceeds its encoded range")
}

#[cfg(test)]
mod tests {
    use {
        rtdb_value::{id::{EntityId, TableRef}, time::Interval, timestamp::Timestamp, coord::Version},
        rtdb_budget::kernel::{Cut as KernelCut, DatabaseId, LineageId},
    };

    use super::*;
    use crate::meta::fold_meta::ForkCap;
    use crate::meta::fold_meta::{Addresses, BranchTable, CustodyGroupAt, CustodyTarget, FoldMetaEffect, PlacedOccurrence};

    const PARENT: [u8; 16] = [1; 16];
    const CHILD: [u8; 16] = [2; 16];
    const PLACEMENT: [u8; 16] = [4; 16];

    fn timed(position: u64, time: i64) -> Cut {
        Cut { basis: Basis::new(PARENT, position), system_time: Timestamp(time) }
    }

    fn lineage(at: u64) -> ForkEdge {
        ForkEdge { predecessor: KernelCut { database_id: DatabaseId([1; 32]), through: Version(at) }, evidence: [7; 32] }
    }

    fn parent() -> Result<FoldMeta> {
        let table = TableRef::new("public", "docs");
        let secrets = TableRef::new("public", "secrets");
        let catalog = crate::table_catalog::TableCatalog::default().with_entries_for([secrets.clone()])?;
        let key = rtdb_testkit::keys::lineage_keys();
        let inventory = crate::catalog::roots::host_inventory();
        let admission = rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory)?.unwrap();
        FoldMeta::new(PARENT).advance(timed(1, 100))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { generation: 1, ..BranchTable::default() } })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [6; 16] })?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group: [5; 16], occurrence: PlacedOccurrence {
                placement_id: PLACEMENT, target: CustodyTarget { table: secrets, id: EntityId::Integer(1), valid: Interval::ALL },
                written: Basis::new(PARENT, 1), written_at: Timestamp(100), receipt_key: Vec::new(), ordinal: 0, carrier_sha256: [1; 32], envelope_sha256: [2; 32],
                reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &Addresses::new(&catalog, &key))?
            .advance(timed(2, 200))?
            .apply(FoldMetaEffect::Define { table, definition: BranchTable { generation: 2, ..BranchTable::default() } })?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: [6; 16] })?
            .apply(FoldMetaEffect::SetHistoryWindow { micros: 5 })?
            .apply(FoldMetaEffect::ForkPinned { child: [9; 16], pin: rtdb_history::lineage::fork_pins::PinnedRoot { at: 1, root: [3; 32] } })?
            .admit_schemas(admission, &inventory)?
            .advance(timed(3, 300))
    }

    #[test]
    fn a_fork_child_holds_its_parents_source_cursor_and_runs_no_source() -> Result<()> {
        use rtdb_source_state::{
            CredentialRef, Cursor, DecodeEnvironment, Frontier, Lane, LaneCursor, MapperSpec,
            Mark, RefusalPolicy, SourceBinding, SourceKindId, UpstreamId,
        };
        let upstream = UpstreamId::kafka("cluster-a", "orders")?;
        let cursor = Cursor::new(
            upstream.clone(),
            [(Lane::Partition(0), LaneCursor::Through(Mark::kafka_offset(7)?))]
                .into_iter()
                .collect(),
        );
        let parent = parent()?.apply(FoldMetaEffect::BindSource {
            owner: PARENT,
            kind: SourceKindId::Kafka,
            settings: Vec::new(),
            credential: CredentialRef::new("lineage/source/1")?,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            cursor: Some(cursor.clone()),
            frontier: Some(Frontier::new(upstream.clone(), Default::default())),
            upstream: Some(upstream),
            from_start: false,
        })?;
        assert!(parent.running_source().is_some());
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
        assert_eq!(child.source().cursor(), Some(&cursor));
        assert!(matches!(child.source().binding(), Some(SourceBinding::Inherited { owner, .. }) if *owner == PARENT));
        assert!(child.running_source().is_none(), "the parent owns the binding");
        assert!(child.source().pending_releases().is_empty());
        assert_eq!(
            child.apply(FoldMetaEffect::AdvanceSource {
                bound_at: 0,
                end: cursor,
                frontier_fixed: None,
                reinstated: Vec::new(),
            }).unwrap_err().code,
            "rtdb/source-not-running"
        );
        Ok(())
    }

    #[test]
    fn a_fork_child_carries_the_parents_definitions_custody_floors_and_window_and_starts_its_own_writer_epoch_fresh() -> Result<()> {
        let parent = parent()?;
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
        let table = TableRef::new("public", "docs");

        assert_eq!(child.head(), Cut { basis: Basis::new(CHILD, 3), system_time: Timestamp(300) });
        assert_eq!(child.definitions().definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1),
            "a read before the fork resolves the definition the parent had then");
        assert_eq!(child.table(&table).map(|definition| definition.generation), Some(2));
        assert_eq!(child.definitions().definition(&table, Basis::new(CHILD, 1)).map(|definition| definition.generation), Some(1));
        assert_eq!(child.definitions().defined_at(&table), Some(Basis::new(CHILD, 2)));
        assert_eq!(child.custody().group_at([5; 16], Timestamp(300)), Some(CustodyGroupAt::Live));
        assert_eq!(child.custody().group_at([6; 16], Timestamp(300)), Some(CustodyGroupAt::Revoked(Basis::new(CHILD, 2))));
        assert_eq!(child.custody().group_at([6; 16], Timestamp(150)), Some(CustodyGroupAt::Live));
        assert_eq!(child.custody().revocations().collect::<Vec<_>>(), [([6; 16], Basis::new(CHILD, 2))]);
        assert_eq!(child.admitted_schemas(), parent.admitted_schemas());
        assert_eq!(child.retention().history_window(), std::time::Duration::from_micros(5));
        assert_eq!(child.lineage().edge(), Some(lineage(3)));
        assert_eq!(child.lineage().id(), LineageId(PARENT), "a fork child joins its parent's fork family");
        assert_eq!(child.lineage().ancestors(), [rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 3 }]);

        let placed = child.custody_placement_at([5; 16], PLACEMENT, child.head().basis)?.and_then(|entry| entry.occurrence);
        assert_eq!(placed.map(|occurrence| occurrence.written), Some(Basis::new(PARENT, 1)),
            "an inherited placement keeps the basis its protected row names, and the child's cut reaches it");
        assert_eq!(child.custody_inventory([5; 16]).map(|inventory| inventory.placements), Some(1));

        assert_eq!(child.lineage.fork_pins.fork_pins().count(), 0);
        assert_eq!(child.custody().latest_revocation(), None);
        assert_eq!(child.definitions().changed_catalog(), None);
        Ok(())
    }

    #[test]
    fn a_fork_child_keys_inherited_custody_by_its_origin_and_its_own_by_itself() -> Result<()> {
        let parent = parent()?;
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?
            .advance(Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [7; 16] })?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })?;
        assert_eq!(child.custody().origin([5; 16]), Some(PARENT));
        assert_eq!(child.custody().origin([7; 16]), Some(CHILD));
        assert_eq!(child.revoked_inherited_custody().collect::<Vec<_>>(), [[5; 16], [6; 16]]);
        assert_eq!(parent.custody().group_at([5; 16], Timestamp(300)), Some(CustodyGroupAt::Live), "the parent's fold is its own");
        Ok(())
    }

    #[test]
    fn materialization_closes_the_active_edge_and_a_later_fork_starts_from_depth_one() -> Result<()> {
        let mut meta = parent()?;
        for depth in 1..=12 {
            meta = FoldMeta::fork_child(&meta, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
            assert_eq!(meta.lineage().fork_depth(), depth);
        }
        let partial = meta.apply(FoldMetaEffect::ForkMaterialized { at: 2 })?;
        assert_eq!(partial.lineage().fork_depth(), 12);
        let rerooted = meta.apply(FoldMetaEffect::ForkMaterialized { at: 3 })?;
        assert_eq!(rerooted.lineage().fork_depth(), 0);
        assert_eq!(rerooted.lineage().edge(), None);
        assert_eq!(rerooted.lineage().birth_edge(), Some(lineage(3)));
        let fork = FoldMeta::fork_child(&rerooted, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
        assert_eq!(fork.lineage().fork_depth(), 1);
        Ok(())
    }

    #[test]
    fn a_pinned_root_whose_fold_runs_past_the_pin_is_refused() -> Result<()> {
        let refused = FoldMeta::fork_child(&parent()?, PARENT, CHILD, 2, None, lineage(2), FoldMetaLimits::default()).unwrap_err();
        assert_eq!(refused.code, "rtdb/fork-past-pin");
        Ok(())
    }

    #[test]
    fn a_fork_at_a_cut_below_its_root_takes_definitions_and_custody_as_of_the_cut_and_caps_what_it_inherits() -> Result<()> {
        let parent = parent()?;
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), FoldMetaLimits::default())?;
        let table = TableRef::new("public", "docs");

        assert_eq!(child.head(), Cut { basis: Basis::new(CHILD, 3), system_time: Timestamp(300) }, "the child continues from the root");
        assert_eq!(child.table(&table).map(|definition| definition.generation), Some(1), "a DDL after the cut does not reach the child");
        assert_eq!(child.custody().group_at([6; 16], Timestamp(300)), Some(CustodyGroupAt::Live), "a revocation after the cut does not either");
        assert_eq!(child.lineage().fork_caps(), [ForkCap { at: 3, position: 1, system_time: Timestamp(150) }]);
        assert_eq!(child.lineage().inherited_cap(Version(3)), Some(Timestamp(150)), "a file the root holds is capped at the cut");
        assert_eq!(child.lineage().inherited_cap(Version(4)), None, "a file the child admits is its own");
        assert_eq!(child.lineage().ancestors(), [rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 3 }]);
        assert_eq!(child.retention().history_window(), parent.retention().history_window());
        let materialized = child.materialized_through(3);
        assert_eq!(materialized.lineage().fork_caps(), []);
        assert_eq!(materialized.lineage().fork_depth(), 0, "materializing through the birth edge resets fork depth to zero");
        assert_eq!(materialized.lineage().edge(), None);
        assert_eq!(materialized.lineage().birth_edge(), Some(lineage(3)));
        Ok(())
    }

    /// A parent whose group `[5; 16]` gets its original placement at position 2, after the cut at position 1.
    fn placed_after_the_cut() -> Result<FoldMeta> {
        let secrets = TableRef::new("public", "secrets");
        let catalog = crate::table_catalog::TableCatalog::default().with_entries_for([secrets.clone()])?;
        let key = rtdb_testkit::keys::lineage_keys();
        FoldMeta::new(PARENT).advance(timed(1, 100))?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })?
            .advance(timed(2, 200))?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group: [5; 16], occurrence: PlacedOccurrence {
                placement_id: PLACEMENT, target: CustodyTarget { table: secrets, id: EntityId::Integer(1), valid: Interval::ALL },
                written: Basis::new(PARENT, 2), written_at: Timestamp(200), receipt_key: Vec::new(), ordinal: 0, carrier_sha256: [1; 32], envelope_sha256: [2; 32],
                reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &Addresses::new(&catalog, &key))?
            .advance(timed(3, 300))
    }

    #[test]
    fn a_fork_at_a_cut_below_its_root_holds_only_the_custody_placements_made_by_the_cut() -> Result<()> {
        let parent = placed_after_the_cut()?;
        assert_eq!(parent.custody_inventory([5; 16]).map(|inventory| inventory.placements), Some(1));
        let child = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), FoldMetaLimits::default())?;
        assert_eq!(child.custody().placements(child.head().basis).count(), 0, "the placement after the cut is invisible to the child");
        assert_eq!(child.custody_inventory([5; 16]).map(|inventory| inventory.placements), Some(0));
        let whole = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
        assert_eq!(whole.custody().placements(whole.head().basis).count(), 1, "a fork at its root holds every placement");
        Ok(())
    }

    #[test]
    fn a_restore_to_a_cut_holds_only_the_custody_placements_made_by_the_cut() -> Result<()> {
        let restore = crate::meta::fold_meta::Restore { position: 1, cap: Timestamp(150), at: 4, through: 3, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let restored = placed_after_the_cut()?.restored(restore)?;
        assert_eq!(restored.custody().placements(restored.head().basis).count(), 0);
        Ok(())
    }

    #[test]
    fn a_fork_at_the_roots_own_head_caps_nothing() -> Result<()> {
        let child = FoldMeta::fork_child(&parent()?, PARENT, CHILD, 3, Some(timed(3, 300)), lineage(3), FoldMetaLimits::default())?;
        assert_eq!(child.lineage().fork_caps(), []);
        Ok(())
    }


    #[test]
    fn a_cut_above_the_root_or_of_another_database_id_is_refused() -> Result<()> {
        let parent = parent()?;
        for cut in [timed(4, 300), Cut { basis: Basis::new(CHILD, 1), system_time: Timestamp(100) }, timed(2, 301)] {
            let refused = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, Some(cut), lineage(3), FoldMetaLimits::default()).unwrap_err();
            assert_eq!(refused.code, "rtdb/fork-past-root");
        }
        Ok(())
    }

    #[test]
    fn a_fork_child_inherits_the_census_register_in_force_at_its_fork_cut() -> Result<()> {
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }])?;
        let parent = FoldMeta::new(PARENT)
            .with_census_register(r1.clone())
            .advance(timed(1, 100))?
            .with_edited_census(2, Timestamp::MIN, crate::census::CensusFold::empty(r2.clone()))
            .advance(timed(3, 300))?;

        let at_head = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), FoldMetaLimits::default())?;
        assert_eq!(at_head.census_register(), &r2);
        assert_eq!(at_head.census_register_at(1), &r1);
        assert_eq!(at_head.census_register_at(2), &r2);

        let before_edit = FoldMeta::fork_child(&parent, PARENT, CHILD, 3, Some(timed(1, 100)), lineage(3), FoldMetaLimits::default())?;
        assert_eq!(before_edit.census_register(), &r1);
        assert_eq!(before_edit.census_register().digest(), r1.digest());
        assert_eq!(before_edit.census_register_at(1), &r1);
        Ok(())
    }

    #[test]
    fn a_grandchild_of_a_capped_child_keeps_the_childs_cap_beside_its_own() -> Result<()> {
        const GRANDCHILD: [u8; 16] = [3; 16];
        let child = FoldMeta::fork_child(&parent()?, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), FoldMetaLimits::default())?
            .advance(Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) })?
            .advance(Cut { basis: Basis::new(CHILD, 5), system_time: Timestamp(500) })?;
        let cut = Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) };
        let grandchild = FoldMeta::fork_child(&child, CHILD, GRANDCHILD, 5, Some(cut), lineage(5), FoldMetaLimits::default())?;
        assert_eq!(grandchild.lineage().fork_caps(), [
            ForkCap { at: 3, position: 1, system_time: Timestamp(150) }, ForkCap { at: 5, position: 4, system_time: Timestamp(400) },
        ]);
        assert_eq!(grandchild.lineage().inherited_cap(Version(2)), Some(Timestamp(150)), "a file from the grandparent keeps the lower cap");
        assert_eq!(grandchild.lineage().inherited_cap(Version(4)), Some(Timestamp(400)), "a file the child admitted takes the grandchild's");
        assert_eq!(grandchild.lineage().inherited_cap(Version(6)), None);
        assert_eq!(grandchild.lineage().id(), LineageId(PARENT), "every generation of forks shares the founder's lineage");
        assert_eq!(grandchild.lineage().ancestors(), [
            rtdb_fold_core::ancestry::Ancestor { database_id: CHILD, forked_at: 5 },
            rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 3 },
        ]);
        Ok(())
    }
}
