//! An external source's binding, frontier, cursor, and lease bookkeeping folded with the database
//! (`dev/doc/source.allium`, Pass F §2, X7, X12).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_source_state::{
    CredentialRef, Cursor, DecodeEnvironment, EraseRef, Frontier, FrontierFixed, HaltedReason, MapperSpec,
    OwnedBinding, PendingRelease, Position, RefusalPolicy, SourceBinding, SourceFoldContext,
    Reinstated, SourceKindId, SourcePhase, SourceRegister, SourceSection, UpstreamId, register::not_owner,
};
use rtdb_value::{
    error::Result,
    id::{Iid, TableRef},
};

use rtdb_value::coord::TimedCut as Cut;

use crate::meta::FoldMeta;

/// The external source state folded alongside a database's metadata, backed by Pass F's
/// [`SourceRegister`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Source {
    pub(crate) register: SourceRegister,
}

/// The host source register of a database head (Pass B §3.4, Pass F X7): it folds F's source sections at the entry's
/// cut, and snapshots as F's register.
impl rtdb_history::Register<super::IndexHead> for Source {
    const FAMILIES: &'static [&'static str] = <SourceRegister as rtdb_history::Register<SourceFoldContext>>::FAMILIES;
    const SNAPSHOT: &'static str = <SourceRegister as rtdb_history::Register<SourceFoldContext>>::SNAPSHOT;

    fn fold(&self, section: &rtdb_history::Section, index: &super::IndexHead) -> Result<Self> {
        Ok(Self { register: <SourceRegister as rtdb_history::Register<SourceFoldContext>>::fold(&self.register, section, &context(index))? })
    }

    fn snapshot(&self, index: &super::IndexHead) -> Result<rtdb_history::Section> {
        <SourceRegister as rtdb_history::Register<SourceFoldContext>>::snapshot(&self.register, &context(index))
    }

    fn restore(snapshot: &rtdb_history::Section, index: &super::IndexHead) -> Result<Self> {
        Ok(Self { register: <SourceRegister as rtdb_history::Register<SourceFoldContext>>::restore(snapshot, &context(index))? })
    }
}

fn context(index: &super::IndexHead) -> SourceFoldContext {
    let cut = index.cut().basis;
    SourceFoldContext { database_id: cut.database.0, record_position: cut.version.0 }
}

impl FoldMeta {
    pub fn source_binding(&self) -> Option<&SourceBinding> {
        self.source().binding()
    }

    /// The source this database runs, if it holds an owned running binding.
    pub fn running_source(&self) -> Option<&OwnedBinding> {
        self.source().running(self.head.index.cut.basis.database_id())
    }

    /// Full passive source register for due derivation (`DueInput`) and diagnostics.
    pub fn source_register(&self) -> &SourceRegister {
        self.source().register()
    }
}

impl Source {
    pub fn register(&self) -> &SourceRegister {
        &self.register
    }

    pub fn binding(&self) -> Option<&SourceBinding> {
        self.register.binding.as_ref()
    }

    pub fn cursor(&self) -> Option<&Cursor> {
        self.register.cursor.as_ref()
    }

    pub fn frontier(&self) -> Option<&Frontier> {
        match self.register.binding.as_ref()? {
            SourceBinding::Owned(owned) => owned.frontier.as_ref(),
            SourceBinding::Inherited { frontier, .. } => frontier.as_ref(),
        }
    }

    /// Which read of upstream the row at `position` belongs to, derived exclusively from the
    /// folded [`Frontier`] (Pass F §2, D2, M5 — never reads `Mark::tier`).
    pub fn phase(&self, position: &Position) -> Result<SourcePhase> {
        match self.frontier() {
            Some(frontier) => frontier.phase(position),
            None => Ok(SourcePhase::Snapshot),
        }
    }

    /// The erases a stream-phase put of `iid` in `table` was ingested after, which no longer
    /// filter a snapshot's read of it.
    pub fn reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>> {
        self.register.reinstated_for(table, iid)
    }

    /// The furthest any binding of `upstream` read in this lineage.
    pub fn replay_below(&self, upstream: &UpstreamId) -> Option<&Cursor> {
        self.register.replay_below_for(upstream)
    }

    pub fn pending_releases(&self) -> &BTreeMap<u64, PendingRelease> {
        &self.register.pending_releases
    }

    pub fn final_lease_release(&self) -> Option<PendingRelease> {
        self.register.final_lease_release()
    }

    /// Fork-child projection: maps owned bindings to [`SourceBinding::Inherited`], clears
    /// `pending_releases`, and resets `lease_generation_high_water` to 0 (M24, X7-k).
    pub(crate) fn fork_for_child(&self) -> Self {
        Self {
            register: self.register.fork_for_child(),
        }
    }

    /// In-place restore rewind: marks an owned binding `Rewound` without touching leases or
    /// `replay_below`.
    pub(crate) fn rewind(&self, own: [u8; 16], at: u64) -> Result<Self> {
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: at,
        };
        Ok(Self {
            register: self.register.apply_section(&SourceSection::Rewind, ctx)?,
        })
    }

    pub fn running(&self, own: [u8; 16]) -> Option<&OwnedBinding> {
        self.register.running_binding(own)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn bind(
        &mut self,
        owner: [u8; 16],
        kind: SourceKindId,
        settings: Vec<u8>,
        credential: CredentialRef,
        decode_env: DecodeEnvironment,
        mapper: MapperSpec,
        refusal_policy: RefusalPolicy,
        cursor: Option<Cursor>,
        frontier: Option<Frontier>,
        upstream: Option<UpstreamId>,
        from_start: bool,
        head: Cut,
    ) -> Result<()> {
        let own = head.basis.database_id();
        if owner != own {
            return Err(not_owner());
        }
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: head.basis.position(),
        };
        self.register = self.register.apply_section(
            &SourceSection::Bind {
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier,
                upstream,
                from_start,
            },
            ctx,
        )?;
        Ok(())
    }

    pub(crate) fn unbind(&mut self, own: [u8; 16], at: u64) -> Result<()> {
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: at,
        };
        self.register = self.register.apply_section(&SourceSection::Unbind, ctx)?;
        Ok(())
    }

    pub(crate) fn advance(
        &mut self,
        own: [u8; 16],
        at: u64,
        bound_at: u64,
        end: Cursor,
        frontier_fixed: Option<FrontierFixed>,
        reinstated: Vec<Reinstated>,
    ) -> Result<()> {
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: at,
        };
        self.register = self.register.apply_section(
            &SourceSection::Advance {
                bound_at,
                end,
                frontier_fixed,
                reinstated,
            },
            ctx,
        )?;
        Ok(())
    }

    pub(crate) fn halt(&mut self, own: [u8; 16], at: u64, bound_at: u64, reason: HaltedReason) -> Result<()> {
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: at,
        };
        self.register = self
            .register
            .apply_section(&SourceSection::Halt { bound_at, reason }, ctx)?;
        Ok(())
    }

    pub(crate) fn lease_released(&mut self, own: [u8; 16], at: u64, generation: u64) -> Result<()> {
        let ctx = SourceFoldContext {
            database_id: own,
            record_position: at,
        };
        self.register = self
            .register
            .apply_section(&SourceSection::LeaseReleased { generation }, ctx)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{Lane, LaneCursor, LaneFrontier, Mark};
    use rtdb_value::{
        coord::{Cut as Basis, TimedCut as Cut},
        id::{Iid, TableRef},
        timestamp::Timestamp,
    };

    use super::*;
    use crate::meta::FoldMetaEffect;

    const ID: [u8; 16] = [7; 16];

    fn kafka_upstream() -> UpstreamId {
        UpstreamId::kafka("cluster-a", "orders").unwrap()
    }

    fn bind_effect(owner: [u8; 16], cursor: Option<Cursor>, frontier: Option<Frontier>, from_start: bool) -> FoldMetaEffect {
        let upstream = cursor.as_ref().map(|c| c.upstream.clone()).or_else(|| frontier.as_ref().map(|f| f.upstream.clone()));
        FoldMetaEffect::BindSource {
            owner,
            kind: SourceKindId::Kafka,
            settings: vec![1, 2],
            credential: CredentialRef::new("lineage/07/source/1").unwrap(),
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            cursor,
            frontier,
            upstream,
            from_start,
        }
    }

    fn partitions(entries: &[(i32, i64)]) -> Cursor {
        let lanes = entries
            .iter()
            .map(|(p, off)| (Lane::Partition(*p), LaneCursor::Through(Mark::kafka_offset(*off).unwrap())))
            .collect();
        Cursor::new(kafka_upstream(), lanes)
    }

    fn empty_frontier() -> Frontier {
        Frontier::new(kafka_upstream(), BTreeMap::new())
    }

    fn meta() -> FoldMeta {
        FoldMeta::new(ID)
            .advance(Cut {
                basis: Basis::new(ID, 1),
                system_time: Timestamp(1),
            })
            .unwrap()
    }

    #[test]
    fn the_owner_binds_once_and_advances_its_cursor() -> Result<()> {
        let ff = FrontierFixed::new(kafka_upstream(), empty_frontier())?;
        let bound = meta().apply(bind_effect(ID, None, None, true))?;
        assert!(bound.running_source().is_some());
        let bound_at = bound.running_source().unwrap().bound_at;
        assert_eq!(bound_at, 1, "the fold stamps the binding with the record that bound it");
        let advanced = bound
            .apply(FoldMetaEffect::AdvanceSource {
                bound_at,
                end: partitions(&[(0, 5)]),
                frontier_fixed: Some(ff),
                reinstated: Vec::new(),
            })?
            .apply(FoldMetaEffect::AdvanceSource {
                bound_at,
                end: partitions(&[(0, 2)]),
                frontier_fixed: None,
                reinstated: Vec::new(),
            })?;
        assert_eq!(advanced.source().cursor(), Some(&partitions(&[(0, 5)])));
        Ok(())
    }

    #[test]
    fn a_rebind_below_what_was_read_replays_below_the_furthest_cursor_any_binding_reached() -> Result<()> {
        let ff = FrontierFixed::new(kafka_upstream(), empty_frontier())?;
        let bound = meta().apply(bind_effect(ID, None, None, true))?;
        assert_eq!(bound.source().replay_below(&kafka_upstream()), None);
        let bound_at = bound.running_source().unwrap().bound_at;
        let read = bound.apply(FoldMetaEffect::AdvanceSource {
            bound_at,
            end: partitions(&[(0, 9), (1, 4)]),
            frontier_fixed: Some(ff),
            reinstated: Vec::new(),
        })?;
        let rewound = read.source().rewind(ID, 2)?;
        let mut stopped = read.clone();
        stopped.head.rest.0 = rewound;
        let rebound = stopped.apply(bind_effect(
            ID,
            Some(partitions(&[(0, 2)])),
            Some(empty_frontier()),
            false,
        ))?;
        assert_eq!(rebound.source().cursor(), Some(&partitions(&[(0, 2)])));
        assert_eq!(
            rebound.source().replay_below(&kafka_upstream()),
            Some(&partitions(&[(0, 9), (1, 4)])),
            "the explicit cursor does not lower replay_below"
        );
        Ok(())
    }

    #[test]
    fn a_rebind_of_a_running_source_replaces_it_and_an_unbind_stops_it() -> Result<()> {
        let ff = FrontierFixed::new(kafka_upstream(), empty_frontier())?;
        let bound = meta().apply(bind_effect(ID, None, None, true))?;
        let bound_at = bound.running_source().unwrap().bound_at;
        let read = bound
            .apply(FoldMetaEffect::AdvanceSource {
                bound_at,
                end: partitions(&[(0, 4)]),
                frontier_fixed: Some(ff),
                reinstated: Vec::new(),
            })?
            .advance(Cut {
                basis: Basis::new(ID, 2),
                system_time: Timestamp(2),
            })?;
        let rebound = read.apply(bind_effect(ID, None, None, true))?;
        assert_eq!(rebound.running_source().unwrap().bound_at, 2);
        assert_eq!(
            (rebound.source().cursor(), rebound.source().replay_below(&kafka_upstream())),
            (None, Some(&partitions(&[(0, 4)])))
        );
        assert_eq!(
            rebound
                .apply(FoldMetaEffect::AdvanceSource {
                    bound_at,
                    end: partitions(&[(0, 5)]),
                    frontier_fixed: None,
                    reinstated: Vec::new(),
                })
                .unwrap_err()
                .code,
            "rtdb/source-rebound"
        );

        let unbound = rebound.apply(FoldMetaEffect::UnbindSource)?;
        assert!(unbound.running_source().is_none());
        assert_eq!(unbound.source().replay_below(&kafka_upstream()), Some(&partitions(&[(0, 4)])));
        assert_eq!(unbound.apply(FoldMetaEffect::UnbindSource).unwrap_err().code, "rtdb/source-not-owner");
        Ok(())
    }

    #[test]
    fn a_database_that_did_not_bind_the_source_runs_none_of_it() {
        let foreign = meta().apply(bind_effect([9; 16], None, None, true));
        assert_eq!(foreign.unwrap_err().code, "rtdb/source-not-owner");
        assert_eq!(
            meta()
                .apply(FoldMetaEffect::AdvanceSource {
                    bound_at: 1,
                    end: partitions(&[(0, 1)]),
                    frontier_fixed: None,
                    reinstated: Vec::new(),
                })
                .unwrap_err()
                .code,
            "rtdb/source-not-running"
        );
    }

    #[test]
    fn phase_comes_from_folded_frontier_never_from_tier() -> Result<()> {
        let frontier = Frontier::new(
            kafka_upstream(),
            BTreeMap::from([(
                Lane::Partition(0),
                LaneFrontier {
                    accepted_start: Mark::kafka_offset(0)?,
                    high_water: Mark::kafka_offset(10)?,
                },
            )]),
        );
        let bound = meta().apply(bind_effect(
            ID,
            Some(Cursor::new(kafka_upstream(), BTreeMap::new())),
            Some(frontier),
            false,
        ))?;
        let p9 = Position::new(kafka_upstream(), Lane::Partition(0), Mark::kafka_offset(9)?);
        let p10 = Position::new(kafka_upstream(), Lane::Partition(0), Mark::kafka_offset(10)?);
        let p1_0 = Position::new(kafka_upstream(), Lane::Partition(1), Mark::kafka_offset(0)?);
        assert_eq!(bound.source().phase(&p9)?, SourcePhase::Snapshot);
        assert_eq!(bound.source().phase(&p10)?, SourcePhase::Stream);
        assert_eq!(bound.source().phase(&p1_0)?, SourcePhase::Stream);
        Ok(())
    }

    #[test]
    fn a_stream_put_after_an_erase_reinstates_its_entity_against_that_erase_only() -> Result<()> {
        let ff = FrontierFixed::new(kafka_upstream(), empty_frontier())?;
        let bound = meta().apply(bind_effect(ID, None, None, true))?;
        let bound_at = bound.running_source().unwrap().bound_at;
        let (table, erase) = (TableRef::new("public", "docs"), EraseRef { issuer: ID, position: 1 });
        let reinstated = vec![Reinstated {
            table: table.clone(),
            iid: Iid([3; 16]),
            erases: vec![erase],
        }];
        let advanced = bound.apply(FoldMetaEffect::AdvanceSource {
            bound_at,
            end: partitions(&[(0, 1)]),
            frontier_fixed: Some(ff),
            reinstated,
        })?;
        assert!(advanced.source().reinstated(&table, Iid([3; 16])).is_some_and(|erases| erases.contains(&erase)));
        assert!(advanced.source().reinstated(&table, Iid([4; 16])).is_none());
        Ok(())
    }
}
