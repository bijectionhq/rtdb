//! An R74 lane read at one R79-certified cut, with the current R73 custody slots.

use crate::write::placement::PlacementFold;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use logkeeper_contract::HeadVersion;
use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{
    certificate::{ReadKind, Selection},
    row_deadline::Slot,
};
use rtdb_log::{
    DatabaseLog,
    deadline::{RowDeadlineHead, RowDeadlineRoots},
};
use rtdb_store::register::Pool;
use rtdb_typed::{
    changes::WriterChangeCursor,
    submit::reaction::{ReactionFiring, ReactionLaneLookup},
};
use rtdb_value::{
    cell::{Cell, CellMask, CellRange},
    coord::{Cut, Version},
    error::{Anomaly, Result},
    hash::Digest,
    id::TableRef,
};
use uuid::Uuid;

use crate::{CertifiedRounds, ShardDatabases, ShardReads};

use crate::owner::reads::evidence::ReactionDeadlineSource;

type Lookup = ReactionLaneLookup<WriterChangeCursor>;

pub(crate) struct LogReactionDeadlines(pub Arc<dyn ShardDatabases>);

#[async_trait::async_trait]
impl ReactionDeadlineSource for LogReactionDeadlines {
    fn index_storage(&self) -> Option<&crate::DeadlineSink> {
        self.0.reaction_deadlines()
    }

    async fn deadline_log(&self, database: Uuid) -> Result<Option<DatabaseLog>> {
        self.0.database_log(database).await
    }
}

struct DeadlineRoot {
    log: DatabaseLog,
    version: HeadVersion,
    roots: RowDeadlineRoots,
}

impl DeadlineRoot {
    async fn capture(databases: &dyn ReactionDeadlineSource, database: Uuid) -> Result<Self> {
        let log = databases
            .deadline_log(database)
            .await?
            .ok_or_else(incomplete)?;
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) =
            RowDeadlineHead::from_head(&head).map_err(rtdb_log::log_error)?
        else {
            return Err(incomplete());
        };
        Ok(Self {
            log,
            version: head.version,
            roots,
        })
    }

    async fn require_unchanged(&self, databases: &dyn ReactionDeadlineSource) -> Result<()> {
        let log = databases
            .deadline_log(self.log.database())
            .await?
            .ok_or_else(incomplete)?;
        if log.db != self.log.db
            || log.head().await.map_err(rtdb_log::log_error)?.version != self.version
        {
            return Err(incomplete());
        }
        Ok(())
    }
}

impl ShardReads {
    /// Finds the exact firing and opens its logical lane with every custodian's neighboring slots.
    pub async fn reaction_lane_for_firing(
        &self,
        rounds: &CertifiedRounds,
        firing: &ReactionFiring,
        principal: Digest,
        refresh: impl AsyncFnOnce() -> Result<ShardReads>,
    ) -> Result<Lookup> {
        let databases = self.reaction_deadlines.as_deref().ok_or_else(incomplete)?;
        let deadlines = databases.index_storage().ok_or_else(incomplete)?;
        let home = self
            .readers
            .get(&ShardId::HOME)
            .and_then(|reader| reader.head())
            .ok_or_else(incomplete)?;
        let database = Uuid::from_bytes(home.cut().basis.database_id());
        let row = firing.address().row();
        let (member, _) = rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key)
            .ok_or_else(incomplete)?;
        let (oid, generation, cells) =
            scope(&home, &row.table, member, home.cut().basis.version())?;
        let planned = self.placement.partition_cells_at(
            &CellMask::of(cells.iter().copied()),
            self.placement.version(),
        )?;
        let owners = if cells.is_empty() {
            BTreeSet::from([ShardId::HOME])
        } else {
            planned.into_keys().collect()
        };
        let mut roots = BTreeMap::new();
        // Take every sample before asking Home for its cut. A slot can fire by CAS without consuming a version.
        for shard in owners {
            let owner = if shard == ShardId::HOME {
                database
            } else {
                self.placement
                    .stream_of(shard)
                    .ok_or_else(incomplete)?
                    .database()
            };
            roots.insert(shard, DeadlineRoot::capture(databases, owner).await?);
        }
        let at = rounds.certify_for(self, Some(principal)).await?;
        let reads = refresh().await?;
        let shards = roots.keys().copied().chain([ShardId::HOME]).collect();
        let pinned = reads.pin_cut(&shards, at).await?;
        let home = pinned.part(ShardId::HOME).ok_or_else(incomplete)?.head();
        if scope(home, &row.table, member, at)? != (oid, generation, cells.clone()) {
            return Err(incomplete());
        }
        let placement = &reads.placement;
        let state = placement.mark_fold_state();
        let selection = Selection {
            tables: vec![oid],
            windows: cells.clone(),
        };
        let logs = reads.certificate_logs.as_deref().ok_or_else(incomplete)?;
        let certificate = super::certificate::build(
            logs,
            database,
            placement,
            Some(home),
            at,
            &selection,
            &ReadKind::Pinned,
            state.incarnation().marker_position(),
        )
        .await?;
        if certificate.placement.is_some() != !cells.is_empty() {
            return Err(incomplete());
        }
        let active = super::keyed::proven_trail_from(placement, &certificate, &cells, at, at)
            .ok_or_else(incomplete)?;
        let tiles = &active.last().ok_or_else(incomplete)?.1;
        let certified: BTreeSet<_> = if cells.is_empty() {
            BTreeSet::from([ShardId::HOME])
        } else {
            tiles.iter().map(|tile| ShardId(tile.shard)).collect()
        };
        if !roots.keys().copied().eq(certified) {
            return Err(incomplete());
        }
        for tile in tiles {
            let custody =
                placement.custody_at(Cell::At(tile.start), at.0, home.catalog().shard_roots())?;
            if !custody.adopted || custody.owner.shard != ShardId(tile.shard) {
                return Err(incomplete());
            }
        }
        // A merge into Home can still have an unadopted giver even though Home owns the cells at the cut.
        super::keyed::require_carried_window(
            placement,
            home,
            &cells,
            Version(placement.trail_floor().saturating_sub(1)),
            at,
        )?;
        let mut slots = Vec::with_capacity(roots.len());
        for (shard, root) in &roots {
            let proof = certificate
                .owners
                .iter()
                .find(|proof| proof.at_v.row.shard == shard.0)
                .ok_or_else(incomplete)?;
            if Uuid::from_bytes(proof.at_v.row.database) != root.log.database() {
                return Err(incomplete());
            }
            root.require_unchanged(databases).await?;
            let pool = Pool::new(root.log.db.pool.name.as_str());
            let index = deadlines.index(&pool, root.log.database());
            slots.push(index.reaction_firing_slot(root.roots, firing).await?);
        }
        require_one_firing(firing, slots)?;
        let mut lookups = Vec::with_capacity(roots.len());
        let mut oldest = at;
        for root in roots.values() {
            let pool = Pool::new(root.log.db.pool.name.as_str());
            let index = deadlines.index(&pool, root.log.database());
            let lookup = index
                .reaction_lane_neighborhood(root.roots, firing, principal, at)
                .await?;
            let hold = index
                .reaction_history_after(root.roots, at)
                .await?
                .ok_or_else(incomplete)?;
            let restore = home
                .meta
                .last_restore_marker()
                .filter(|marker| *marker <= at);
            if lanes(&lookup).any(|lane| {
                restore.is_some_and(|marker| lane.guard().revised_at < marker)
                    || hold > lane.retained_after().version()
            }) {
                return Err(incomplete());
            }
            oldest = oldest.min(
                lanes(&lookup)
                    .map(|lane| lane.retained_after().version())
                    .min()
                    .ok_or_else(incomplete)?,
            );
            lookups.push(lookup);
        }
        let lookup = join_owners(lookups)?;
        let retained = reads
            .pin_reaction_history(placement, &certificate, &cells, oldest, at)
            .await?;
        retained.require_held()?;
        pinned.require_held()?;
        for root in roots.values() {
            root.require_unchanged(databases).await?;
        }
        Ok(lookup)
    }

    async fn pin_reaction_history(
        &self,
        placement: &ShardPlacement,
        certificate: &rtdb_shard_proof::Certificate,
        cells: &[CellRange],
        oldest: Version,
        at: Version,
    ) -> Result<crate::PinnedCut> {
        // Before the first Place the receipt line was Home alone. The R79 trail starts at the placed suffix.
        let first = oldest.max(Version(placement.mark_fold_state().placed_from()));
        if first.0 < placement.trail_floor()
            || certificate
                .undone
                .iter()
                .any(|entry| entry.holds(oldest.0) && entry.marker_version != oldest.0)
        {
            return Err(incomplete());
        }
        let trail = super::keyed::proven_trail_from(placement, certificate, cells, first, at)
            .ok_or_else(incomplete)?;
        let owners = trail
            .iter()
            .flat_map(|(_, tiles)| tiles)
            .map(|tile| ShardId(tile.shard))
            .chain([ShardId::HOME])
            .collect();
        self.pin_cut(&owners, oldest).await
    }
}

fn scope(
    home: &HeadState,
    table: &TableRef,
    member: &[u8],
    at: Version,
) -> Result<(u32, u64, Vec<CellRange>)> {
    let oid = home
        .catalog()
        .table_catalog()
        .entry(table)
        .ok_or_else(incomplete)?
        .oid;
    let basis = Cut::new(home.cut().basis.database_id(), at.0);
    let definition = home
        .meta
        .index()
        .definition(table, basis)
        .filter(|definition| !definition.dropped)
        .ok_or_else(incomplete)?;
    let cells = super::keyed::member_cells(home, table, member)?;
    Ok((oid, definition.generation, cells))
}

fn lanes(
    lookup: &Lookup,
) -> impl Iterator<Item = &rtdb_typed::changes::lanes::Lane<WriterChangeCursor>> {
    std::iter::once(&lookup.lane).chain(
        lookup
            .previous
            .iter()
            .chain(&lookup.next)
            .map(|neighbor| &neighbor.lane),
    )
}

fn require_one_firing(
    firing: &ReactionFiring,
    slots: impl IntoIterator<Item = Option<Slot>>,
) -> Result<()> {
    let mut matching = slots
        .into_iter()
        .flatten()
        .filter(|slot| firing.is_pending(Some(*slot)));
    let pending = matching.next();
    if matching.next().is_some() {
        return Err(incomplete());
    }
    firing.require_pending(pending)
}

fn join_owners(owners: Vec<Lookup>) -> Result<Lookup> {
    let mut owners = owners.into_iter();
    let mut answer = owners.next().ok_or_else(incomplete)?;
    for owner in owners {
        if owner.key != answer.key || owner.lane != answer.lane {
            return Err(incomplete());
        }
        for (held, other) in [
            (&mut answer.previous, owner.previous),
            (&mut answer.next, owner.next),
        ] {
            match (held, other) {
                (Some(held), Some(other)) if held.lane == other.lane => {
                    held.owes_work |= other.owes_work
                }
                (None, None) => {}
                _ => return Err(incomplete()),
            }
        }
    }
    Ok(answer)
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        crate::CERTIFICATE_REQUIRED,
        "Reaction lane lookup requires a stable, certified deadline root and retained receipt history at every custodian",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::row_deadlines::{DueTarget, RowDeadlineIndex};
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slots};
    use rtdb_store::register::{Db, RegisterStore};
    use rtdb_typed::{
        changes::{
            KeySelector,
            lanes::{LaneCommit, LaneGuard},
        },
        model::TableName,
        submit::reaction::{ReactionAddress, ReactionInterest},
    };
    use rtdb_value::{
        cell::KeyHashRange,
        error::{ConflictKind, Kind},
        id::Place,
    };

    #[tokio::test]
    async fn placed_lane_lookup_preserves_both_frontiers_and_a_remote_neighbors_work() {
        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let home = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let remote = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(2)));
        let table = TableName::new("app", "jobs").unwrap();
        let member = b"queue";
        let id = Uuid::from_u128(3);
        let principal = [4; 32];
        let selector = KeySelector::RowId;
        let range = |start, end| KeyHashRange::new(start, end).unwrap();
        let interest =
            ReactionInterest::new_keyed(id, table.clone(), None, selector.clone(), range(0, 100))
                .unwrap();
        let address = ReactionAddress::new(table.table_ref(), member, id).unwrap();
        let guard = |start, at| LaneGuard {
            start,
            revised_at: Version(at),
        };
        let at = Version(10);
        let before = WriterChangeCursor::commit(Version(0));
        let receipt = WriterChangeCursor::event(Version(2), [5; 32]);
        let target = DueTarget::Shard(ShardId::HOME);
        let enrolled = home
            .stage_reaction_enroll(
                RowDeadlineRoots::default(),
                principal,
                interest.clone(),
                Version(1),
            )
            .await
            .unwrap();
        let split = home
            .stage_reaction_lane(
                enrolled,
                &address,
                principal,
                LaneCommit::Split {
                    lane: guard(0, 1),
                    at_hash: 70,
                },
                Version(3),
                target,
                |_, _| Ok(None),
            )
            .await
            .unwrap();
        let split = home
            .stage_reaction_lane(
                split.roots,
                &address,
                principal,
                LaneCommit::Split {
                    lane: guard(0, 3),
                    at_hash: 30,
                },
                Version(4),
                target,
                |_, lane| Ok((lane.range().start() == 0).then_some((5, receipt))),
            )
            .await
            .unwrap();
        let row = address.lane(0).row().clone();
        let old = split.armed[0].event_id;
        let (fired, _) = home
            .stage_fire(split.roots, row.clone(), REACTION_PURPOSE, old, 100)
            .await
            .unwrap()
            .unwrap();
        let advanced = home
            .stage_reaction_lane(
                fired,
                &address,
                principal,
                LaneCommit::Advance {
                    lane: guard(0, 4),
                    firing: old,
                    through: receipt,
                },
                Version(5),
                target,
                |_, _| Ok(None),
            )
            .await
            .unwrap();
        let merged = home
            .stage_reaction_lane(
                advanced.roots,
                &address,
                principal,
                LaneCommit::Merge {
                    left: guard(0, 5),
                    right: guard(30, 4),
                },
                Version(6),
                target,
                |_, _| Ok(Some((50, receipt))),
            )
            .await
            .unwrap();
        let event = merged.armed[0].event_id;
        let (home_roots, _) = home
            .stage_fire(merged.roots, row.clone(), REACTION_PURPOSE, event, 100)
            .await
            .unwrap()
            .unwrap();
        let firing = ReactionFiring::new(table.table_ref(), &row.row_key, event).unwrap();

        // The synthetic placement hands off the suffix of this member while Home keeps its firing.
        let cells = Place::At([0x50, 0, 0, 0]).cells().unwrap();
        let boundary = cells.start | 40;
        let placement = ShardPlacement::default()
            .fold_record(
                &ShardRecord::Place {
                    places: vec![PlaceRange::of_cells(boundary, cells.end_wide())],
                    shard: ShardId(1),
                    epoch: 1,
                    seat: None,
                },
                8,
            )
            .unwrap();
        let footprint =
            CellMask::of([
                CellRange::wide(u128::from(cells.start), u128::from(cells.start) + 70).unwrap(),
            ]);
        let owners = placement.partition_cells_at(&footprint, at.0).unwrap();
        assert_eq!(
            owners.keys().copied().collect::<Vec<_>>(),
            [ShardId::HOME, ShardId(1)]
        );

        let given = home
            .handed_reaction_lanes(home_roots, &|candidate| candidate == &address)
            .await
            .unwrap();
        let remote_enrolled = remote
            .stage_reaction_enroll(RowDeadlineRoots::default(), principal, interest, Version(1))
            .await
            .unwrap();
        let remote_roots = remote
            .adopt_reaction_lanes(remote_enrolled, &given, Version(8))
            .await
            .unwrap();
        let mut owed = Slots::default();
        owed.observe_reaction(9, || Uuid::from_u128(6)).unwrap();
        let remote_roots = remote
            .stage_rows(
                remote_roots,
                BTreeMap::from([(address.lane(70).row().clone(), owed)]),
            )
            .await
            .unwrap();
        let home_slot = home
            .reaction_firing_slot(home_roots, &firing)
            .await
            .unwrap();
        let remote_slot = remote
            .reaction_firing_slot(remote_roots, &firing)
            .await
            .unwrap();
        require_one_firing(&firing, [home_slot, remote_slot]).unwrap();
        assert!(require_one_firing(&firing, [home_slot, home_slot]).is_err());
        assert!(
            require_one_firing(&firing, [remote_slot])
                .unwrap_err()
                .is(&Kind::Conflict(ConflictKind::ReactionFiringNotPending))
        );
        let left = home
            .reaction_lane_neighborhood(home_roots, &firing, principal, at)
            .await
            .unwrap();
        let right = remote
            .reaction_lane_neighborhood(remote_roots, &firing, principal, at)
            .await
            .unwrap();
        assert!(!left.next.as_ref().unwrap().owes_work);
        let answer = join_owners(vec![left, right]).unwrap();
        assert_eq!(answer.key, selector);
        assert_eq!(answer.lane.guard(), guard(0, 6));
        assert_eq!(answer.lane.range(), range(0, 70));
        assert_eq!(
            answer.lane.windows().collect::<Vec<_>>(),
            [(range(0, 30), receipt), (range(30, 70), before)]
        );
        assert!(answer.previous.is_none());
        let next = answer.next.unwrap();
        assert_eq!(next.lane.guard(), guard(70, 3));
        assert_eq!(
            next.lane.windows().collect::<Vec<_>>(),
            [(range(70, 100), before)]
        );
        assert!(next.owes_work);

        let marker = Version(11);
        let remote_roots = remote
            .record_reaction_cut(remote_roots, Version(9))
            .await
            .unwrap();
        let (restored, _) = remote
            .stage_reaction_rewind(
                remote_roots,
                Version(9),
                rtdb_value::timestamp::Timestamp(100),
                marker,
            )
            .await
            .unwrap();
        let reopened = remote
            .reaction_lane_neighborhood(restored, &firing, principal, marker)
            .await
            .unwrap();
        assert_eq!(reopened.lane.guard(), guard(0, 11));
        assert_eq!(
            reopened.lane.windows().collect::<Vec<_>>(),
            [(range(0, 30), receipt), (range(30, 70), before)]
        );
    }
}
