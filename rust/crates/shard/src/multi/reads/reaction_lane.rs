//! An R74 lane read at one R79-certified cut, with the current R73 custody slots.

use crate::write::placement::PlacementFold;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use logkeeper_contract::HeadVersion;
use crate::shard_placement::ShardPlacement;
use rtdb_fold_persisted::{head::HeadState};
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
    /// Finds the exact firing and opens the full-domain lane agreed by every certified custodian.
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
                .reaction_firing_lane(root.roots, firing, principal, at)
                .await?;
            let hold = index
                .reaction_history_after(root.roots, at)
                .await?
                .ok_or_else(incomplete)?;
            let restore = home
                .meta
                .last_restore_marker()
                .filter(|marker| *marker <= at);
            let lane = &lookup.lane;
            if restore.is_some_and(|marker| lane.guard().layout_generation < marker)
                || hold > lane.retained_after().version()
                || lane.range() != rtdb_typed::changes::lanes::LaneCount::ONE.covering(0)
            {
                return Err(incomplete());
            }
            oldest = oldest.min(lane.retained_after().version());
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
    let answer = owners.next().ok_or_else(incomplete)?;
    for owner in owners {
        if owner.key != answer.key || owner.lane != answer.lane {
            return Err(incomplete());
        }
    }
    Ok(answer)
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(
        crate::errors::CERTIFICATE_REQUIRED,
        "Reaction lane lookup requires a stable, certified deadline root and retained receipt history at every custodian",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::{REACTION_PURPOSE, Slots};
    use rtdb_store::register::{Db, RegisterStore};
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, model::TableName,
        submit::reaction::{ReactionAddress, ReactionInterest}};
    use rtdb_value::error::{ConflictKind, Kind};

    #[tokio::test]
    async fn placed_lane_lookup_joins_the_exact_firing_and_agreed_full_domain_progress() {
        let store = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let home = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(1)));
        let remote = RowDeadlineIndex::new(&store, &memory, &pool, Db(Uuid::from_u128(2)));
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(3);
        let principal = [4; 32];
        let generation = Version(1);
        let interest = ReactionInterest::new_keyed(id, table.clone(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"queue", id).unwrap();
        let row = address.lane(generation, 0).row().clone();
        let event = Uuid::from_u128(5);
        let firing = ReactionFiring::new(table.table_ref(), &row.row_key, event).unwrap();
        let home_roots = home.stage_reaction_enroll(RowDeadlineRoots::default(), principal, interest.clone(), generation).await.unwrap();
        let (home_roots, _) = home.stage_reaction_observation(home_roots, &address, principal, Version(2)).await.unwrap();
        let mut slots = Slots::default();
        slots.observe_reaction(2, || event).unwrap();
        let home_roots = home.stage_rows(home_roots, BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let (home_roots, _) = home.stage_fire(home_roots, row, REACTION_PURPOSE, event, 100).await.unwrap().unwrap();
        let given = home.handed_reaction_lanes(home_roots, &|candidate| candidate == &address).await.unwrap();
        let remote_roots = remote.stage_reaction_enroll(RowDeadlineRoots::default(), principal, interest, generation).await.unwrap();
        let remote_roots = remote.adopt_reaction_lanes(remote_roots, &given, Version(3)).await.unwrap();
        let home_slot = home.reaction_firing_slot(home_roots, &firing).await.unwrap();
        let remote_slot = remote.reaction_firing_slot(remote_roots, &firing).await.unwrap();
        require_one_firing(&firing, [home_slot, remote_slot]).unwrap();
        assert!(require_one_firing(&firing, [home_slot, home_slot]).is_err());
        assert!(require_one_firing(&firing, [remote_slot]).unwrap_err()
            .is(&Kind::Conflict(ConflictKind::ReactionFiringNotPending)));
        let left = home.reaction_firing_lane(home_roots, &firing, principal, Version(3)).await.unwrap();
        let right = remote.reaction_firing_lane(remote_roots, &firing, principal, Version(3)).await.unwrap();
        let answer = join_owners(vec![left, right]).unwrap();
        assert_eq!(answer.lane.guard().layout_generation, generation);
        assert_eq!(answer.lane.windows().collect::<Vec<_>>(),
            [(LaneCount::ONE.covering(0), WriterChangeCursor::commit(Version(0)))]);
    }
}
