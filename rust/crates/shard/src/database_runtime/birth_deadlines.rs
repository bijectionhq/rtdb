//! Composes the deadline state of a placed catalog birth at its exact cut.

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{
    durable_roots::{ColdRoot, ForkCut, ForkRoot, retained::RegisteredRetainedRoot},
    head::HeadState,
};
use rtdb_log::{PoolLog, deadline::RowDeadlineRoots, log_error};
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::Result;
use rtdb_writer::{
    DatabaseOpener,
    runtime::{ForkDeadlineOrigin, ForkDeadlineRequest},
};

use crate::{BirthDeadlineSources, BirthPlacementVersion};

pub(super) async fn compose(
    home: HeadState, request: ForkDeadlineRequest<'_>,
) -> Result<Option<RowDeadlineRoots>> {
    let ForkDeadlineRequest { storage, logs, pool, birth, origin } = request;
    let child = Db(birth.database());
    let fork = birth.fork();
    let sources = match origin {
        ForkDeadlineOrigin::Fork(cut) => {
            let buffers = storage.buffers();
            let retained = RegisteredRetainedRoot::require(
                buffers.object_store().as_ref(), fork.parent, Lsn(fork.at), fork.root,
            ).await?;
            let placement = BirthPlacementVersion::from_root(home.catalog(), retained).await?;
            BirthDeadlineSources::of_fork(home, fork.parent, placement, cut).await?
        }
        ForkDeadlineOrigin::Loss { lost, successor } => {
            let sources = successor?;
            BirthDeadlineSources::of_successor(home, lost, sources.cut, &sources.owners).await?
        }
    };
    let Some(sources) = sources else { return Ok(None); };
    let composition = Composition { storage, logs, pool };
    if matches!(fork.cut, ForkCut::Exact { .. }) && fork.shared.as_ref().is_some_and(|shared| shared.owner == child.0) {
        composition.repurge_composed_birth(child, fork, &sources).await?;
    }
    composition.compose_birth_deadlines(child, birth.image().root.as_ref(), &sources).await.map(Some)
}

struct Composition<'a> {
    storage: &'a DatabaseOpener,
    logs: &'a PoolLog,
    pool: &'a Pool,
}

impl Composition<'_> {
    /// RE5(b) of a fork child born on a catalog composed from every listing of its parent at `u` (SHARD-v2 R60 RE5(b), P1 §4): before
    /// the child's head is adopted, K11 is re-run over its inherited files for every closed unit whose purge frontier in the child's
    /// root is absent or below the newest K11 completion at a listing's database, the same re-purge a loss successor runs
    /// (`WriterReclaim::repurge_inherited`). The child's root holds the lowest purge frontier of every listing for each unit
    /// (`birth_head`), so a file two listings share is judged at the lower. Each listing's database is a predecessor in turn: the
    /// parent's home database and every owner database its map names, current or retired, since a composed file may lie in any
    /// of them; the root's objects are named by the parent's lineage keys, and every erase that reaches it is in the parent's
    /// chain. The child is born at N = 1, where RE5(a) is not adopted, so its rewrite awaits no root of its own. Idempotent;
    /// while it fails the child is not adopted, and a retry runs it again.
    async fn repurge_composed_birth(
        &self, child: Db, fork: &ForkRoot, sources: &BirthDeadlineSources,
    ) -> Result<()> {
        use rtdb_writer::reclaim::{InheritedRoot, WriterReclaim};

        let storage = self.storage;
        let buffers = storage.buffers();
        let ancestors: Vec<uuid::Uuid> = sources.home.meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = rtdb_maintenance::jobs::lineage_chain(buffers.object_store().as_ref(), fork.parent, ancestors).await?;
        let time = rtdb_log::KeeperTime::new(&self.logs.database(child.0));
        let owners = sources.owner_databases();
        for predecessor in std::iter::once(fork.parent).chain(owners) {
            let inherited = InheritedRoot {
                predecessor, successor: child.0, root: fork.catalog_root(), root_lsn: rtdb_value::coord::Lsn(fork.at), keys: fork.parent, chain: chain.clone(), placed: false,
            };
            storage.repurge_inherited(&time, &inherited).await?;
        }
        Ok(())
    }

    /// The deadline roots of `child`, born from the root `root` at N > 1 (SHARD-v2 R60 P1 §4, seam D), from `sources`: one root every
    /// listing folds into, exact at the birth's cut.
    ///
    /// - Ordinary rows: each row's folded deadlines at the cut are read from the catalog listing whose share holds its cell at `u`
    ///   (home's image, at `Cell::Home` too, or an owner's root), never from a giver's stale copy; then every holder listing's slots
    ///   of the cells it held at `u`, from its database's deadline index, are rewound to exactly the cut by the restore rules
    ///   (`stage_fork_row_deadlines_into`, marker the root's position), so each row's slots come from exactly one listing.
    /// - Reaction custody: each holder listing's reaction state at its newest checkpoint at or below the cut, every slot of a member
    ///   place it held a cell of at `u` (`stage_fork_reactions_into`): a slot several custodians held is joined by the handoff's
    ///   rule, enrollments by id; then one reaction cut at the cut (`finish_fork_reactions`).
    ///
    /// A filtered birth takes only the rows and places its filter selects. Idempotent: the same root and sources give the same roots.
    async fn compose_birth_deadlines(
        &self, child: Db, root: &[u8], sources: &BirthDeadlineSources,
    ) -> Result<RowDeadlineRoots> {
        use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, RowSelector};
        use rtdb_history::row_deadline::RowAddress;

        let storage = self.storage;
        let Some(objects) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()); };
        let ColdRoot::Fork(fork) = ColdRoot::decode(root)? else { return Ok(RowDeadlineRoots::default()); };
        let opening = storage.record_keys().open_staged_fork_filter(child.0, &fork).await?;
        if opening.is_none() && fork.filtered_child(fork.parent, child.0).is_some() {
            return Err(rtdb_log::seal_pack::malformed());
        }
        let filter = opening.as_ref().map(|opening| &opening.filter);
        let selected = |row: &RowAddress| filter.is_none_or(|filter| filter.contains(&row.table, &row.row_key));
        let memory = &storage.settings().memory;
        let buffers = storage.buffers();
        let cut = sources.cut;
        let position = cut.basis.version();
        let cell_of = sources.cell_of();

        let mut folded = std::collections::BTreeMap::new();
        for (head, share, home) in sources.folds() {
            let share = RowSelector::Cells { ranges: &share, home, cell_of: &*cell_of };
            let listed = rtdb_fold_persisted::persisted::folded_row_deadlines(head, &buffers, memory, cut).await?;
            folded.extend(listed.into_iter().filter(|(row, _)| share.selects(row) && selected(row)));
        }

        let witnessed_upper = rtdb_log::KeeperTime::new(&self.logs.database(child.0)).witness().await?.upper();
        let target = RowDeadlineIndex::new(objects, memory, self.pool, child);
        let birth = logkeeper_contract::root_digest(root);
        let mut acc = RowDeadlineRoots::default();
        for listing in &sources.deadlines.listings {
            let (pool, roots) = self.listing_roots(listing.database).await?;
            let source = RowDeadlineIndex::new(objects, memory, &pool, Db(listing.database));
            let cells = RowSelector::Cells { ranges: &listing.share, home: listing.home, cell_of: &*cell_of };
            let rows = |row: &RowAddress| cells.selects(row) && selected(row);
            acc = target.stage_fork_row_deadlines_into(
                acc, &source, roots, folded.clone(), cut, fork.at, witnessed_upper, &RowSelector::Rows(&rows),
            ).await?;
            let holds = |row: &RowAddress| sources.deadlines.holds_reaction(listing.shard, &sources.locator, row);
            // Custody a `Place` carried into this holder after its newest reaction checkpoint at or below the cut is in no checkpoint
            // of it: each such `Place`'s giver still holds it in its own checkpoint at the `Place`, read again here as a restore carries
            // it again, and joined with the holder's own by the handoff's rule (R60 P1 §4, R73). A holder with no deadline root at all
            // is carried too.
            let checkpoint = match roots.slots {
                Some(_) => source.reaction_cut(roots, position).await?.map(|(at, _)| at),
                None => None,
            };
            for carry in sources.recarries(listing.shard, checkpoint)? {
                let (giver_pool, giver_roots) = self.listing_roots(carry.giver).await?;
                let giver = RowDeadlineIndex::new(objects, memory, &giver_pool, Db(carry.giver));
                acc = target.stage_fork_reactions_into(acc, &giver, giver_roots, carry.at, birth, filter, &RowSelector::Rows(&holds)).await?;
            }
            if roots.slots.is_none() {
                continue;
            }
            acc = target.stage_fork_reactions_into(acc, &source, roots, position, birth, filter, &RowSelector::Rows(&holds)).await?;
        }
        target.finish_fork_reactions(acc, position).await
    }

    /// The deadline roots of the database `database` as its log holds them now, and the pool they lie in.
    async fn listing_roots(&self, database: uuid::Uuid) -> Result<(Pool, RowDeadlineRoots)> {
        let log = self.logs.database(database);
        let observed = log.head().await.map_err(log_error)?;
        let roots = RowDeadlineRoots { slots: log.retained_deadline_slots(&observed).await.map_err(log_error)?, fired: None };
        Ok((Pool::new(log.db.pool.name.as_str()), roots))
    }
}
