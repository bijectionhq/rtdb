//! Takes the pages and roots of the deadline index that a superseded head left, while the database works.
//!
//! Every deadline transition writes the pages it changes again and leaves the old ones, so a database whose history floor
//! never moves would keep all of them. A round lists objects that nothing names and holds them for [`READER_GRACE`]. Then it
//! reads the head again and deletes those that the head does not name either.
//!
//! The safety of a delete rests on no clock. A listed object was staged over the head of the listing or an older one, and only
//! the current head takes a publication, so once the head moved, nothing names the object that did not name it at the move
//! (Lean `RTDB.Erase.DeadlineSweep.a_listed_unreached_object_is_never_reached`). [`READER_GRACE`] only spares a reader that
//! still walks an older head. A reader slower than that finds a page missing ([`crate::errors::PAGE_MISSING`]) and reads the
//! head again. A page missing under a head that has not moved is lost ([`crate::errors::PAGE_LOST`]).
//!
//! What the head names are its own roots, the slots that an ended head keeps, and every reaction checkpoint in them. A restore, a
//! fork, an exported image and the successor of a loss all take their reactions from one of these checkpoints. If one of
//! them can not be read, the round deletes nothing.
//!
//! The state is in memory. The next owner of the database begins a new round.

#[path = "page_sweep_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_sweep_step;
use page_sweep_step as step;
#[path = "page_sweep_w35_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_sweep_w35_step;
use page_sweep_w35_step::{AfterListing, after_listing, delete_from, is_full};

use std::{collections::BTreeSet, convert::Infallible, sync::{Mutex, MutexGuard, PoisonError}, time::Duration};

use bijection_effects::{Monotonic, Tick};
use logkeeper_contract::{Head, HeadVersion, Refusal, Versioned, WriteError};
use rtdb_budget::memory::MemoryReservation;
use rtdb_effects::plan::{drive, lent};
use rtdb_log::{DatabaseLog, deadline::{HeadRoots, RowDeadlineRoots}};
use rtdb_store::register::{self, ListContinuation, Tag};
use rtdb_value::error::{Anomaly, Result};

use super::{RowDeadlineIndex, lost_page::judged, stored::{LISTED_BYTES, LIST_PAGE, Named, ROUND, Stored}, sweep_run};

/// How long a listed object stays readable after nothing named it. A longer read of one head ends in a retry.
const READER_GRACE: Duration = Duration::from_secs(5 * 60);
/// The wait after a whole listing that found nothing to delete.
const IDLE: Duration = Duration::from_secs(60 * 60);
/// At most this many pages of the listing in one beat.
const LIST_PAGES: usize = 64;
const DELETES: usize = 4_096;
/// At most this many checkpoints are read in one beat. The next beat goes on.
const CHECKPOINTS: usize = 4_096;

/// The sweep of one database's index by the owner of its writer.
#[derive(Default)]
pub struct PageSweep(Mutex<State>);

#[derive(Default)]
struct State {
    round: Round,
    /// The checkpoints already read.
    checkpoints: Named,
    held: Option<std::sync::Arc<MemoryReservation>>,
}

enum Round {
    List { from: Option<ListContinuation>, after: Option<Tick> },
    Delete(Listed),
}

impl Default for Round {
    fn default() -> Self { Self::List { from: None, after: None } }
}

struct Listed {
    objects: Vec<(Stored, Tag)>,
    /// The head after the listing.
    seen: HeadVersion,
    at: Tick,
    next: Option<ListContinuation>,
}

impl PageSweep {
    /// One bounded step: a listing, a wait or some deletes. A second call at the same time begins a round of its own, which
    /// takes the same care.
    pub async fn beat(&self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, clock: &dyn Monotonic) -> Result<()> {
        let mut state = std::mem::take(&mut *self.state());
        let done = state.step(index, log, clock).await;
        // A budget without room for the state lets it go, and the next beat begins again.
        state.held = None;
        state.held = Some(index.memory.reserve(state.bytes())?);
        *self.state() = state;
        done
    }

    fn state(&self) -> MutexGuard<'_, State> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }
}

impl State {
    fn bytes(&self) -> usize {
        let held = match &self.round {
            Round::Delete(listed) => Some(listed.objects.len()),
            Round::List { .. } => None,
        };
        let listing = step::entry_bytes(step::held_count(held), LISTED_BYTES);
        let checkpoints = step::checkpoint_bytes(self.checkpoints.roots.len(), self.checkpoints.pages.len());
        step::state_bytes(listing, checkpoints)
    }

    async fn step(&mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, clock: &dyn Monotonic) -> Result<()> {
        self.round = match std::mem::take(&mut self.round) {
            Round::List { from, after } if after.is_some_and(|after| clock.now() < after) => Round::List { from, after },
            Round::List { from, .. } => self.list(index, log, clock, from).await?,
            Round::Delete(listed) if step::in_grace(clock.now().saturating_duration_since(listed.at).as_nanos(), READER_GRACE.as_nanos()) => Round::Delete(listed),
            Round::Delete(listed) => return self.finish_delete(index, log, listed).await,
        };
        Ok(())
    }

    async fn finish_delete(&mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, mut listed: Listed) -> Result<()> {
        let deleted = self.delete(index, log, &mut listed).await;
        self.round = if step::resume_listing(listed.objects.len()) {
            Round::List { from: listed.next, after: None }
        } else {
            Round::Delete(listed)
        };
        deleted
    }

    /// The objects that the next pages of the listing hold and that neither `named` nor a checkpoint names, and where the listing
    /// goes on.
    async fn scan(
        &self, index: &RowDeadlineIndex<'_>, named: &Named, from: Option<ListContinuation>,
    ) -> Result<(Vec<(Stored, Tag)>, Option<ListContinuation>)> {
        let prefix = format!("{}/", index.pages.prefix);
        let mut objects = Vec::new();
        let mut walk = register::resume(from)?;
        for _ in 0..LIST_PAGES {
            let Some(after) = walk.asks() else { break };
            let (page, more) = index.pages.objects.scan_page(&prefix, after, LIST_PAGE).await?;
            register::advance(&mut walk, more, &prefix)?;
            objects.extend(page.into_iter().filter_map(|tag| Some((index.pages.stored(tag.key())?, tag)))
                .filter(|(object, _)| !self.names(named, *object)));
            if is_full(objects.len(), ROUND) { break; }
        }
        Ok((objects, walk.asks().flatten().cloned()))
    }

    async fn list(
        &mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, clock: &dyn Monotonic, from: Option<ListContinuation>,
    ) -> Result<Round> {
        let head = log.observe_head().await.map_err(rtdb_log::log_error)?.into_head();
        let Some(named) = self.named(index, log, &head, from.is_none()).await? else { return Ok(Round::List { from, after: None }) };
        let (objects, next) = self.scan(index, &named, from).await?;
        // The head is read after the listing, so everything listed was staged over it or over an older one.
        let seen = log.observe_head().await.map_err(rtdb_log::log_error)?.head.version;
        let at = clock.now();
        Ok(match after_listing(objects.len(), next.is_some()) {
            AfterListing::Rest => Round::List { from: None, after: Some(at.saturating_add(IDLE)) },
            AfterListing::Continue => Round::List { from: next, after: None },
            AfterListing::Delete => Round::Delete(Listed { objects, seen, at, next }),
        })
    }

    /// Deletes some of `listed` and takes them from it, once the head moved since the listing ([`sweep_run`]).
    async fn delete(&mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, listed: &mut Listed) -> Result<()> {
        let first = sweep_run::begin(listed.seen.0);
        let Ok((end, (_, listed))) = drive(lent(first, (self, listed)), |(act, (state, listed))| async move {
            let told = state.sweep_act(index, log, listed, act).await.unwrap_or_else(sweep_run::Told::Failed);
            Ok::<_, Infallible>((told, (state, listed)))
        }).await;
        match end {
            Ok(sweep_run::Swept::Forget) => listed.objects.clear(),
            Ok(sweep_run::Swept::Deleted | sweep_run::Swept::Later) => {}
            Err(sweep_run::Unfinished::Failed(error)) => return Err(error),
            Err(sweep_run::Unfinished::Mismatch) =>
                return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_INDEX, "An answer of the page sweep belongs to another act")),
        }
        Ok(())
    }

    /// Carries out one act of [`sweep_run`]. An error says nothing of whether a write landed.
    async fn sweep_act(
        &mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, listed: &mut Listed, act: sweep_run::Act<Versioned<Head>, Named>,
    ) -> Result<sweep_run::Told<Versioned<Head>, Named, Anomaly>> {
        use sweep_run::{Act, Told};
        Ok(match act {
            Act::Look => {
                let head = log.observe_head().await.map_err(rtdb_log::log_error)?.into_head();
                if !matches!(head.value, Head::Hot { .. }) { return Ok(Told::Cold); }
                let at = head.version.0;
                Told::Head(head, at)
            }
            Act::Move(head) => moved_head(log, head).await?
                .map_or(Told::NotNow, |moved| { let at = moved.version.0; Told::Head(moved, at) }),
            Act::Names(head) => match self.named(index, log, &head, false).await? {
                Some(named) => Told::Named(named),
                None => Told::NotNow,
            },
            Act::Delete(named) => {
                self.delete_unnamed(index, listed, named).await?;
                Told::Deleted
            }
        })
    }

    /// Takes the objects of one beat from `listed`, and deletes those that neither `named` nor a checkpoint names.
    async fn delete_unnamed(&self, index: &RowDeadlineIndex<'_>, listed: &mut Listed, named: Named) -> Result<()> {
        let objects = listed.objects.split_off(delete_from(listed.objects.len(), DELETES));
        index.delete_stored(objects, &|object| self.names(&named, object)).await?;
        Ok(())
    }

    fn names(&self, named: &Named, object: Stored) -> bool {
        let live = named.names(object);
        step::protected(live, !live && self.checkpoints.names(object))
    }

    /// What `head` names. `None` for a head that is not hot, one whose append is not decided, and while checkpoints are
    /// still unread. `begins` lets the names of trimmed checkpoints go, which until then only keep more.
    async fn named(
        &mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, head: &Versioned<Head>, begins: bool,
    ) -> Result<Option<Named>> {
        match self.read_named(index, log, head, begins).await {
            Err(error) => Err(judged(error, log, head.version).await),
            named => named,
        }
    }

    async fn read_named(
        &mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, head: &Versioned<Head>, begins: bool,
    ) -> Result<Option<Named>> {
        if !matches!(head.value, Head::Hot { .. }) { return Ok(None); }
        let annex = log.read_annex(head).await.map_err(rtdb_log::log_error)?;
        if annex.has_pending_row_deadline_append() { return Ok(None); }
        let (live, retained) = (annex.row_deadlines, annex.retained_deadline_slots);
        let mut checkpoints = index.reaction_cut_roots(live).await?;
        checkpoints.extend(index.reaction_cut_roots(RowDeadlineRoots { slots: retained, fired: None }).await?);
        let roots: BTreeSet<_> = [live.slots, live.fired, retained].into_iter().flatten().collect();
        checkpoints.retain(|root| !roots.contains(root));
        if begins && !self.checkpoints.roots.is_subset(&checkpoints) { self.checkpoints = Named::default(); }
        let mut unread: Vec<_> = checkpoints.difference(&self.checkpoints.roots).copied().collect();
        let whole = unread.len() <= CHECKPOINTS;
        unread.truncate(CHECKPOINTS);
        let pages = index.pages_of(unread.iter().copied(), &self.checkpoints.pages).await?;
        self.checkpoints.pages.extend(pages);
        self.checkpoints.roots.extend(unread);
        if !whole { return Ok(None); }
        let pages = index.pages_of(roots.iter().copied(), &self.checkpoints.pages).await?;
        Ok(Some(Named { roots, pages }))
    }
}

/// Moves the head over `head` without a change of what it names. `None` while an append is not decided, and if another writer
/// moved or ended the head.
async fn moved_head(log: &DatabaseLog, head: Versioned<Head>) -> Result<Option<Versioned<Head>>> {
    let annex = log.read_annex(&head).await.map_err(rtdb_log::log_error)?;
    if annex.has_pending_row_deadline_append() { return Ok(None); }
    match log.publish_head_roots(HeadRoots::of(head).map_err(rtdb_log::log_error)?).await {
        Ok(moved) => Ok(Some(moved)),
        Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Ended { .. } | Refusal::Busy)) => Ok(None),
        Err(error) => Err(rtdb_log::write_error(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, sync::Arc};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::Db;
    use uuid::Uuid;
    use crate::DeadlineStore;

    /// The control of what the sweep takes as named: without its checkpoints, the page that only one of them names is lost.
    #[tokio::test]
    async fn a_page_that_only_a_checkpoint_names_is_named_by_the_checkpoint_alone() {
        use rtdb_history::row_deadline::{Edit, RowAddress, Slots};
        use rtdb_value::{coord::Version, id::TableRef};

        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let row = RowAddress { table: TableRef::new("public", "holds"), row_key: b"a".to_vec() };
        let mut armed = Slots::default();
        armed.edit("expire", Edit::Set { at_micros: 5_000 }, || Uuid::from_u128(1)).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), armed)])).await.unwrap();
        let roots = index.record_reaction_cut(roots, Version(3)).await.unwrap();
        let live = index.stage_rows(roots, BTreeMap::from([(row.clone(), Slots::default())])).await.unwrap();

        let mut checkpoints = index.reaction_cut_roots(live).await.unwrap();
        checkpoints.remove(&live.slots.unwrap());
        assert!(!checkpoints.is_empty());
        let held = index.pages_of(checkpoints, &BTreeSet::new()).await.unwrap();
        let head = index.pages_of([live.slots.unwrap()], &BTreeSet::new()).await.unwrap();
        assert!(index.pages_of([live.slots.unwrap()], &head).await.unwrap().is_empty(), "a closed page ends the walk");

        let (_, checkpoint) = index.reaction_cut(live, Version(9)).await.unwrap().unwrap();
        assert!(!index.slots(checkpoint, &row).await.unwrap().is_empty());
        for page in held.difference(&head) { index.pages.objects.delete(&crate::removable_key(&index.pages.page_key(*page)).unwrap()).await.unwrap(); }
        let lost = index.slots(checkpoint, &row).await.unwrap_err();
        assert_eq!(lost.code.name, crate::errors::PAGE_MISSING.name, "a sweep that knows the head alone loses the checkpoint");
    }
}
