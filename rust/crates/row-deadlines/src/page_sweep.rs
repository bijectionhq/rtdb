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
//! head again.
//!
//! What the head names are its own roots, the slots that an ended head keeps, and every reaction checkpoint in them. A restore, a
//! fork, an exported image and the successor of a loss all take their reactions from one of these checkpoints. If one of
//! them can not be read, the round deletes nothing.
//!
//! The state is in memory. The next owner of the database begins a new round.

use std::{collections::BTreeSet, sync::{Mutex, MutexGuard, PoisonError}, time::Duration};

use futures::{StreamExt, TryStreamExt};
use logkeeper_contract::{Head, HeadVersion, Refusal, Versioned, WriteError, effects::{Monotonic, Tick}};
use rtdb_budget::memory::MemoryReservation;
use rtdb_format::cow_page::{PageDigest, RootRef};
use rtdb_log::{DatabaseLog, deadline::RowDeadlineRoots};
use rtdb_store::register::{ListContinuation, Tag};
use rtdb_value::{error::Result, object::PhysicalObjectName};
use uuid::Uuid;

use super::{RowDeadlineIndex, fences_publication};

/// How long a listed object stays readable after nothing named it. A longer read of one head ends in a retry.
const READER_GRACE: Duration = Duration::from_secs(5 * 60);
/// The wait after a whole listing that found nothing to delete.
const IDLE: Duration = Duration::from_secs(60 * 60);
const LIST_PAGE: usize = 1_000;
/// At most this many pages of the listing in one beat.
const LIST_PAGES: usize = 64;
/// A round ends its listing once it holds this many objects.
const ROUND: usize = 8_192;
const DELETES: usize = 4_096;
/// At most this many checkpoints are read in one beat. The next beat goes on.
const CHECKPOINTS: usize = 4_096;
const CONCURRENT: usize = 32;

/// The sweep of one database's index by the owner of its writer.
#[derive(Default)]
pub struct PageSweep(Mutex<State>);

#[derive(Default)]
struct State {
    round: Round,
    checkpoints: Checkpoints,
    held: Option<std::sync::Arc<MemoryReservation>>,
}

/// The checkpoints already read. A page never changes, so what a checkpoint names never does.
#[derive(Default)]
struct Checkpoints {
    roots: BTreeSet<[u8; 32]>,
    pages: BTreeSet<PhysicalObjectName>,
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

#[derive(Clone, Copy)]
enum Stored {
    Page(PhysicalObjectName),
    Root([u8; 32]),
}

/// What one head names.
struct Named {
    roots: BTreeSet<[u8; 32]>,
    pages: BTreeSet<PhysicalObjectName>,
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
        let listed = match &self.round { Round::Delete(listed) => listed.objects.len(), Round::List { .. } => 0 };
        let names = self.checkpoints.roots.len().saturating_add(self.checkpoints.pages.len());
        listed.saturating_mul(128).saturating_add(names.saturating_mul(64)).saturating_add(4_096)
    }

    async fn step(&mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, clock: &dyn Monotonic) -> Result<()> {
        self.round = match std::mem::take(&mut self.round) {
            Round::List { from, after } if after.is_some_and(|after| clock.now() < after) => Round::List { from, after },
            Round::List { from, .. } => self.list(index, log, clock, from).await?,
            Round::Delete(listed) if clock.now().saturating_duration_since(listed.at) < READER_GRACE => Round::Delete(listed),
            Round::Delete(mut listed) => {
                let deleted = self.delete(index, log, &mut listed).await;
                let next = if listed.objects.is_empty() { Round::List { from: listed.next, after: None } } else { Round::Delete(listed) };
                if let Err(error) = deleted {
                    self.round = next;
                    return Err(error);
                }
                next
            }
        };
        Ok(())
    }

    async fn list(
        &mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, clock: &dyn Monotonic, from: Option<ListContinuation>,
    ) -> Result<Round> {
        let head = log.observe_head().await.map_err(rtdb_log::log_error)?.head;
        let Some(named) = self.named(index, log, &head, from.is_none()).await? else { return Ok(Round::List { from, after: None }) };
        let prefix = format!("{}/", index.pages.prefix);
        let mut objects = Vec::new();
        let mut next = from;
        for _ in 0..LIST_PAGES {
            let (page, more) = index.pages.objects.scan_page(&prefix, next.as_ref(), LIST_PAGE).await?;
            objects.extend(page.into_iter().filter_map(|(key, tag)| Some((index.pages.stored(&key)?, tag)))
                .filter(|(object, _)| !self.names(&named, *object)));
            next = more;
            if next.is_none() || objects.len() >= ROUND { break; }
        }
        // The head is read after the listing, so everything listed was staged over it or over an older one.
        let seen = log.observe_head().await.map_err(rtdb_log::log_error)?.head.version;
        let at = clock.now();
        if objects.is_empty() {
            let after = next.is_none().then(|| at.saturating_add(IDLE));
            return Ok(Round::List { from: next, after });
        }
        Ok(Round::Delete(Listed { objects, seen, at, next }))
    }

    /// Deletes some of `listed` and takes them from it. The head must have moved since the listing.
    async fn delete(&mut self, index: &RowDeadlineIndex<'_>, log: &DatabaseLog, listed: &mut Listed) -> Result<()> {
        let mut head = log.observe_head().await.map_err(rtdb_log::log_error)?.head;
        if !matches!(head.value, Head::Hot { .. }) { listed.objects.clear(); return Ok(()); }
        if !fences_publication(listed.seen.0, head.version.0) {
            let annex = log.read_annex(&head).await.map_err(rtdb_log::log_error)?;
            if annex.has_pending_row_deadline_append() { return Ok(()); }
            head = match log.compare_row_deadline_roots(head, annex.row_deadlines).await {
                Ok(moved) => moved,
                Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Ended { .. } | Refusal::Busy)) => return Ok(()),
                Err(error) => return Err(rtdb_log::write_error(error)),
            };
            if !fences_publication(listed.seen.0, head.version.0) { return Ok(()); }
        }
        let Some(named) = self.named(index, log, &head, false).await? else { return Ok(()) };
        let rest = listed.objects.len().saturating_sub(DELETES);
        let unnamed: Vec<_> = listed.objects.split_off(rest).into_iter()
            .filter(|(object, _)| !self.names(&named, *object)).collect();
        let (this, named) = (&*self, &named);
        futures::stream::iter(unnamed)
            .map(|(object, tag)| async move { this.delete_unnamed(index, named, object, tag).await })
            .buffer_unordered(CONCURRENT)
            .try_collect::<()>().await
    }

    /// A root stays while its page is named: a later transition can shrink a tree back to exactly that root, and then finds it
    /// stored. A root that does not open says of no page whether it is named, so it stays, and it names no row.
    async fn delete_unnamed(&self, index: &RowDeadlineIndex<'_>, named: &Named, object: Stored, tag: Tag) -> Result<()> {
        let key = match object {
            Stored::Page(page) => index.pages.page_key(page),
            Stored::Root(root) => {
                let key = index.pages.key(PageDigest(root), "roots");
                let Some((bytes, _)) = index.pages.objects.get_tagged(&key).await? else { return Ok(()) };
                let keys = index.pages.subkeys().await?;
                let opened = keys.open(&index.pages.root_place(), bytes).and_then(|root| RootRef::decode(&root));
                match opened {
                    Ok(root) if !self.names(named, Stored::Page(root.address)) => key,
                    Ok(_) | Err(_) => return Ok(()),
                }
            }
        };
        index.pages.objects.delete_tagged(&key, &tag).await.map(drop)
    }

    fn names(&self, named: &Named, object: Stored) -> bool {
        match object {
            Stored::Page(page) => named.pages.contains(&page) || self.checkpoints.pages.contains(&page),
            Stored::Root(root) => named.roots.contains(&root) || self.checkpoints.roots.contains(&root),
        }
    }

    /// What `head` names. `None` for a head that is not hot, one whose append is not decided, and while checkpoints are
    /// still unread. `begins` lets the names of trimmed checkpoints go, which until then only keep more.
    async fn named(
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
        if begins && !self.checkpoints.roots.is_subset(&checkpoints) { self.checkpoints = Checkpoints::default(); }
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

impl RowDeadlineIndex<'_> {
    /// The pages below `roots` that `closed` does not hold.
    async fn pages_of(
        &self, roots: impl IntoIterator<Item = [u8; 32]>, closed: &BTreeSet<PhysicalObjectName>,
    ) -> Result<BTreeSet<PhysicalObjectName>> {
        let roots: Vec<_> = roots.into_iter().map(PageDigest).collect();
        let references: Vec<RootRef> = futures::stream::iter(roots).map(|root| self.pages.root_at(root))
            .buffer_unordered(CONCURRENT).try_collect().await?;
        rtdb_cow_tree::unclosed_pages(&self.pages, references, closed).await
    }
}

impl super::DeadlinePages<'_> {
    /// The page or root that `key` stores. `None` for the secret and for every other name, which no sweep deletes.
    fn stored(&self, key: &str) -> Option<Stored> {
        let name = key.strip_prefix(&self.prefix)?.strip_prefix('/')?;
        let (stored, written) = match name.strip_prefix("pages/") {
            Some(page) => {
                let (allocation, sequence) = page.split_once('/')?;
                let page = PhysicalObjectName {
                    database_id: Uuid::parse_str(allocation).ok()?, sequence: u64::from_str_radix(sequence, 16).ok()?,
                };
                (Stored::Page(page), self.page_key(page))
            }
            None => {
                let (_, digest) = name.split_once("/roots/")?;
                let root = root_digest(digest)?;
                (Stored::Root(root), self.key(PageDigest(root), "roots"))
            }
        };
        (written == key).then_some(stored)
    }
}

fn root_digest(hex: &str) -> Option<[u8; 32]> {
    let mut digest = [0; 32];
    if hex.len() != 64 || !hex.is_ascii() { return None; }
    for (byte, pair) in digest.iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, sync::Arc};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::Db;
    use crate::DeadlineStore;

    #[test]
    fn only_a_page_and_a_root_are_named_by_their_keys() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let page = PhysicalObjectName { database_id: Uuid::from_u128(7), sequence: 300 };
        assert!(matches!(index.pages.stored(&index.pages.page_key(page)), Some(Stored::Page(named)) if named == page));
        let root = index.pages.key(PageDigest([0xab; 32]), "roots");
        assert!(matches!(index.pages.stored(&root), Some(Stored::Root(named)) if named == [0xab; 32]));
        assert!(index.pages.stored(&index.pages.secret_key()).is_none());
        for other in ["pages/x/1", "00/roots/ab", "pages/00000000000000000000000000000007/12C"] {
            assert!(index.pages.stored(&format!("{}/{other}", index.pages.prefix)).is_none(), "{other}");
        }
    }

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
        for page in held.difference(&head) { index.pages.objects.delete(&index.pages.page_key(*page)).await.unwrap(); }
        let lost = index.slots(checkpoint, &row).await.unwrap_err();
        assert_eq!(lost.code.name, crate::errors::PAGE_MISSING.name, "a sweep that knows the head alone loses the checkpoint");
    }
}
