//! A permanent register per parent. Its value is the newest page itself.
//! Only a full page can become a predecessor, so racing rollovers publish
//! identical bytes at the same ordinal, even if neither helper wins the CAS.

#[path = "fork_retention_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_retention_step;

use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, object::sha256};
use crate::passthrough::{Passthrough, Register, framed, unframed};
use crate::unit_store::UnitStore;
use rtdb_value::{codec::{image, read_image}, error::{Anomaly, BusyKind, Kind, Result}};
use uuid::Uuid;

use super::{CHILD_PAGE_SIZE, MAX_CLOSURE_MEMBERS, malformed, reach_limit};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_retention_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_retention_w50_step;

const FORMAT: u8 = 3;
const READS_PER_TURN: usize = 128;

fn head(parent: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/history/head", parent.simple()))?)
}

fn block(parent: Uuid, ordinal: u64) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/history/{ordinal}", parent.simple()))?)
}

struct Page {
    floor: u64,
    ordinal: u64,
    previous: [u8; 32],
    children: Vec<Uuid>,
}

impl Page {
    fn encode(&self, parent: Uuid) -> Bytes {
        framed(FORMAT, &image(&stored::Page {
            parent: parent.into_bytes(),
            ordinal: self.ordinal,
            previous: self.previous,
            floor: self.floor,
            children: self.children.iter().map(|child| child.into_bytes()).collect(),
        }))
    }

    fn open(parent: Uuid, bytes: &[u8]) -> Result<Self> {
        let body = unframed(bytes, FORMAT, rtdb_unit_contract::errors::LINEAGE_MANIFEST_FORMAT, "A historical edge page")?;
        let stored::Page { parent: origin, ordinal, previous, floor, children } = read_image(body).map_err(|_| malformed())?;
        let shape = fork_retention_step::page_shape(ordinal, floor, children.len(), CHILD_PAGE_SIZE, previous == [0; 32]);
        if !fork_retention_step::accept_page(parent.as_u128(), u128::from_be_bytes(origin), shape) {
            return Err(malformed());
        }
        Ok(Self { floor, ordinal, previous, children: children.into_iter().map(Uuid::from_bytes).collect() })
    }

    fn require_cut(&self, version: u64) -> Result<()> {
        if !fork_retention_step::allows_cut(version, self.floor) {
            return Err(Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::EraseRetired).code(),
                "The fork cut is below the family's admission floor"));
        }
        Ok(())
    }

    async fn predecessor(&self, store: &UnitStore, parent: Uuid) -> Result<Self> {
        let ordinal = self.ordinal.checked_sub(1).ok_or_else(malformed)?;
        let (bytes, _) = store.get_tagged(block(parent, ordinal)?.key()).await?.ok_or_else(malformed)?;
        if sha256(&bytes) != self.previous { return Err(malformed()); }
        let page = Self::open(parent, &bytes)?;
        if page.floor != 0 || page.ordinal != ordinal || page.children.len() != CHILD_PAGE_SIZE { return Err(malformed()); }
        Ok(page)
    }
}

pub(super) async fn require_cut(store: &UnitStore, parent: Uuid, version: u64) -> Result<()> {
    if let Some((bytes, _)) = store.get_tagged(head(parent)?.key()).await? {
        Page::open(parent, &bytes)?.require_cut(version)?;
    }
    Ok(())
}

/// Disposal retains an existing obligation regardless of the admission floor.
pub(super) async fn register(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    update(store, parent, Edit::Retain(child)).await
}

pub(super) async fn admit(store: &UnitStore, parent: Uuid, child: Uuid, version: u64) -> Result<()> {
    update(store, parent, Edit::Birth { child, version }).await
}

pub(super) async fn fence(store: &UnitStore, parent: Uuid, floor: u64) -> Result<()> {
    update(store, parent, Edit::Fence(floor)).await
}

#[derive(Clone, Copy)]
enum Edit {
    Retain(Uuid),
    Birth { child: Uuid, version: u64 },
    Fence(u64),
}

async fn update(store: &UnitStore, parent: Uuid, edit: Edit) -> Result<()> {
    let entry = head(parent)?;
    let mut backoff = store.cas_backoff();
    let mut remaining = READS_PER_TURN;
    loop {
        backoff.wait().await;
        charge(&mut remaining).await;
        if try_update(store, parent, &entry, edit, &mut remaining).await? { return Ok(()); }
    }
}

async fn try_update(store: &UnitStore, parent: Uuid, entry: &Passthrough, edit: Edit, remaining: &mut usize) -> Result<bool> {
    let (mut tail, tag) = match store.get_tagged(entry.key()).await? {
        Some((bytes, tag)) => (Page::open(parent, &bytes)?, Some(tag)),
        None => (Page { floor: 0, ordinal: 0, previous: [0; 32], children: Vec::new() }, None),
    };
    if !tail.apply_edit(store, parent, edit, remaining).await? { return Ok(true); }
    tail.install_head(store, parent, entry, tag).await
}

impl Page {
    async fn install_head(&self, store: &UnitStore, parent: Uuid, entry: &Passthrough, tag: Option<Tag>) -> Result<bool> {
        let bytes = self.encode(parent);
        Ok(match tag {
            Some(tag) => matches!(store.replace(entry.key(), &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
            None => matches!(store.create(entry.key(), bytes).await?, CreateOutcome::Created(_)),
        })
    }

    async fn apply_edit(&mut self, store: &UnitStore, parent: Uuid, edit: Edit, remaining: &mut usize) -> Result<bool> {
        let child = match edit {
            Edit::Fence(floor) => return Ok(self.raise_floor(floor)),
            Edit::Birth { child, version } => {
                self.fence_birth(store, child, version).await?;
                child
            }
            Edit::Retain(child) => child,
        };
        if self.contains_child(store, parent, child, remaining).await? { return Ok(false); }
        self.append_child(store, parent, child).await?;
        Ok(true)
    }

    fn raise_floor(&mut self, floor: u64) -> bool {
        let Some(floor) = fork_retention_w41_step::raised(self.floor, floor) else { return false };
        self.floor = floor;
        true
    }

    async fn fence_birth(&self, store: &UnitStore, child: Uuid, version: u64) -> Result<()> {
        self.require_cut(version)?;
        // No new branch can appear above the fence with an unfenced child.
        if let Some(floor) = fork_retention_w41_step::handed_on(self.floor) {
            Box::pin(fence(store, child, floor)).await?;
        }
        Ok(())
    }

    async fn contains_child(&self, store: &UnitStore, parent: Uuid, child: Uuid, remaining: &mut usize) -> Result<bool> {
        use fork_retention_w50_step::Visit;
        let mut previous;
        let mut page = self;
        loop {
            match fork_retention_w50_step::visit(page.children.contains(&child), page.ordinal) {
                Visit::Found => return Ok(true),
                Visit::Absent => return Ok(false),
                Visit::Previous => {
                    charge(remaining).await;
                    previous = page.predecessor(store, parent).await?;
                    page = &previous;
                }
            }
        }
    }

    async fn append_child(&mut self, store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
        if self.children.len() == CHILD_PAGE_SIZE {
            // The floor belongs only to the mutable head. Racing rollovers must
            // write the same predecessor even if a fence advanced between them.
            let floor = std::mem::take(&mut self.floor);
            let bytes = self.encode(parent);
            block(parent, self.ordinal)?.write(store, bytes.clone()).await?;
            *self = Self {
                floor, ordinal: rtdb_storage_encoding::counter::next_u64(self.ordinal, reach_limit)?,
                previous: sha256(&bytes), children: Vec::new(),
            };
        }
        self.children.push(child);
        Ok(())
    }
}

/// The calling future owns the continuation, including its store borrow and
/// root. Cancellation drops all progress. No cursor crosses a replacement.
pub(super) async fn scope(store: &UnitStore, root: Uuid) -> Result<Vec<Uuid>> {
    bounded_scope(store, root, 2 * MAX_CLOSURE_MEMBERS).await
}

/// One walk over the families below a root.
struct Search {
    capacity: usize,
    remaining: usize,
    /// The last parent visit that named each identity doubles as the
    /// duplicate check across all pages of that parent. Zero means no edge.
    pending: BTreeMap<Uuid, usize>,
    observed: BTreeMap<Uuid, (Option<Tag>, usize)>,
}

async fn bounded_scope(store: &UnitStore, root: Uuid, capacity: usize) -> Result<Vec<Uuid>> {
    if capacity == 0 { return Err(reach_limit()); }
    let mut search = Search {
        capacity, remaining: READS_PER_TURN, pending: BTreeMap::from([(root, 0usize)]), observed: BTreeMap::new(),
    };
    while let Some((parent, last)) = search.pending.pop_first() {
        charge(&mut search.remaining).await;
        let Some((bytes, tag)) = store.get_tagged(head(parent)?.key()).await? else {
            search.observed.insert(parent, (None, last));
            continue;
        };
        let observed = &mut search.observed;
        observed.insert(parent, (Some(tag), last));
        let visit = observed.len();
        search.visit_pages(store, parent, visit, Page::open(parent, &bytes)?).await?;
    }
    search.settled(store, root).await
}

impl Search {
    /// Stamps each child of `page` with this `visit` of its parent. A child that already has the stamp is named twice.
    fn note_children(&mut self, page: &Page, visit: usize) -> Result<()> {
        for &child in page.children.iter().rev() {
            self.note_child(child, visit)?;
        }
        Ok(())
    }

    fn note_child(&mut self, child: Uuid, visit: usize) -> Result<()> {
        let stamp = self.observed.get_mut(&child).map(|(_, stamp)| stamp).or_else(|| self.pending.get_mut(&child));
        if let Some(stamp) = stamp {
            *stamp = fork_retention_step::visit_stamp(*stamp, visit).ok_or_else(malformed)?;
        } else {
            if !fork_retention_step::can_discover(self.pending.len(), visit, self.capacity) { return Err(reach_limit()); }
            self.pending.insert(child, visit);
        }
        Ok(())
    }

    /// Notes the children of every page of `parent`, from its newest `page` back to its first.
    async fn visit_pages(&mut self, store: &UnitStore, parent: Uuid, visit: usize, mut page: Page) -> Result<()> {
        loop {
            self.note_children(&page, visit)?;
            if page.ordinal == 0 { return Ok(()); }
            charge(&mut self.remaining).await;
            page = page.predecessor(store, parent).await?;
        }
    }

    /// The families that the walk found, if none of them changed meanwhile.
    async fn settled(self, store: &UnitStore, root: Uuid) -> Result<Vec<Uuid>> {
        let Self { observed, mut remaining, .. } = self;
        // All intervals overlap at the end of discovery. Even a leaf's absent
        // register must still be absent at its second read.
        let mut result = Vec::with_capacity(observed.len() - 1);
        for (parent, (generation, _)) in observed {
            charge(&mut remaining).await;
            if store.get_tagged(head(parent)?.key()).await?.map(|(_, tag)| tag) != generation {
                return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
                    "The fork retention inventory changed during traversal"));
            }
            if parent != root { result.push(parent); }
        }
        Ok(result)
    }
}

async fn charge(remaining: &mut usize) {
    if *remaining == 0 {
        tokio::task::yield_now().await;
        *remaining = READS_PER_TURN;
    }
    *remaining -= 1;
}

#[cfg(test)]
mod tests {
    use super::{CHILD_PAGE_SIZE, Page, READS_PER_TURN, block, bounded_scope, head, register, scope};
    use crate::memory::units;
    use uuid::Uuid;

    #[test]
    fn a_page_of_edges_has_one_form_and_every_other_is_refused() {
        let [parent, child] = [7, 9].map(Uuid::from_u128);
        let page = Page { floor: 5, ordinal: 1, previous: [3; 32], children: vec![child] };
        let bytes = page.encode(parent);
        let expected = [
            &[super::FORMAT][..], parent.as_bytes(), &1_u64.to_be_bytes(), &[3; 32], &5_u64.to_be_bytes(),
            &1_u64.to_be_bytes(), child.as_bytes(),
        ].concat();
        assert_eq!(bytes, expected);
        let read = Page::open(parent, &bytes).unwrap();
        assert_eq!((read.floor, read.ordinal, read.previous, read.children), (5, 1, [3; 32], vec![child]));
        assert!(Page::open(child, &bytes).is_err(), "a page belongs to one parent");
        for end in 0..bytes.len() { assert!(Page::open(parent, &bytes[..end]).is_err(), "{end}"); }
        assert!(Page::open(parent, &[&bytes[..], &[0]].concat()).is_err());
        for format in (0..=u8::MAX).filter(|format| *format != super::FORMAT) {
            let mut other = expected.clone();
            other[0] = format;
            assert_eq!(Page::open(parent, &other).err().unwrap().code, rtdb_unit_contract::errors::LINEAGE_MANIFEST_FORMAT);
        }
    }

    #[tokio::test]
    async fn a_stale_append_loses_to_the_fence_and_new_branches_inherit_it() {
        let store = units();
        let [parent, early, late, newer, nested] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        super::admit(&store, parent, early, 8).await.unwrap();
        let entry = head(parent).unwrap();
        let (bytes, tag) = store.get_tagged(entry.key()).await.unwrap().unwrap();
        let mut stale = Page::open(parent, &bytes).unwrap();
        stale.children.push(late);
        super::fence(&store, parent, 9).await.unwrap();
        super::fence(&store, parent, 7).await.unwrap();
        assert!(!matches!(store.replace(entry.key(), &tag, stale.encode(parent)).await.unwrap(),
            rtdb_blob::ReplaceOutcome::Replaced(_)));
        assert!(super::admit(&store, parent, late, 8).await.is_err());
        assert_eq!(scope(&store, parent).await.unwrap(), [early]);
        super::admit(&store, parent, newer, 9).await.unwrap();
        assert!(super::admit(&store, newer, nested, 8).await.is_err());
        super::admit(&store, newer, nested, 9).await.unwrap();
        assert_eq!(scope(&store, parent).await.unwrap(), [early, newer, nested]);
    }

    #[tokio::test]
    async fn rollover_resumes_across_turns_and_missing_or_reordered_prefix_refuses() {
        let store = units();
        let root = Uuid::nil();
        let leaves: Vec<_> = (1..=CHILD_PAGE_SIZE as u128 + 1).map(Uuid::from_u128).collect();
        for &leaf in &leaves[..CHILD_PAGE_SIZE] {
            register(&store, root, leaf).await.unwrap();
        }
        let (full, _) = store.get_tagged(head(root).unwrap().key()).await.unwrap().unwrap();
        let prefix = block(root, 0).unwrap();
        prefix.write(&store, full.clone()).await.unwrap();
        assert_eq!(scope(&store, root).await.unwrap(), leaves[..CHILD_PAGE_SIZE]);
        super::fence(&store, root, 9).await.unwrap();
        super::admit(&store, root, leaves[CHILD_PAGE_SIZE], 9).await.unwrap();
        assert!(super::admit(&store, root, Uuid::from_u128(500), 8).await.is_err());
        register(&store, root, leaves[0]).await.unwrap();
        assert!(bounded_scope(&store, root, leaves.len()).await.is_err());
        assert_eq!(bounded_scope(&store, root, leaves.len() + 1).await.unwrap(), leaves);
        store.delete(prefix.key()).await.unwrap();
        assert!(scope(&store, root).await.is_err());
        let mut reordered = Page::open(root, &full).unwrap();
        reordered.children.swap(0, 1);
        prefix.write(&store, reordered.encode(root)).await.unwrap();
        assert!(scope(&store, root).await.is_err());
    }

    #[tokio::test]
    async fn changed_leaf_invalidates_suspended_scan_and_replacement_restarts_at_root() {
        let store = units();
        let root = Uuid::nil();
        for child in 1..=READS_PER_TURN as u128 {
            register(&store, root, Uuid::from_u128(child)).await.unwrap();
        }
        let mut scan = Box::pin(scope(&store, root));
        assert!(futures::poll!(&mut scan).is_pending());
        let later = Uuid::from_u128(1000);
        register(&store, Uuid::from_u128(1), later).await.unwrap();
        assert!(scan.await.is_err());
        let mut interrupted = Box::pin(scope(&store, root));
        assert!(futures::poll!(&mut interrupted).is_pending());
        drop(interrupted);
        assert!(scope(&store, root).await.unwrap().contains(&later));
    }

    #[tokio::test]
    async fn duplicate_across_authenticated_pages_refuses_even_at_capacity() {
        let store = units();
        let root = Uuid::nil();
        let children = (1..=CHILD_PAGE_SIZE as u128).map(Uuid::from_u128).collect();
        let full = Page { floor: 0, ordinal: 0, previous: [0; 32], children }.encode(root);
        let tail = Page { floor: 0, ordinal: 1, previous: super::sha256(&full), children: vec![Uuid::from_u128(1)] };
        block(root, 0).unwrap().write(&store, full).await.unwrap();
        head(root).unwrap().write(&store, tail.encode(root)).await.unwrap();
        assert!(bounded_scope(&store, root, CHILD_PAGE_SIZE + 1).await.is_err());
    }

    #[tokio::test]
    async fn final_validation_refuses_a_changed_nonempty_head_after_the_root_matched() {
        let store = units();
        let root = Uuid::nil();
        let last = Uuid::from_u128(80);
        for id in 1..=80 {
            register(&store, root, Uuid::from_u128(id)).await.unwrap();
        }
        register(&store, last, root).await.unwrap();
        let mut scan = Box::pin(scope(&store, root));
        assert!(futures::poll!(&mut scan).is_pending());
        let late = Uuid::from_u128(81);
        register(&store, last, late).await.unwrap();
        assert!(scan.await.is_err());
        assert_eq!(bounded_scope(&store, root, 82).await.unwrap().last(), Some(&late));
    }

    #[tokio::test]
    async fn wrong_origin_duplicate_and_truncated_heads_cannot_seal() {
        let root = Uuid::nil();
        let other = Uuid::from_u128(1);
        let duplicate = Page { floor: 0, ordinal: 0, previous: [0; 32], children: vec![other, other] };
        let single = Page { floor: 0, ordinal: 0, previous: [0; 32], children: vec![other] };
        for bytes in [duplicate.encode(root), single.encode(other), single.encode(root).slice(..60)] {
            let store = units();
            head(root).unwrap().write(&store, bytes).await.unwrap();
            assert!(scope(&store, root).await.is_err());
        }
    }
}
