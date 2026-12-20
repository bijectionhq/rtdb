//! A permanent register per parent. Its value is the newest page itself.
//! Only a full page can become a predecessor, so racing rollovers publish
//! identical bytes at the same ordinal, even if neither helper wins the CAS.

use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, object::sha256};
use rtdb_unit_store::passthrough::{Passthrough, Register, framed, unframed};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};
use uuid::Uuid;

use super::{CHILD_PAGE_SIZE, MAX_CLOSURE_MEMBERS, malformed, reach_limit};

const FORMAT: u8 = 1;
const READS_PER_TURN: usize = 128;

fn head(parent: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/history/head", parent.simple()))?)
}

fn block(parent: Uuid, ordinal: u64) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/history/{ordinal}", parent.simple()))?)
}

struct Page {
    ordinal: u64,
    previous: [u8; 32],
    children: Vec<Uuid>,
}

impl Page {
    fn encode(&self, parent: Uuid) -> Bytes {
        let mut body = Vec::with_capacity(56 + 16 * self.children.len());
        body.extend_from_slice(parent.as_bytes());
        body.extend_from_slice(&self.ordinal.to_be_bytes());
        body.extend_from_slice(&self.previous);
        for child in &self.children {
            body.extend_from_slice(child.as_bytes());
        }
        framed(FORMAT, &body)
    }

    fn open(parent: Uuid, bytes: &[u8]) -> Result<Self> {
        let body = unframed(bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A historical edge page")?;
        let (origin, body) = body.split_first_chunk::<16>().ok_or_else(malformed)?;
        let (ordinal, body) = body.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (previous, body) = body.split_first_chunk::<32>().ok_or_else(malformed)?;
        let (children, rest) = body.as_chunks::<16>();
        let ordinal = u64::from_be_bytes(*ordinal);
        if origin != parent.as_bytes() || !rest.is_empty() || !(1..=CHILD_PAGE_SIZE).contains(&children.len())
            || (ordinal == 0) != (*previous == [0; 32])
        {
            return Err(malformed());
        }
        Ok(Self { ordinal, previous: *previous, children: children.iter().copied().map(Uuid::from_bytes).collect() })
    }

    async fn predecessor(&self, store: &UnitStore, parent: Uuid) -> Result<Self> {
        let ordinal = self.ordinal.checked_sub(1).ok_or_else(malformed)?;
        let (bytes, _) = store.get_tagged(block(parent, ordinal)?.key()).await?.ok_or_else(malformed)?;
        if sha256(&bytes) != self.previous { return Err(malformed()); }
        let page = Self::open(parent, &bytes)?;
        if page.ordinal != ordinal || page.children.len() != CHILD_PAGE_SIZE { return Err(malformed()); }
        Ok(page)
    }
}

pub(super) async fn register(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    let entry = head(parent)?;
    let mut backoff = store.cas_backoff();
    let mut remaining = READS_PER_TURN;
    loop {
        backoff.wait().await;
        charge(&mut remaining).await;
        let Some((bytes, tag)) = store.get_tagged(entry.key()).await? else {
            let first = Page { ordinal: 0, previous: [0; 32], children: vec![child] };
            if matches!(store.create(entry.key(), first.encode(parent)).await?, CreateOutcome::Created(_)) {
                return Ok(());
            }
            continue;
        };
        let mut tail = Page::open(parent, &bytes)?;
        if tail.children.contains(&child) { return Ok(()); }
        if tail.ordinal != 0 {
            charge(&mut remaining).await;
            let mut page = tail.predecessor(store, parent).await?;
            loop {
                if page.children.contains(&child) { return Ok(()); }
                if page.ordinal == 0 { break; }
                charge(&mut remaining).await;
                page = page.predecessor(store, parent).await?;
            }
        }
        if tail.children.len() == CHILD_PAGE_SIZE {
            block(parent, tail.ordinal)?.write(store, bytes.clone()).await?;
            tail = Page {
                ordinal: tail.ordinal.checked_add(1).ok_or_else(reach_limit)?,
                previous: sha256(&bytes),
                children: Vec::new(),
            };
        }
        tail.children.push(child);
        if matches!(store.replace(entry.key(), &tag, tail.encode(parent)).await?, ReplaceOutcome::Replaced(_)) {
            return Ok(());
        }
    }
}

/// The calling future owns the continuation, including its store borrow and
/// root. Cancellation drops all progress. No cursor crosses a replacement.
pub(super) async fn scope(store: &UnitStore, root: Uuid) -> Result<Vec<Uuid>> {
    bounded_scope(store, root, 2 * MAX_CLOSURE_MEMBERS).await
}

async fn bounded_scope(store: &UnitStore, root: Uuid, capacity: usize) -> Result<Vec<Uuid>> {
    if capacity == 0 { return Err(reach_limit()); }
    // The last parent visit that named each identity doubles as the
    // duplicate check across all pages of that parent. Zero means no edge.
    let mut pending = BTreeMap::from([(root, 0usize)]);
    let mut observed = BTreeMap::<Uuid, (Option<Tag>, usize)>::new();
    let mut remaining = READS_PER_TURN;
    while let Some((parent, last)) = pending.pop_first() {
        charge(&mut remaining).await;
        let Some((bytes, tag)) = store.get_tagged(head(parent)?.key()).await? else {
            observed.insert(parent, (None, last));
            continue;
        };
        observed.insert(parent, (Some(tag), last));
        let visit = observed.len();
        let mut page = Page::open(parent, &bytes)?;
        loop {
            for &child in page.children.iter().rev() {
                let stamp = if let Some((_, stamp)) = observed.get_mut(&child) {
                    stamp
                } else if let Some(stamp) = pending.get_mut(&child) {
                    stamp
                } else {
                    if pending.len() + visit == capacity { return Err(reach_limit()); }
                    pending.insert(child, visit);
                    continue;
                };
                if *stamp == visit { return Err(malformed()); }
                *stamp = visit;
            }
            if page.ordinal == 0 { break; }
            charge(&mut remaining).await;
            page = page.predecessor(store, parent).await?;
        }
    }
    // All intervals overlap at the end of discovery. Even a leaf's absent
    // register must still be absent at its second read.
    let mut result = Vec::with_capacity(observed.len() - 1);
    for (parent, (generation, _)) in observed {
        charge(&mut remaining).await;
        if store.get_tagged(head(parent)?.key()).await?.map(|(_, tag)| tag) != generation {
            return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
                "The historical custody inventory changed during traversal"));
        }
        if parent != root { result.push(parent); }
    }
    Ok(result)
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
    use rtdb_unit_store::memory::units;
    use uuid::Uuid;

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
        register(&store, root, leaves[CHILD_PAGE_SIZE]).await.unwrap();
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
        let full = Page { ordinal: 0, previous: [0; 32], children }.encode(root);
        let tail = Page { ordinal: 1, previous: super::sha256(&full), children: vec![Uuid::from_u128(1)] };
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
        let duplicate = Page { ordinal: 0, previous: [0; 32], children: vec![other, other] };
        let single = Page { ordinal: 0, previous: [0; 32], children: vec![other] };
        for bytes in [duplicate.encode(root), single.encode(other), single.encode(root).slice(..60)] {
            let store = units();
            head(root).unwrap().write(&store, bytes).await.unwrap();
            assert!(scope(&store, root).await.is_err());
        }
    }
}
