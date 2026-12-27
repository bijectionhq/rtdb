//! Two B+ trees share a publication and a free list. The pool tree maintains
//! exact counts for the departure fence. Neither root grows with the census.
//! An edit rewrites one path per tree and at most one sibling per level.
//! Only the roots may be less than half full, so a u64 slot space bounds
//! both the height and the size of the redo data even for a sparse census.

use super::*;

pub(in super::super) const CAPACITY: usize = 32;
const MIN: usize = CAPACITY / 2;
const MAX_DEPTH: u8 = 16;
pub(super) const PAGE: &[u8] = rtdb_value::format_tag::named(b"rtdb/installed-keepers-page/v4\0");

pub(super) fn page_key(db: &DbRef, slot: u64) -> String {
    logkeeper::locator::head_annex_key(db, &format!("installed-keepers-{slot:016x}"))
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct Directory {
    revision: u64,
    next: u64,
    vacancies: u64,
    free: Option<Slot>,
    segments: Option<Edge>,
    pools: Option<Edge>,
    pub(super) pending: BTreeMap<u64, Replacement>,
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Slot {
    number: u64,
    revision: u64,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, serde::Serialize)]
enum Key {
    Segment(Uuid),
    Pool(String),
}

#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Edge {
    slot: Slot,
    first: Key,
    last: Key,
    depth: u8,
    pages: u64,
    /// Number of installations, including multiplicity in the pool tree.
    count: usize,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replacement {
    pub(super) prior: Option<String>,
    pub(super) page: Page,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Page {
    revision: u64,
    node: Node,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
enum Node {
    Segments(InstalledKeepers),
    Pools(BTreeMap<String, usize>),
    Branch(Vec<Edge>),
    Free(Option<Slot>),
}

struct Address {
    number: u64,
    prior: Option<String>,
}

struct Parent {
    address: Address,
    children: Vec<Edge>,
    index: usize,
}

struct Path {
    parents: Vec<Parent>,
    address: Address,
    leaf: Node,
}

impl Installation {
    fn pool_name(&self, db: &DbRef, id: Uuid) -> Result<String, RegisterError> {
        match &self.origin {
            Origin::Preparing { expected, .. } | Origin::Withdrawn { expected } => {
                if *expected == 0 || !matches!(self.segment, InstalledSegment::Roster(_)) { return Err(malformed()); }
            }
            Origin::Closed if !matches!(self.segment, InstalledSegment::Roster(_)) => return Err(malformed()),
            Origin::Sending { expected: 0, .. } | Origin::Excluded { expected: 0 } => return Err(malformed()),
            Origin::Private { expected, previous, protection: Protection::Next { id: next, expected: version }, .. }
                if previous.is_none() || *next == id || *version == 0 || version >= expected => return Err(malformed()),
            Origin::Private { expected, turn, .. } if *expected == 0 || turn.len() != restore::TURN => return Err(malformed()),
            _ => {}
        }
        match &self.segment {
            InstalledSegment::Roster(roster) => {
                if PoolName::new(roster.pool.clone()).is_none() { return Err(malformed()); }
                Ok(roster.pool.clone())
            }
            InstalledSegment::Empty(bytes) => {
                let genesis = InstalledSegment::open(bytes, db, SegmentId(id.as_u128())).map_err(|_| malformed())?;
                Ok(genesis.db.pool.name.as_str().to_owned())
            }
        }
    }
}

impl Node {
    fn validate_segments(&self, db: &DbRef) -> Result<(), RegisterError> {
        if let Self::Segments(page) = self {
            for (&id, entry) in &page.segments { entry.pool_name(db, id)?; }
        }
        Ok(())
    }

    fn len(&self) -> usize {
        match self {
            Self::Segments(page) => page.segments.len(),
            Self::Pools(pools) => pools.len(),
            Self::Branch(children) => children.len(),
            Self::Free(_) => 0,
        }
    }

    fn split(&mut self) -> Result<Self, RegisterError> {
        let middle = self.len() / 2;
        Ok(match self {
            Self::Segments(page) => {
                let key = *page.segments.keys().nth(middle).ok_or_else(malformed)?;
                Self::Segments(InstalledKeepers { segments: page.segments.split_off(&key) })
            }
            Self::Pools(pools) => {
                let key = pools.keys().nth(middle).ok_or_else(malformed)?.clone();
                Self::Pools(pools.split_off(&key))
            }
            Self::Branch(children) => Self::Branch(children.split_off(middle)),
            Self::Free(_) => return Err(malformed()),
        })
    }

    fn append(&mut self, right: Self) -> Result<(), RegisterError> {
        let total = self.len() + right.len();
        match (&mut *self, right) {
            (Self::Segments(left), Self::Segments(mut right)) => left.segments.append(&mut right.segments),
            (Self::Pools(left), Self::Pools(mut right)) => left.append(&mut right),
            (Self::Branch(left), Self::Branch(mut right)) => left.append(&mut right),
            _ => return Err(malformed()),
        }
        if self.len() != total { return Err(malformed()); }
        Ok(())
    }
}

impl Directory {
    fn check_slot(&self, slot: Slot) -> Result<(), RegisterError> {
        if slot.number >= self.next || slot.revision == 0 || slot.revision > self.revision {
            return Err(malformed());
        }
        Ok(())
    }

    fn check_edge(&self, edge: &Edge) -> Result<(), RegisterError> {
        self.check_slot(edge.slot)?;
        let valid = match (&edge.first, &edge.last) {
            (Key::Segment(first), Key::Segment(last)) if first <= last => {
                (edge.count as u128) <= (last.as_u128() - first.as_u128()).saturating_add(1)
            }
            (Key::Pool(first), Key::Pool(last)) => first <= last
                && PoolName::new(first.clone()).is_some() && PoolName::new(last.clone()).is_some(),
            _ => false,
        };
        if !valid || edge.count == 0 || edge.depth > MAX_DEPTH || edge.pages == 0
            || edge.pages > self.next || (edge.depth == 0) != (edge.pages == 1)
        {
            return Err(malformed());
        }
        Ok(())
    }

    fn describe(&self, slot: Slot, node: &Node) -> Result<Edge, RegisterError> {
        if node.len() == 0 || node.len() > CAPACITY { return Err(malformed()); }
        let mut pages = 1u64;
        let (first, last, depth, count) = match node {
            Node::Segments(page) => {
                let first = *page.segments.keys().next().ok_or_else(malformed)?;
                let last = *page.segments.keys().next_back().ok_or_else(malformed)?;
                (Key::Segment(first), Key::Segment(last), 0, page.segments.len())
            }
            Node::Pools(pools) => {
                let first = pools.keys().next().ok_or_else(malformed)?;
                let last = pools.keys().next_back().ok_or_else(malformed)?;
                let mut count = 0usize;
                for (name, value) in pools {
                    if *value == 0 || PoolName::new(name.clone()).is_none() { return Err(malformed()); }
                    count = count.checked_add(*value).ok_or_else(malformed)?;
                }
                (Key::Pool(first.clone()), Key::Pool(last.clone()), 0, count)
            }
            Node::Branch(children) => {
                if children.len() < 2 { return Err(malformed()); }
                let first = children.first().ok_or_else(malformed)?;
                let last = children.last().ok_or_else(malformed)?;
                let mut count = 0usize;
                let mut seen = std::collections::BTreeSet::from([slot.number]);
                for (index, child) in children.iter().enumerate() {
                    self.check_edge(child)?;
                    if child.depth != first.depth || !seen.insert(child.slot.number)
                        || (index > 0 && children[index - 1].last >= child.first)
                    {
                        return Err(malformed());
                    }
                    pages = pages.checked_add(child.pages).ok_or_else(malformed)?;
                    count = count.checked_add(child.count).ok_or_else(malformed)?;
                }
                (first.first.clone(), last.last.clone(), first.depth + 1, count)
            }
            Node::Free(_) => return Err(malformed()),
        };
        let edge = Edge { slot, first, last, depth, pages, count };
        self.check_edge(&edge)?;
        Ok(edge)
    }

    pub(super) fn validate(&self, db: &DbRef) -> Result<(), RegisterError> {
        let mut accounted = self.vacancies;
        if self.segments.as_ref().map(|edge| edge.count) != self.pools.as_ref().map(|edge| edge.count)
            || self.pending.len() > 4 * CAPACITY * (MAX_DEPTH as usize + 1)
        {
            return Err(malformed());
        }
        for (root, segments) in [(&self.segments, true), (&self.pools, false)] {
            if let Some(edge) = root {
                self.check_edge(edge)?;
                if matches!(edge.first, Key::Segment(_)) != segments { return Err(malformed()); }
                accounted = accounted.checked_add(edge.pages).ok_or_else(malformed)?;
            }
        }
        if accounted != self.next || self.free.is_some() != (self.vacancies != 0) {
            return Err(malformed());
        }
        // Every staged page must be reachable through the staged paths or
        // through the prefix just pushed onto the free list.
        let mut referenced = std::collections::BTreeSet::new();
        let mut edges: Vec<_> = self.segments.iter().chain(&self.pools).map(|edge| (edge, true)).collect();
        while let Some((edge, root)) = edges.pop() {
            if !referenced.insert(edge.slot.number) { return Err(malformed()); }
            if let Some(edit) = self.pending.get(&edge.slot.number) {
                let node = &edit.page.node;
                if edge.slot.revision != self.revision || edit.page.revision != self.revision
                    || (!root && node.len() < MIN) || self.describe(edge.slot, node)? != *edge
                {
                    return Err(malformed());
                }
                node.validate_segments(db)?;
                if let Node::Branch(children) = node {
                    edges.extend(children.iter().map(|child| (child, false)));
                }
            }
        }
        let mut free = self.free;
        let mut vacancies = self.vacancies;
        while let Some(slot) = free {
            self.check_slot(slot)?;
            if !referenced.insert(slot.number) { return Err(malformed()); }
            let Some(edit) = self.pending.get(&slot.number) else { break };
            if slot.revision != self.revision || edit.page.revision != self.revision { return Err(malformed()); }
            let Node::Free(next) = &edit.page.node else { return Err(malformed()); };
            vacancies = vacancies.checked_sub(1).ok_or_else(malformed)?;
            free = *next;
        }
        if free.is_some() != (vacancies != 0) { return Err(malformed()); }
        if self.pending.keys().any(|slot| !referenced.contains(slot)) { return Err(malformed()); }
        Ok(())
    }

    pub(in super::super) fn advance(&mut self) -> Result<(), RegisterError> {
        self.revision = self.revision.checked_add(1).ok_or_else(malformed)?;
        Ok(())
    }

    pub(in super::super) fn changed(&self) -> bool { !self.pending.is_empty() }

    async fn load(
        &self, registers: &ScopedHeadRegisters, db: &DbRef, slot: Slot,
    ) -> Result<(Address, Node), RegisterError> {
        self.check_slot(slot)?;
        let (page, prior) = if let Some(edit) = self.pending.get(&slot.number) {
            (edit.page.clone(), edit.prior.clone())
        } else {
            let key = page_key(db, slot.number);
            let (bytes, tag) = registers.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
            (read_tagged_json::<Page>(PAGE, &bytes)?, Some(tag.0))
        };
        if page.revision > slot.revision { return Err(RegisterError::Busy); }
        if page.revision != slot.revision { return Err(malformed()); }
        Ok((Address { number: slot.number, prior }, page.node))
    }

    async fn read_node(
        &self, registers: &ScopedHeadRegisters, db: &DbRef, edge: &Edge, root: bool,
    ) -> Result<(Address, Node), RegisterError> {
        let (address, node) = self.load(registers, db, edge.slot).await?;
        if (!root && node.len() < MIN) || self.describe(edge.slot, &node)? != *edge {
            return Err(malformed());
        }
        node.validate_segments(db)?;
        Ok((address, node))
    }

    async fn allocate(&mut self, registers: &ScopedHeadRegisters, db: &DbRef) -> Result<Address, RegisterError> {
        if let Some(slot) = self.free {
            let (address, Node::Free(next)) = self.load(registers, db, slot).await? else { return Err(malformed()); };
            self.vacancies = self.vacancies.checked_sub(1).ok_or_else(malformed)?;
            if next.is_some() != (self.vacancies != 0) { return Err(malformed()); }
            self.free = next;
            return Ok(address);
        }
        let number = self.next;
        self.next = number.checked_add(1).ok_or_else(malformed)?;
        Ok(Address { number, prior: None })
    }

    fn stage(&mut self, address: Address, node: Node) -> Slot {
        let slot = Slot { number: address.number, revision: self.revision };
        let page = Page { revision: self.revision, node };
        self.pending.insert(slot.number, Replacement { prior: address.prior, page });
        slot
    }

    fn release(&mut self, address: Address) -> Result<(), RegisterError> {
        self.vacancies = self.vacancies.checked_add(1).ok_or_else(malformed)?;
        self.free = Some(self.stage(address, Node::Free(self.free)));
        Ok(())
    }

    fn store(&mut self, address: Address, node: Node) -> Result<Edge, RegisterError> {
        let edge = self.describe(Slot { number: address.number, revision: self.revision }, &node)?;
        self.stage(address, node);
        Ok(edge)
    }

    async fn find(
        &self, registers: &ScopedHeadRegisters, db: &DbRef, key: &Key,
    ) -> Result<Option<Path>, RegisterError> {
        let root = match key { Key::Segment(_) => &self.segments, Key::Pool(_) => &self.pools };
        let Some(mut edge) = root.clone() else { return Ok(None); };
        let mut parents = Vec::new();
        loop {
            let (address, node) = self.read_node(registers, db, &edge, parents.is_empty()).await?;
            let Node::Branch(children) = node else {
                return Ok(Some(Path { parents, address, leaf: node }));
            };
            let index = children.partition_point(|child| child.last < *key).min(children.len() - 1);
            edge = children[index].clone();
            parents.push(Parent { address, children, index });
        }
    }

    /// Underflow combines adjacent siblings. If together they exceed the
    /// capacity, divide them evenly using the same two addresses.
    async fn balance(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef,
        mut address: Address, mut node: Node, mut parents: Vec<Parent>,
    ) -> Result<Option<Edge>, RegisterError> {
        while let Some(Parent { address: parent, mut children, mut index }) = parents.pop() {
            children.remove(index);
            let mut reuse = None;
            if node.len() < MIN {
                let left = index != 0;
                if left { index -= 1; }
                let sibling = children.remove(index);
                let (mut other, mut adjacent) = self.read_node(registers, db, &sibling, false).await?;
                if left {
                    std::mem::swap(&mut address, &mut other);
                    std::mem::swap(&mut node, &mut adjacent);
                }
                node.append(adjacent)?;
                if node.len() <= CAPACITY {
                    self.release(other)?;
                } else {
                    reuse = Some(other);
                }
            }
            if node.len() > CAPACITY {
                let right = node.split()?;
                let right_address = match reuse {
                    Some(address) => address,
                    None => self.allocate(registers, db).await?,
                };
                children.insert(index, self.store(right_address, right)?);
            }
            children.insert(index, self.store(address, node)?);
            address = parent;
            node = Node::Branch(children);
        }
        if node.len() == 0 {
            self.release(address)?;
            return Ok(None);
        }
        if let Node::Branch(children) = &node {
            if children.len() == 1 {
                self.release(address)?;
                return Ok(Some(children[0].clone()));
            }
        }
        if node.len() > CAPACITY {
            let right = node.split()?;
            let sibling = self.allocate(registers, db).await?;
            let children = vec![self.store(address, node)?, self.store(sibling, right)?];
            address = self.allocate(registers, db).await?;
            node = Node::Branch(children);
        }
        self.store(address, node).map(Some)
    }

    async fn change(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, key: Key,
        update: impl FnOnce(&mut Node) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let path = self.find(registers, db, &key).await?;
        let (parents, address, mut node) = match path {
            None => {
                let empty = match key {
                    Key::Segment(_) => Node::Segments(InstalledKeepers::default()),
                    Key::Pool(_) => Node::Pools(BTreeMap::new()),
                };
                (Vec::new(), None, empty)
            }
            Some(path) => (path.parents, Some(path.address), path.leaf),
        };
        if !update(&mut node)? { return Ok(()); }
        let address = match address {
            Some(address) => address,
            None => self.allocate(registers, db).await?,
        };
        let root = self.balance(registers, db, address, node, parents).await?;
        match key {
            Key::Segment(_) => self.segments = root,
            Key::Pool(_) => self.pools = root,
        }
        Ok(())
    }

    pub(in super::super) async fn change_page(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, id: Uuid,
        change: impl FnOnce(&mut InstalledKeepers) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let pool = |page: &InstalledKeepers| page.segments.get(&id).map(|entry| entry.pool_name(db, id)).transpose();
        let mut delta = None;
        self.change(registers, db, Key::Segment(id), |node| {
            let Node::Segments(page) = node else { return Err(malformed()); };
            let prior = pool(page)?;
            if !change(page)? { return Ok(false); }
            delta = match (prior, pool(page)?) {
                (Some(name), None) => Some((name, false)),
                (None, Some(name)) => Some((name, true)),
                (Some(old), Some(new)) if old == new => None,
                _ => return Err(malformed()),
            };
            Ok(true)
        }).await?;
        let Some((name, added)) = delta else { return Ok(()); };
        self.change(registers, db, Key::Pool(name.clone()), |node| {
            let Node::Pools(pools) = node else { return Err(malformed()); };
            if added {
                let count = pools.entry(name).or_default();
                *count = count.checked_add(1).ok_or_else(malformed)?;
            } else {
                let count = pools.get_mut(&name).ok_or_else(malformed)?;
                *count = count.checked_sub(1).ok_or_else(malformed)?;
                if *count == 0 { pools.remove(&name); }
            }
            Ok(true)
        }).await
    }

    pub(in super::super) async fn forget(
        &mut self, registers: &ScopedHeadRegisters, db: &DbRef, receipts: &[KeeperJournaled<SegmentKeepers>],
    ) -> Result<(), RegisterError> {
        for receipt in receipts {
            let id = Uuid::from_u128(receipt.roster().segment.0);
            self.change_page(registers, db, id, |page| page.forget(db, &[receipt])).await?;
        }
        Ok(())
    }

    pub(in super::super) async fn clear(
        &self, registers: &ScopedHeadRegisters, db: &DbRef,
    ) -> Result<bool, RegisterError> {
        let name = db.pool.name.as_str();
        let Some(path) = self.find(registers, db, &Key::Pool(name.to_owned())).await? else { return Ok(true); };
        let Node::Pools(pools) = path.leaf else { return Err(malformed()); };
        Ok(!pools.contains_key(name))
    }

    pub(in super::super) async fn entries(
        &self, registers: &ScopedHeadRegisters, db: &DbRef, after: Option<DepartureCursor>, limit: usize, only: Option<Uuid>,
    ) -> Result<(Vec<(Uuid, Installation)>, Option<DepartureCursor>), RegisterError> {
        let Some(root) = &self.segments else { return Ok((Vec::new(), None)); };
        let Key::Segment(last) = &root.last else { return Err(malformed()); };
        let remaining = after.map_or(root.count, |cursor| cursor.remaining);
        let mut batch = Vec::new();
        if limit == 0 { return Err(malformed()); }
        let mut lower = only.unwrap_or_else(|| after.map_or(Uuid::nil(), |cursor| {
            Uuid::from_u128(cursor.after.as_u128().saturating_add(1))
        }));
        while lower <= *last {
            let path = self.find(registers, db, &Key::Segment(lower)).await?.ok_or_else(malformed)?;
            let Node::Segments(mut page) = path.leaf else { return Err(malformed()); };
            if let Some(id) = only {
                return Ok((page.segments.remove_entry(&id).into_iter().collect(), None));
            }
            let previous = lower;
            for (id, entry) in page.segments {
                if id < lower { continue; }
                batch.push((id, entry));
                if batch.len() == remaining || id == *last { return Ok((batch, None)); }
                if batch.len() == limit {
                    let next = DepartureCursor { after: id, remaining: remaining - batch.len() };
                    return Ok((batch, Some(next)));
                }
                lower = Uuid::from_u128(id.as_u128().checked_add(1).ok_or_else(malformed)?);
            }
            if previous == lower { return Err(malformed()); }
        }
        Ok((batch, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::super::tests::{db, insert, segment};
    use rtdb_log_release::keeper_journaled;

    #[tokio::test]
    async fn the_fence_refuses_a_directory_that_cannot_account_for_its_slots() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=33 { insert(&registers, &db, id, "p1").await; }
        let (mut directory, tag) = registers.directory(&db).await.unwrap();
        directory.next += 1;
        assert!(directory.validate(&db).is_err());
        directory.next -= 1;
        let pools = directory.pools.clone().unwrap();
        directory.pools.as_mut().unwrap().slot = directory.segments.as_ref().unwrap().slot;
        assert!(directory.validate(&db).is_err());
        directory.pools = Some(pools);
        for value in [0, CAPACITY, usize::MAX] {
            directory.segments.as_mut().unwrap().count = value;
            assert!(directory.validate(&db).is_err());
        }
        registers.write_directory(&db, &directory, tag).await.unwrap().unwrap();
        assert!(registers.installations_clear(&db).await.is_err());
        assert_eq!(registers.installed_keepers(&db).await, Err(Refusal::Corrupted));
    }

    #[tokio::test]
    async fn a_split_is_visible_before_all_slots_land_and_the_next_writer_finishes_it() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=32 { insert(&registers, &db, id, "p1").await; }
        let (mut draft, tag) = registers.edit_directory(&db).await.unwrap();
        draft.advance().unwrap();
        let id = Uuid::from_u128(33);
        draft.change_page(&registers, &db, id, |page| {
            Ok(page.segments.insert(id, segment("p2", 33)).is_none())
        }).await.unwrap();
        assert_eq!(draft.pending.len(), 4);
        let published = registers.write_directory(&db, &draft, tag).await.unwrap().unwrap();
        assert_eq!(registers.installed_keepers(&db).await.unwrap().len(), 33);
        let (&slot, first) = draft.pending.first_key_value().unwrap();
        assert!(registers.install_page(&db, slot, first).await.unwrap());
        let installed = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(installed.len(), 33);
        let receipts: Vec<_> = installed.into_iter().map(keeper_journaled).collect();
        for batch in receipts.chunks(CAPACITY) {
            registers.hand_over_installed(&db, batch).await.unwrap();
        }
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
        insert(&registers, &db, 99, "p1").await;
        let (current, _) = registers.directory(&db).await.unwrap();
        assert!(current.pending.is_empty());
        assert_eq!(current.next, draft.next, "reused two vacancies");
        assert!(registers.finish_pages(&db, draft, published).await.unwrap().is_none());
        let retained = registers.installed_keepers(&db).await.unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].segment, SegmentId(99));
    }

    #[tokio::test]
    async fn an_interrupted_last_removal_publishes_an_empty_root_and_reuses_both_slots() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        insert(&registers, &db, u128::MAX, "p1").await;
        let (stale, _) = registers.directory(&db).await.unwrap();
        let roster = registers.installed_keepers(&db).await.unwrap().pop().unwrap();
        let (mut draft, tag) = registers.edit_directory(&db).await.unwrap();
        draft.advance().unwrap();
        draft.forget(&registers, &db, &[keeper_journaled(roster)]).await.unwrap();
        assert_eq!(draft.vacancies, 2);
        let published = registers.write_directory(&db, &draft, tag).await.unwrap().unwrap();
        assert!(registers.installed_keepers(&db).await.unwrap().is_empty());
        insert(&registers, &db, 1, "p2").await;
        assert!(registers.finish_pages(&db, draft, published).await.unwrap().is_none());
        let (current, _) = registers.directory(&db).await.unwrap();
        assert_eq!((current.next, current.vacancies), (2, 0));
        assert!(matches!(stale.entries(&registers, &db, None, 1, None).await, Err(RegisterError::Busy)));
        assert!(registers.installations_clear(&db).await.unwrap());
        assert_eq!(registers.installed_keepers(&db).await.unwrap()[0].segment, SegmentId(1));
    }

    #[tokio::test]
    async fn many_pools_and_segments_split_and_collapse_without_skipping_a_terminal_page() {
        let counted = logkeeper_testkit::CountingRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let registers = ScopedHeadRegisters::new(counted.clone());
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        for id in 1..=545 {
            insert(&registers, &db, id, &format!("p{id}")).await;
        }
        let (directory, _) = registers.directory(&db).await.unwrap();
        assert_eq!(directory.segments.unwrap().depth, 2);
        assert!(directory.pools.unwrap().depth >= 1);
        counted.counts.take();
        assert!(!registers.installations_clear(&db).await.unwrap());
        assert!(counted.counts.take()["annex_get"] <= 4);
        let mut after = None;
        let mut expected = 1;
        loop {
            let (page, next) = registers.terminal_roster_page(&db, after).await.unwrap();
            assert!(page.len() <= CAPACITY);
            for kept in &page {
                assert_eq!(kept.segment, SegmentId(expected));
                expected += 1;
            }
            let receipts: Vec<_> = page.into_iter().map(keeper_journaled).collect();
            registers.hand_over_installed(&db, &receipts).await.unwrap();
            assert!(registers.installations_clear(&db).await.unwrap());
            if next.is_none() { break; }
            after = next;
        }
        assert_eq!(expected, 546);
        let (empty, _) = registers.directory(&db).await.unwrap();
        assert!(empty.segments.is_none() && empty.pools.is_none());
        let mut slots = std::collections::BTreeSet::new();
        let mut current = empty.free;
        while let Some(slot) = current {
            assert!(slots.insert(slot.number));
            let (_, Node::Free(next)) = empty.load(&registers, &db, slot).await.unwrap() else { panic!() };
            current = next;
        }
        assert_eq!(slots.len() as u64, empty.next);
    }

    #[tokio::test]
    async fn a_stale_directory_cannot_read_the_replacement_occupant_of_its_slot() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = db();
        registers.provision_installed_keepers(&db).await.unwrap();
        insert(&registers, &db, 7, "p1").await;
        let (stale, _) = registers.directory(&db).await.unwrap();
        insert(&registers, &db, 8, "p2").await;
        assert!(matches!(stale.entries(&registers, &db, None, 1, None).await, Err(RegisterError::Busy)));
        assert_eq!(registers.installed_keepers(&db).await.unwrap().len(), 2);
    }
}
