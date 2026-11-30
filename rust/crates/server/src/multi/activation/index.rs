use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_stream_journal::{Journal, JournalError, Lsn, StreamId};
use rtdb_types::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{ATTEMPTS, control, corrupt, journal_error, unavailable};

pub(super) type Key = [u8; 32];

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Link {
    position: Lsn,
    slot: u16,
    floor: Lsn,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Branch {
    bit: u8,
    separator: Key,
    low: Link,
    high: Link,
}

impl Branch {
    fn child(self, key: Key) -> Link {
        if key < self.separator { self.low } else { self.high }
    }

    fn sibling(self, key: Key) -> Link {
        if key < self.separator { self.high } else { self.low }
    }

    fn replace(self, key: Key, replacement: Link) -> Self {
        if key < self.separator { Self { low: replacement, ..self } }
        else { Self { high: replacement, ..self } }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
enum Node {
    Leaf { key: Key, value: Lsn },
    Branch(Branch),
}

impl Node {
    fn floor(self) -> Lsn {
        match self {
            Self::Leaf { value, .. } => value,
            Self::Branch(branch) => branch.low.floor.min(branch.high.floor),
        }
    }
}

/// A compressed binary trie. Each commit saves the changed path and its root
/// in the same record as the value, so a failed append publishes neither.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Index {
    root: Option<Link>,
    nodes: Vec<Node>,
}

pub(super) trait Indexed: DeserializeOwned {
    fn index(&self) -> &Index;
}

pub(super) struct Reader<'a, R> {
    journal: &'a dyn Journal,
    stream: StreamId,
    head: Lsn,
    committed_head: Lsn,
    journal_floor: Lsn,
    root: Option<Link>,
    select: fn(&R) -> &Index,
    records: BTreeMap<Lsn, (R, Bytes)>,
}

#[derive(Default)]
struct Path {
    branches: Vec<(Link, Branch)>,
    leaf: Option<(Link, Key, Lsn)>,
}

impl<'a, R: Indexed> Reader<'a, R> {
    pub(super) async fn open(journal: &'a dyn Journal, stream: StreamId, head: Lsn) -> Result<Self> {
        Self::open_index(journal, stream, head, R::index).await
    }

    pub(super) async fn open_index(
        journal: &'a dyn Journal, stream: StreamId, head: Lsn, select: fn(&R) -> &Index,
    ) -> Result<Self> {
        let mut reader = Self {
            journal, stream, head, committed_head: head, journal_floor: Lsn(1), root: None,
            select, records: BTreeMap::new(),
        };
        if head.0 != 0 {
            reader.root = select(&reader.record(head).await?.0).root;
        }
        Ok(reader)
    }

    pub(super) async fn record(&mut self, position: Lsn) -> Result<&(R, Bytes)> {
        if position.0 == 0 || position > self.head { return Err(corrupt()); }
        if !self.records.contains_key(&position) {
            let page = control::read_through(self.journal, self.stream, position, 1, self.committed_head, ATTEMPTS)
                .await.map_err(|error| match error {
                    JournalError::Trimmed { .. } => unavailable(),
                    error => journal_error(error),
                })?;
            let [(at, bytes)] = page.records.as_slice() else { return Err(corrupt()); };
            if *at != position { return Err(corrupt()); }
            self.journal_floor = self.journal_floor.max(page.floor);
            let record = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
            self.records.insert(position, (record, bytes.clone()));
        }
        Ok(&self.records[&position])
    }

    async fn node(&mut self, link: Link, prior_bit: Option<u8>) -> Result<Node> {
        let select = self.select;
        let nodes = &select(&self.record(link.position).await?.0).nodes;
        let node = *nodes.get(usize::from(link.slot)).ok_or_else(corrupt)?;
        if link.floor.0 == 0 || link.floor > link.position || link.floor != node.floor() {
            return Err(corrupt());
        }
        match node {
            Node::Leaf { value, .. } if value.0 == 0 || value > link.position => return Err(corrupt()),
            Node::Branch(branch) if prior_bit.is_some_and(|bit| bit >= branch.bit)
                || branch.low == branch.high
                || [branch.low, branch.high].into_iter().any(|child| {
                    (child.position, child.slot) >= (link.position, link.slot)
                }) => return Err(corrupt()),
            _ => (),
        }
        Ok(node)
    }

    async fn path(&mut self, key: Key) -> Result<Path> {
        let (mut link, mut prior_bit) = (self.root, None);
        let mut path = Path::default();
        while let Some(at) = link {
            match self.node(at, prior_bit).await? {
                Node::Leaf { key, value } => {
                    path.leaf = Some((at, key, value));
                    break;
                }
                Node::Branch(branch) => {
                    link = Some(branch.child(key));
                    prior_bit = Some(branch.bit);
                    path.branches.push((at, branch));
                }
            }
        }
        Ok(path)
    }

    pub(super) async fn get(&mut self, key: Key) -> Result<Option<Lsn>> {
        Ok(self.path(key).await?.leaf.filter(|(_, found, _)| *found == key).map(|(_, _, value)| value))
    }

    pub(super) fn discard_through(&self) -> Option<Lsn> {
        let floor = self.root.map_or(self.head, |root| root.floor);
        (floor > self.journal_floor).then(|| Lsn(floor.0 - 1))
    }

    pub(super) fn oldest(&self) -> Option<Lsn> { self.root.map(|root| root.floor) }

    pub(super) fn stage(&mut self, record: R, bytes: Bytes) -> Result<()> {
        self.head = next(self.head)?;
        self.root = (self.select)(&record).root;
        self.records.insert(self.head, (record, bytes));
        Ok(())
    }

    pub(super) async fn values_after(&mut self, after: Option<Key>, limit: usize) -> Result<Vec<(Key, Lsn)>> {
        let mut values = Vec::new();
        let mut visit: Vec<_> = self.root.map(|root| (root, after, None)).into_iter().collect();
        while let Some((link, after, prior_bit)) = visit.pop() {
            if values.len() == limit { break; }
            match self.node(link, prior_bit).await? {
                Node::Leaf { key, value } if after.is_none_or(|after| key > after) => values.push((key, value)),
                Node::Leaf { .. } => (),
                Node::Branch(branch) => {
                    let bit = Some(branch.bit);
                    if after.is_some_and(|after| after >= branch.separator) {
                        visit.push((branch.high, after, bit));
                    } else {
                        visit.push((branch.high, None, bit));
                        visit.push((branch.low, after, bit));
                    }
                }
            }
        }
        Ok(values)
    }

    pub(super) async fn insert(&mut self, key: Key) -> Result<Option<Index>> {
        let path = self.path(key).await?;
        let position = next(self.head)?;
        let mut index = Index::default();
        let inserted = index.push(position, Node::Leaf { key, value: position })?;
        let Some((found_at, found, _)) = path.leaf else {
            index.root = Some(inserted);
            return Ok(Some(index));
        };
        let Some(bit) = differing_bit(key, found) else { return Ok(None); };
        let split = path.branches.partition_point(|(_, branch)| branch.bit < bit);
        let other = path.branches.get(split).map_or(found_at, |(at, _)| *at);
        let separator = separator(key, bit);
        let (low, high) = if key < separator { (inserted, other) } else { (other, inserted) };
        let branch = index.push(position, Node::Branch(Branch { bit, separator, low, high }))?;
        index.replace_path(position, key, &path.branches[..split], branch)?;
        Ok(Some(index))
    }

    pub(super) async fn remove(&mut self, key: Key) -> Result<Option<Index>> {
        let mut path = self.path(key).await?;
        if path.leaf.is_none_or(|(_, found, _)| found != key) { return Ok(None); }
        let mut index = Index::default();
        if let Some((_, parent)) = path.branches.pop() {
            index.replace_path(next(self.head)?, key, &path.branches, parent.sibling(key))?;
        }
        Ok(Some(index))
    }

    pub(super) async fn relocate(&mut self, key: Key, from: Lsn) -> Result<Index> {
        let path = self.path(key).await?;
        if path.leaf.is_none_or(|(_, found, value)| found != key || value != from) {
            return Err(corrupt());
        }
        let position = next(self.head)?;
        let mut index = Index::default();
        let replacement = index.push(position, Node::Leaf { key, value: position })?;
        index.replace_path(position, key, &path.branches, replacement)?;
        Ok(index)
    }
}

impl Index {
    pub(super) fn is_empty(&self) -> bool { self.root.is_none() }

    pub(super) fn carry(&self) -> Self { Self { root: self.root, nodes: Vec::new() } }

    fn push(&mut self, position: Lsn, node: Node) -> Result<Link> {
        let slot = self.nodes.len().try_into().map_err(|_| corrupt())?;
        self.nodes.push(node);
        Ok(Link { position, slot, floor: node.floor() })
    }

    fn replace_path(&mut self, position: Lsn, key: Key, path: &[(Link, Branch)], mut replacement: Link) -> Result<()> {
        for (_, branch) in path.iter().rev() {
            replacement = self.push(position, Node::Branch(branch.replace(key, replacement)))?;
        }
        self.root = Some(replacement);
        Ok(())
    }
}

fn next(position: Lsn) -> Result<Lsn> { position.0.checked_add(1).map(Lsn).ok_or_else(corrupt) }

fn differing_bit(left: Key, right: Key) -> Option<u8> {
    let (index, difference) = left.into_iter().zip(right).map(|(left, right)| left ^ right)
        .enumerate().find(|(_, difference)| *difference != 0)?;
    Some((index * 8 + difference.leading_zeros() as usize) as u8)
}

fn separator(mut key: Key, bit: u8) -> Key {
    let index = usize::from(bit / 8);
    let mask = 1 << (7 - bit % 8);
    key[index] = (key[index] & !(mask - 1)) | mask;
    key[index + 1..].fill(0);
    key
}
