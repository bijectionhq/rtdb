use std::convert::Infallible;
use std::sync::{Arc, OnceLock};

use {rtdb_value::{error::{Anomaly, Result}, id::{Iid, IidReader}}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};

use super::leaf_find_step::rows_of_iid;
use super::insert_step::{insert_row, insert_rows, Insert, Node, Opened};
use super::leaf_sort_step::{merge_pending_rows, KeyedRow};
use super::leaf_split_step::SplitContents;
use super::walk_step::{nodes_of, Listed};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrieConfig { log_limit: usize, page_limit: usize }

impl TrieConfig {
    pub fn new(log_limit: usize, page_limit: usize) -> Result<Self> {
        if log_limit == 0 || page_limit == 0 {
            return Err(Anomaly::from_code(crate::errors::TRIE_LIMITS, "Trie log and page limits must be positive"));
        }
        Ok(Self { log_limit, page_limit })
    }
    pub fn log_limit(self) -> usize { self.log_limit }
    pub fn page_limit(self) -> usize { self.page_limit }
}
impl Default for TrieConfig { fn default() -> Self { Self { log_limit: 64, page_limit: 1024 } } }

#[derive(Debug)]
pub struct Leaf {
    path: Vec<u8>,
    data: Arc<[u32]>,
    log: Box<[u32]>,
    sorted: OnceLock<Arc<[u32]>>,
}

impl Leaf {
    fn empty() -> Self { Self::new(Vec::new(), Arc::from([]), Box::default()) }
    fn new(path: Vec<u8>, data: Arc<[u32]>, log: Box<[u32]>) -> Self { Self { path, data, log, sorted: OnceLock::new() } }
    /// The buckets from the root down to this leaf.
    pub fn path(&self) -> &[u8] { &self.path }
    pub fn len(&self) -> usize { self.data.len() + self.log.len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    pub fn data(&self) -> &[u32] { &self.data }
    pub fn pending(&self) -> &[u32] { &self.log }

    pub fn sorted_rows<R: IidReader + ?Sized>(&self, reader: &R) -> Result<Arc<[u32]>> {
        if self.log.is_empty() { return Ok(Arc::clone(&self.data)); }
        if let Some(sorted) = self.sorted.get() { return Ok(Arc::clone(sorted)); }
        let merged: Arc<[u32]> = self.merge_rows(reader)?.into();
        let _ = self.sorted.set(Arc::clone(&merged));
        Ok(merged)
    }

    /// The log's rows with their IIDs, read once for every IID [`Self::rows_of`] is asked for.
    pub fn keyed_pending<R: IidReader + ?Sized>(&self, reader: &R) -> Result<Vec<KeyedRow>> {
        self.log.iter().map(|&row| Ok(KeyedRow(reader.iid(row)?.0, row))).collect()
    }

    /// The rows of `iid`, newest first. `pending` is [`Self::keyed_pending`].
    pub fn rows_of<R: IidReader + ?Sized>(&self, pending: &[KeyedRow], iid: Iid, reader: &R) -> Result<Vec<u32>> {
        rows_of_iid(&self.data, pending, &iid.0, |row| reader.iid(row).map(|iid| iid.0))
    }

    /// Copies and orders rows in the caller's budget without consulting or populating the shared leaf cache.
    pub fn sorted_rows_in<R: IidReader + ?Sized>(&self, reader: &R, memory: &Arc<MemoryBudget>) -> Result<(Vec<u32>, Arc<MemoryReservation>)> {
        let overflow = || Anomaly::from_code(crate::errors::TRIE_SORT_ALLOCATION, "Trie sorting allocation exceeds addressable memory");
        let bytes = self.len().checked_mul(std::mem::size_of::<u32>()).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(overflow)?;
        let retained = memory.reserve(bytes)?;
        if self.log.is_empty() { return Ok((self.data.to_vec(), retained)); }
        let scratch = self.log.len().checked_mul(std::mem::size_of::<KeyedRow>() + std::mem::size_of::<u32>())
            .and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?;
        let _scratch = memory.reserve(scratch)?;
        Ok((self.merge_rows(reader)?, retained))
    }

    fn merge_rows<R: IidReader + ?Sized>(&self, reader: &R) -> Result<Vec<u32>> {
        merge_pending_rows(&self.data, self.log.iter().copied(), |row| reader.iid(row).map(|iid| iid.0))
    }
}

#[derive(Debug)]
pub enum TrieNode {
    Branch { path: Vec<u8>, children: [Option<Arc<TrieNode>>; 4] },
    Leaf(Leaf),
}

impl TrieNode {
    /// The buckets from the root down to this node.
    pub fn path(&self) -> &[u8] { match self { Self::Branch { path, .. } => path, Self::Leaf(leaf) => leaf.path() } }
    fn try_visit_leaves<'a, E>(
        &'a self, visit: &mut impl FnMut(&'a Leaf) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        match self {
            Self::Leaf(leaf) => visit(leaf),
            Self::Branch { children, .. } => {
                for child in children.iter().flatten() {
                    child.try_visit_leaves(visit)?;
                }
                Ok(())
            }
        }
    }
}

/// A node as a file stores it. A branch names each child by its place in [`MemoryHashTrie::stored_order`].
pub enum StoredNode<'a> {
    Leaf(&'a Leaf),
    Branch([Option<usize>; 4]),
}

#[derive(Clone, Debug)]
pub struct MemoryHashTrie { root: Arc<TrieNode>, config: TrieConfig }

impl MemoryHashTrie {
    pub fn new(config: TrieConfig) -> Self { Self { root: Arc::new(TrieNode::Leaf(Leaf::empty())), config } }
    pub fn root(&self) -> &Arc<TrieNode> { &self.root }
    pub fn config(&self) -> TrieConfig { self.config }

    /// Visits borrowed leaves in depth-first bucket order and stops at the first visitor error.
    /// The visitor also receives empty leaf nodes.
    pub fn try_visit_leaves<'a, E>(
        &'a self, mut visit: impl FnMut(&'a Leaf) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.root.try_visit_leaves(&mut visit)
    }

    /// Every node once: the leaves in bucket order, each child before its branch, and the root last.
    #[allow(clippy::unreachable, reason = "`nodes_of` lists as a leaf only a node that opens as one.")]
    pub fn stored_order(&self) -> impl Iterator<Item = StoredNode<'_>> {
        nodes_of(&self.root).into_iter().map(|node| match node {
            Listed::Leaf(node) => {
                let TrieNode::Leaf(leaf) = node.as_ref() else { unreachable!("a listed leaf is a leaf") };
                StoredNode::Leaf(leaf)
            }
            Listed::Branch(children) => StoredNode::Branch(children),
        })
    }

    pub fn leaves(&self) -> Vec<&Leaf> {
        let mut leaves = Vec::new();
        let Ok(()) = self.try_visit_leaves::<Infallible>(|leaf| {
            leaves.push(leaf);
            Ok(())
        });
        leaves
    }

    pub fn add<R: IidReader + ?Sized>(&self, reader: &R, row: u32) -> Result<Self> { self.add_all(reader, &[row]) }

    pub fn add_all<R: IidReader + ?Sized>(&self, reader: &R, rows: &[u32]) -> Result<Self> {
        self.add_rows(reader, rows.iter().copied())
    }

    /// Returns a trie with the indexes in `start..start + count` added.
    /// A zero count returns a clone that shares this root.
    ///
    /// # Errors
    ///
    /// An exclusive end outside `u32` returns `rtdb/trie-row-overflow` before any IID lookup.
    /// Reader errors propagate.
    pub fn add_range<R: IidReader + ?Sized>(&self, reader: &R, start: u32, count: u32) -> Result<Self> {
        let end = start.checked_add(count).ok_or_else(|| Anomaly::from_code(crate::errors::TRIE_ROW_OVERFLOW, "Trie row range exceeds u32"))?;
        self.add_rows(reader, start..end)
    }

    fn add_rows<R: IidReader + ?Sized>(&self, reader: &R, mut rows: impl ExactSizeIterator<Item = u32>) -> Result<Self> {
        if rows.len() == 0 { return Ok(self.clone()); }
        let insert = Insert {
            read_iid: |row: u32| reader.iid(row).map(|iid| iid.0),
            depth_error: || Anomaly::from_code(crate::errors::TRIE_DEPTH, "IID bucketing exceeds 128 bits"),
            size_error: || Anomaly::from_code(crate::errors::TRIE_SIZE, "Trie row count overflow"),
            store: stored,
            log_limit: self.config.log_limit,
            page_limit: self.config.page_limit,
        };
        if rows.len() == 1 && let Some(row) = rows.next() {
            let iid = reader.iid(row)?;
            return Ok(Self { root: insert_row(&self.root, row, &iid.0, insert)?, config: self.config });
        }
        Ok(Self { root: insert_rows(&self.root, rows.collect(), insert)?, config: self.config })
    }

    pub fn sorted_rows<R: IidReader + ?Sized>(&self, reader: &R) -> Result<Vec<u32>> {
        let mut rows = Vec::new();
        for leaf in self.leaves() { rows.extend_from_slice(&leaf.sorted_rows(reader)?); }
        Ok(rows)
    }
}

impl Default for MemoryHashTrie { fn default() -> Self { Self::new(TrieConfig::default()) } }

/// The constructors give back the layer they are given, which is all that [`super::insert_step`] asks of a tree.
impl Node for Arc<TrieNode> {
    fn buckets(&self) -> &[u8] { self.path() }

    fn open(&self) -> Opened<'_, Self> {
        match self.as_ref() {
            TrieNode::Leaf(leaf) => Opened::Leaf { data: &leaf.data, log: &leaf.log },
            TrieNode::Branch { children, .. } => Opened::Branch(children),
        }
    }

    #[allow(clippy::unreachable, reason = "`insert_step` logs a row only in a node that opened as a leaf.")]
    fn logged(&self, log: Vec<u32>) -> Self {
        let TrieNode::Leaf(leaf) = self.as_ref() else { unreachable!("a branch has no log") };
        Arc::new(TrieNode::Leaf(Leaf::new(leaf.path.clone(), Arc::clone(&leaf.data), log.into_boxed_slice())))
    }

    #[allow(clippy::unreachable, reason = "`insert_step` regrows only a node that opened as a branch.")]
    fn regrown(&self, next: [Option<Self>; 4]) -> Self {
        let TrieNode::Branch { path, children } = self.as_ref() else { unreachable!("a leaf has no children") };
        let mut children = children.clone();
        for (child, next) in children.iter_mut().zip(next) {
            if next.is_some() { *child = next; }
        }
        Arc::new(TrieNode::Branch { path: path.clone(), children })
    }
}

/// The node at `path` with these ordered rows, or these children.
fn stored(path: Vec<u8>, contents: SplitContents<Arc<TrieNode>>) -> Arc<TrieNode> {
    Arc::new(match contents {
        SplitContents::Leaf(rows) => TrieNode::Leaf(Leaf::new(path, rows.into(), Box::default())),
        SplitContents::Branch(children) => TrieNode::Branch { path, children },
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    fn iid(value: u32) -> Iid {
        let mut iid = [0; 16];
        iid[..4].copy_from_slice(&value.to_be_bytes());
        Iid(iid)
    }

    /// A trie of one leaf that holds `rows`, which are in leaf order, and no pending row.
    fn settled(config: TrieConfig, rows: Vec<u32>) -> MemoryHashTrie {
        MemoryHashTrie { root: stored(Vec::new(), SplitContents::Leaf(rows)), config }
    }

    #[test]
    fn failed_merge_lookup_can_be_retried_before_the_leaf_is_cached() {
        struct Reader<'a> {
            iids: &'a [Iid],
            rejected: Option<u32>,
            visited: RefCell<Vec<u32>>,
        }

        impl IidReader for Reader<'_> {
            fn iid(&self, row: u32) -> Result<Iid> {
                self.visited.borrow_mut().push(row);
                if self.rejected == Some(row) {
                    return Err(Anomaly::from_code(rtdb_value::error::Code::new("test/iid-read", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "IID lookup failed"));
                }
                self.iids.iid(row)
            }
        }

        let iids = [iid(1), iid(3), iid(2)];
        let trie = settled(TrieConfig::new(4, 4).unwrap(), vec![0, 1])
            .add(&iids[..], 2).unwrap();
        let mut reader = Reader { iids: &iids, rejected: Some(0), visited: RefCell::new(Vec::new()) };

        assert_eq!(trie.sorted_rows(&reader).unwrap_err().code.name, "test/iid-read");
        assert_eq!(reader.visited.get_mut().as_slice(), &[2, 0]);

        reader.rejected = None;
        assert_eq!(trie.sorted_rows(&reader).unwrap(), [0, 2, 1]);

        reader.rejected = Some(0);
        reader.visited.get_mut().clear();
        assert_eq!(trie.sorted_rows(&reader).unwrap(), [0, 2, 1]);
        assert!(reader.visited.get_mut().is_empty());
    }

    #[test]
    fn pending_and_bulk_sorts_preserve_duplicate_rows_after_a_lookup_retry() {
        struct Reader<'a> {
            iids: &'a [Iid],
            reject_at: usize,
            visited: RefCell<Vec<u32>>,
        }

        impl IidReader for Reader<'_> {
            fn iid(&self, row: u32) -> Result<Iid> {
                let mut visited = self.visited.borrow_mut();
                visited.push(row);
                if visited.len() == self.reject_at {
                    return Err(Anomaly::from_code(rtdb_value::error::Code::new("test/iid-read", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "IID lookup failed"));
                }
                self.iids.iid(row)
            }
        }

        let iids = [iid(2), iid(0), iid(2), iid(1), iid(3)];
        let base = settled(TrieConfig::new(5, 10).unwrap(), vec![3, 4])
            .add_all(&iids[..], &[2, 0, 2]).unwrap();
        let mut reader = Reader { iids: &iids, reject_at: 2, visited: RefCell::new(Vec::new()) };

        assert_eq!(base.sorted_rows(&reader).unwrap_err().code.name, "test/iid-read");
        assert_eq!(reader.visited.get_mut().as_slice(), &[2, 0]);
        assert_eq!(base.sorted_rows(&iids[..]).unwrap(), [3, 2, 2, 0, 4]);

        reader.visited.get_mut().clear();
        let inserted = [1, 2, 1];
        assert_eq!(base.add_all(&reader, &inserted).unwrap_err().code.name, "test/iid-read");
        assert_eq!(reader.visited.get_mut().as_slice(), &[1, 2]);
        assert_eq!(base.sorted_rows(&iids[..]).unwrap(), [3, 2, 2, 0, 4]);
        let retried = base.add_all(&iids[..], &inserted).unwrap();
        assert_eq!(retried.sorted_rows(&iids[..]).unwrap(), [1, 1, 3, 2, 2, 2, 0, 4]);
    }
}
