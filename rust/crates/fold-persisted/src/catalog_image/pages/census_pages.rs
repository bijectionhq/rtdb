use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use imbl::{OrdMap, ordmap::DiffItem};
use {rtdb_storage_encoding::object::{ObjectName, ObjectSpace}, rtdb_storage_encoding::coord::SpaceId};
#[cfg(any(test, feature = "test-support"))]
use rtdb_storage_encoding::object::ObjectRef;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_storage_encoding::hash::Digest;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_store::{ObjectRead};
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::census::{CensusFold, CensusSummary, Row, RowId};
use super::{PageRef, PageStore, census_shape, corrupt, decode_census as decode, encode_census as encode, page_names::PageNames, sha256};
#[cfg(any(test, feature = "test-support"))]
use super::{delta_bytes, walk};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "census_pages_step.rs"]
mod census_pages_step;
use census_pages_step::{LeafEdit, Renaming, Revision};

const SNAPSHOT_FORMAT: u32 = 9;

#[derive(Clone, Debug, Default)]
pub(super) struct CensusPages {
    rows: OrdMap<RowId, Row>,
    tree: Option<Arc<Node>>,
}

type Change<'a> = (RowId, Option<&'a Row>);

#[derive(Debug)]
struct Node {
    page: PageRef,
    bytes: Bytes,
    children: BTreeMap<u8, Arc<Node>>,
}

/// Leaves are ordered by (table, row). An absent table or timeline
/// repeats the preceding one. A leaf is self-contained.
mod leaf {
    use super::{Row, RowId, census_shape};
    use crate::census::PackedTimeline;
    use rtdb_storage_encoding::id::Iid;
    use serde::{Deserializer, Serializer, de::{Error as _, SeqAccess, Visitor}};

    pub(super) fn serialize<S: Serializer>(rows: &[(RowId, Row)], output: S) -> Result<S::Ok, S::Error> {
        let mut last_table = None;
        let mut last_row = None;
        output.collect_seq(rows.iter().map(|((table, iid), row)| {
            let new_table = last_table.replace(table) != Some(table);
            let previous = last_row.replace(row);
            let changed = (previous != Some(row)).then(|| PackedTimeline::pack(row, previous.map(|row| &**row)));
            (new_table.then_some(table), iid, changed)
        }))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<(RowId, Row)>, D::Error> {
        input.deserialize_seq(Leaf)
    }

    struct Leaf;

    impl<'de> Visitor<'de> for Leaf {
        type Value = Vec<(RowId, Row)>;

        fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            out.write_str("the rows of a census leaf")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<Self::Value, A::Error> {
            let count = input.size_hint().filter(|&n| census_shape::is_leaf(n, 0))
                .ok_or_else(|| A::Error::custom("A census leaf has an invalid row count"))?;
            let mut rows: Vec<(RowId, Row)> = Vec::with_capacity(count);
            while let Some((table, iid, row)) = input.next_element::<(Option<Iid>, Iid, Option<PackedTimeline>)>()? {
                let previous = rows.last();
                let table = table.or_else(|| previous.map(|((table, _), _)| *table))
                    .ok_or_else(|| A::Error::custom("A census leaf starts without a table"))?;
                let row = match row {
                    Some(packed) => Row::new(packed.unpack(previous.map(|(_, row)| &**row))),
                    None => previous.map(|(_, row)| row.clone())
                        .ok_or_else(|| A::Error::custom("A census leaf starts without a timeline"))?,
                };
                rows.push(((table, iid), row));
            }
            Ok(rows)
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) enum CensusPage {
    Leaf(#[serde(with = "leaf")] Vec<(RowId, Row)>),
    Branch(Vec<(u8, PageRef)>),
}

impl CensusPage {
    fn checked(self, parent: PageRef) -> Result<Self> {
        if let Self::Branch(rows) = &self {
            if !valid_labels(rows) { return Err(corrupt("A census branch has missing or invalid labels")); }
            parent.require_directory(rows)?;
        }
        Ok(self)
    }

    pub(super) fn children(self, parent: PageRef) -> Result<Vec<(u8, PageRef)>> {
        Ok(match self.checked(parent)? {
            Self::Leaf(_) => Vec::new(),
            Self::Branch(children) => children,
        })
    }
}

impl CensusPages {
    pub(super) fn rows(&self) -> &OrdMap<RowId, Row> { &self.rows }

    pub(super) fn page(&self) -> Option<PageRef> { self.tree.as_ref().map(|node| node.page) }

    pub(super) fn revised(&self, rows: &OrdMap<RowId, Row>, names: &mut impl PageNames) -> Result<Self> {
        let tree = match census_pages_step::revision(self.tree.is_some(), rows.len()) {
            Revision::Empty => None,
            Revision::Pack => Some(Node::pack_root(names, rows)?),
            Revision::Edit => self.edited(rows, names)?,
        };
        Ok(Self { rows: rows.clone(), tree })
    }

    /// Route the whole difference together. Name a changed page only after applying every edit below it.
    fn edited(&self, rows: &OrdMap<RowId, Row>, names: &mut impl PageNames) -> Result<Option<Arc<Node>>> {
        let mut changes = self.rows.diff(rows).peekable();
        if changes.peek().is_none() { return Ok(self.tree.clone()); }
        // A single leaf has no unchanged children to preserve. Its successor already stands in key order.
        if self.tree.as_ref().is_some_and(|root| root.children.is_empty()) {
            return census_pages_step::keeps_page(rows.len()).then(|| Node::pack_root(names, rows)).transpose();
        }
        let changes = changes.map(|change| match change {
            DiffItem::Add(id, row) | DiffItem::Update { new: (id, row), .. } => (*id, Some(row)),
            DiffItem::Remove(id, _) => (*id, None),
        }).collect();
        Node::update(self.tree.as_deref(), names, 0, changes)
    }

    pub(super) async fn read(store: &PageStore, page: Option<PageRef>, weight: &mut usize) -> Result<Self> {
        let mut rows = OrdMap::new();
        let tree = match page {
            Some(page) => Some(Node::read(store, page, &mut Vec::new(), &mut rows, weight).await?),
            None => None,
        };
        Ok(Self { rows, tree })
    }

    pub(super) fn localize(&self, names: &mut impl PageNames) -> Result<Self> {
        let tree = self.tree.as_ref().map(|node| Node::localize(node, names)).transpose()?;
        Ok(Self { rows: self.rows.clone(), tree })
    }

    pub(super) fn shift_fresh(
        &self,
        is_fresh: &impl Fn(&ObjectName) -> bool,
        shift_name: &impl Fn(ObjectName) -> Result<ObjectName>,
    ) -> Result<Self> {
        let tree = self.tree.as_ref().map(|node| Node::shift_fresh(node, is_fresh, shift_name)).transpose()?;
        Ok(Self { rows: self.rows.clone(), tree })
    }

    pub(super) fn write(&self, fresh: &impl Fn(&PageRef) -> bool, pages: &mut Vec<(ObjectName, Bytes)>) {
        if let Some(tree) = &self.tree { tree.write(fresh, pages); }
    }

    pub(super) fn changes(&self, next: &Self, removed: &mut BTreeSet<PageRef>, added: &mut BTreeSet<PageRef>) {
        Node::changes(self.tree.as_deref(), next.tree.as_deref(), removed, added);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn life_edges(
        page: PageRef, pages: &BTreeMap<ObjectName, &Bytes>, edges: &mut BTreeMap<ObjectName, Vec<ObjectRef>>,
    ) -> Result<()> {
        let mut pending = vec![(walk::Task::Census(walk::KEY_BYTES), page)];
        while let Some((task, page)) = pending.pop() {
            let Some(bytes) = delta_bytes(pages, page)? else { continue; };
            let node: CensusPage = decode(bytes)?;
            let children = node.children(page)?;
            if edges.insert(page.name, children.iter().map(|&(_, page)| page.edge()).collect()).is_some() {
                return Err(corrupt("The census continuation repeats a page"));
            }
            if !walk::descend(&mut pending, &children, task) {
                return Err(corrupt("A census branch exceeds the row key width"));
            }
        }
        Ok(())
    }
}

impl Node {
    fn record(names: &mut impl PageNames, value: CensusPage, children: BTreeMap<u8, Arc<Self>>) -> Result<Arc<Self>> {
        let bytes = encode(&value)?;
        let page = names.name_bytes(&bytes)?;
        Ok(Arc::new(Self { page, bytes, children }))
    }

    fn branch(names: &mut impl PageNames, children: BTreeMap<u8, Arc<Self>>) -> Result<Arc<Self>> {
        let wire = children.iter().map(|(&key, node)| (key, node.page)).collect();
        Self::record(names, CensusPage::Branch(wire), children)
    }

    fn pack_root(names: &mut impl PageNames, rows: &OrdMap<RowId, Row>) -> Result<Arc<Self>> {
        Self::pack(names, 0, rows.iter().map(|(&id, row)| (id, row.clone())).collect())
    }

    fn pack(names: &mut impl PageNames, depth: usize, rows: Vec<(RowId, Row)>) -> Result<Arc<Self>> {
        if fits_leaf(&rows) {
            return Self::record(names, CensusPage::Leaf(rows), BTreeMap::new());
        }
        let children = cut(rows, depth).into_iter().map(|(key, rows)| Ok((key, Self::pack(names, depth + 1, rows)?)))
            .collect::<Result<_>>()?;
        Self::branch(names, children)
    }

    fn update(node: Option<&Self>, names: &mut impl PageNames, depth: usize, changes: Vec<Change<'_>>) -> Result<Option<Arc<Self>>> {
        let rows = match node {
            None => Vec::new(),
            Some(branch) if !branch.children.is_empty() => return branch.update_branch(names, depth, changes),
            Some(leaf) => {
                let CensusPage::Leaf(rows) = decode(&leaf.bytes)? else {
                    return Err(corrupt("A census branch has no children"));
                };
                rows
            }
        };
        Self::update_leaf(names, depth, rows, changes)
    }

    fn update_branch(&self, names: &mut impl PageNames, depth: usize, changes: Vec<Change<'_>>) -> Result<Option<Arc<Self>>> {
        let mut children = self.children.clone();
        for (key, edits) in cut(changes, depth) {
            match Self::update(children.get(&key).map(Arc::as_ref), names, depth + 1, edits)? {
                Some(child) => { children.insert(key, child); }
                None => { children.remove(&key); }
            }
        }
        census_pages_step::keeps_page(children.len()).then(|| Self::branch(names, children)).transpose()
    }

    fn update_leaf(
        names: &mut impl PageNames, depth: usize, rows: Vec<(RowId, Row)>, mut changes: Vec<Change<'_>>,
    ) -> Result<Option<Arc<Self>>> {
        // A map difference delivers one change per key. Merge in key order so a batch shifts no suffix twice.
        changes.sort_unstable_by_key(|(id, _)| *id);
        let mut revised = Vec::with_capacity(rows.len() + changes.len());
        let mut prior = rows.into_iter().peekable();
        for (id, after) in changes {
            while let Some(row) = prior.next_if(|(key, _)| *key < id) { revised.push(row); }
            let found = prior.next_if(|(key, _)| *key == id).is_some();
            match (census_pages_step::leaf_edit(found, after.is_some()), after) {
                (LeafEdit::Replace | LeafEdit::Insert, Some(row)) => revised.push((id, row.clone())),
                (LeafEdit::Remove, None) => {}
                _ => return Err(corrupt("A census continuation lost a row")),
            }
        }
        revised.extend(prior);
        census_pages_step::keeps_page(revised.len()).then(|| Self::pack(names, depth, revised)).transpose()
    }

    fn read<'a>(
        store: &'a PageStore, page: PageRef, path: &'a mut Vec<u8>, rows: &'a mut OrdMap<RowId, Row>, weight: &'a mut usize,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Arc<Self>>> + Send + 'a>> {
        Box::pin(async move {
            let bytes = store.fetch(page).await?;
            *weight = census_pages_step::weighed(*weight, bytes.len());
            let mut children = BTreeMap::new();
            match decode::<CensusPage>(&bytes)?.checked(page)? {
                CensusPage::Leaf(leaf) => take_leaf(leaf, path, rows)?,
                CensusPage::Branch(branch) => {
                    if !census_shape::is_branch(branch.len(), path.len()) {
                        return Err(corrupt("A census branch exceeds the row key width"));
                    }
                    for (key, child) in branch {
                        path.push(key);
                        let child = Self::read(store, child, path, rows, weight).await?;
                        path.pop();
                        children.insert(key, child);
                    }
                }
            }
            Ok(Arc::new(Self { page, bytes, children }))
        })
    }

    fn localize(node: &Arc<Self>, names: &mut impl PageNames) -> Result<Arc<Self>> {
        let owned = node.page.name.space == ObjectSpace::from(names.database_id());
        match census_pages_step::localizing(owned, node.children.is_empty()) {
            Renaming::Keep => return Ok(Arc::clone(node)),
            Renaming::Rename => {
                let page = names.name_bytes(&node.bytes)?;
                return Ok(Arc::new(Self { page, bytes: node.bytes.clone(), children: BTreeMap::new() }));
            }
            Renaming::Descend => {}
        }
        let children = node.children.iter().map(|(&key, child)| Ok((key, Self::localize(child, names)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let same_children = node.children.values().zip(children.values()).all(|(old, new)| Arc::ptr_eq(old, new));
        if census_pages_step::keeps_branch(owned, same_children) {
            return Ok(Arc::clone(node));
        }
        Self::branch(names, children)
    }

    fn shift_fresh(
        node: &Arc<Self>,
        is_fresh: &impl Fn(&ObjectName) -> bool,
        shift_name: &impl Fn(ObjectName) -> Result<ObjectName>,
    ) -> Result<Arc<Self>> {
        let shift = census_pages_step::shifting(is_fresh(&node.page.name), node.children.is_empty());
        if matches!(shift, Renaming::Keep) {
            return Ok(Arc::clone(node));
        }
        let name = shift_name(node.page.name)?;
        if matches!(shift, Renaming::Rename) {
            let page = PageRef { name, digest: node.page.digest };
            return Ok(Arc::new(Self { page, bytes: node.bytes.clone(), children: BTreeMap::new() }));
        }
        let mut children = BTreeMap::new();
        for (&key, child) in &node.children {
            children.insert(key, Self::shift_fresh(child, is_fresh, shift_name)?);
        }
        let wire: Vec<(u8, PageRef)> = children.iter().map(|(&key, child)| (key, child.page)).collect();
        let bytes = encode(&CensusPage::Branch(wire))?;
        let page = PageRef { name, digest: sha256(&bytes) };
        Ok(Arc::new(Self { page, bytes, children }))
    }

    fn write(&self, fresh: &impl Fn(&PageRef) -> bool, pages: &mut Vec<(ObjectName, Bytes)>) {
        if !fresh(&self.page) { return; }
        for child in self.children.values() { child.write(fresh, pages); }
        pages.push((self.page.name, self.bytes.clone()));
    }

    fn changes(before: Option<&Self>, after: Option<&Self>, removed: &mut BTreeSet<PageRef>, added: &mut BTreeSet<PageRef>) {
        if before.map(|node| node.page) == after.map(|node| node.page) { return; }
        if let Some(before) = before {
            removed.insert(before.page);
            for (key, child) in &before.children {
                let next = after.and_then(|node| node.children.get(key)).map(Arc::as_ref);
                Self::changes(Some(child), next, removed, added);
            }
        }
        if let Some(after) = after {
            added.insert(after.page);
            for (key, child) in &after.children {
                if census_pages_step::is_new_child(before.map(|node| node.children.contains_key(key))) {
                    Self::changes(None, Some(child), removed, added);
                }
            }
        }
    }
}

/// Skip reading timelines entirely if the rows alone already exceed a leaf.
fn fits_leaf(rows: &[(RowId, Row)]) -> bool {
    if !census_shape::is_leaf(rows.len(), 0) { return false; }
    let changes = rows.iter().fold(0usize, |total, (_, row)| total.saturating_add(row.scheduled_changes()));
    census_shape::is_leaf(rows.len(), changes)
}

fn valid_labels<T>(branch: &[(u8, T)]) -> bool {
    !branch.is_empty() && branch.iter().all(|&(key, _)| census_shape::is_label(key))
}

fn key_at((table, iid): RowId, depth: usize) -> u8 { census_shape::byte_at(iid.0, table.0, depth) }

/// The rows of each child of a branch at `depth`, by the byte that leads to the child.
fn cut<T>(rows: Vec<(RowId, T)>, depth: usize) -> BTreeMap<u8, Vec<(RowId, T)>> {
    let mut groups = BTreeMap::new();
    for (id, row) in rows {
        rtdb_storage_encoding::rows::push_under(&mut groups, key_at(id, depth), (id, row));
    }
    groups
}

/// Moves the rows of the stored leaf at `path` into `rows`.
fn take_leaf(leaf: Vec<(RowId, Row)>, path: &[u8], rows: &mut OrdMap<RowId, Row>) -> Result<()> {
    let ascending = leaf.is_sorted_by(|(left, _), (right, _)| left < right);
    if !census_pages_step::admits_page(fits_leaf(&leaf), ascending) {
        return Err(corrupt("A census leaf has invalid row bounds or order"));
    }
    for (id, row) in leaf {
        let (table, iid) = id;
        let under = census_shape::is_under(iid.0, table.0, path);
        let held = under && rows.insert(id, row).is_some();
        if !census_pages_step::admits_row(under, held) {
            return Err(corrupt("A census row belongs to another page"));
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
enum SnapshotPage {
    Leaf(#[serde(with = "leaf")] Vec<(RowId, Row)>),
    Branch(Vec<(u8, Digest)>),
    Root {
        format: u32,
        summary: CensusSummary,
        rows: Option<Digest>,
    },
}

fn snapshot_key(catalog_id: SpaceId, names: &ObjectNameKey, digest: &Digest) -> Result<ObjectKey> {
    super::object_key(super::address::snapshot(
        &catalog_id.0, &names.name(digest), String::with_capacity(super::address::SNAPSHOT_BYTES),
    ))
}

fn pack_snapshot(
    emit: &mut impl FnMut(Digest, Bytes), depth: usize, rows: Vec<(RowId, Row)>,
) -> Result<Digest> {
    let page = if fits_leaf(&rows) {
        SnapshotPage::Leaf(rows)
    } else {
        let children = cut(rows, depth).into_iter()
            .map(|(key, rows)| Ok((key, pack_snapshot(emit, depth + 1, rows)?)))
            .collect::<Result<Vec<_>>>()?;
        SnapshotPage::Branch(children)
    };
    let bytes = encode(&page)?;
    let digest = sha256(&bytes);
    emit(digest, bytes);
    Ok(digest)
}

pub(super) fn encode_snapshot(
    census: &CensusFold, mut emit: impl FnMut(Digest, Bytes),
) -> Result<Digest> {
    let rows = if census.rows().is_empty() {
        None
    } else {
        Some(pack_snapshot(&mut emit, 0, census.rows().iter().map(|(&id, row)| (id, row.clone())).collect())?)
    };
    let root = encode(&SnapshotPage::Root { format: SNAPSHOT_FORMAT, summary: census.summary(), rows })?;
    let digest = sha256(&root);
    emit(digest, root);
    Ok(digest)
}

pub(super) async fn write_snapshot(
    database: Uuid,
    census: &CensusFold,
    names: &ObjectNameKey,
    store: &Arc<UnitStore>,
) -> Result<(Digest, Vec<ObjectKey>)> {
    let mut pages = BTreeMap::new();
    let digest = encode_snapshot(census, |digest, bytes| { pages.entry(digest).or_insert(bytes); })?;
    let catalog_id = super::database_id(database);
    let mut keys = Vec::with_capacity(pages.len());
    for (page_digest, bytes) in pages {
        let key = snapshot_key(catalog_id, names, &page_digest)?;
        store.put_unit(&UnitName::new(key.clone())?, &FIXED, bytes).await?;
        keys.push(key);
    }
    Ok((digest, keys))
}

fn read_snapshot_rows<'a>(
    store: &'a PageStore,
    catalog_id: SpaceId,
    digest: Digest,
    path: &'a mut Vec<u8>,
    rows: &'a mut OrdMap<RowId, Row>,
) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let key = snapshot_key(catalog_id, &store.names, &digest)?;
        let bytes = store.objects.read_object(&key, ObjectRead::Expecting(&digest)).await?;
        match decode(&bytes)? {
            SnapshotPage::Leaf(leaf) => take_leaf(leaf, path, rows)?,
            SnapshotPage::Branch(branch) => {
                let ascending = branch.is_sorted_by(|(left, _), (right, _)| left < right);
                if !valid_labels(&branch) || !census_pages_step::admits_page(census_shape::is_branch(branch.len(), path.len()), ascending) {
                    return Err(corrupt("A census branch has invalid labels, depth or order"));
                }
                for (key, child) in branch {
                    path.push(key);
                    read_snapshot_rows(store, catalog_id, child, path, rows).await?;
                    path.pop();
                }
            }
            SnapshotPage::Root { .. } => return Err(corrupt("A census snapshot nests a root page")),
        }
        Ok(())
    })
}

pub(super) async fn read_snapshot(store: &PageStore, database: Uuid, digest: Digest) -> Result<CensusFold> {
    let catalog_id = super::database_id(database);
    let key = snapshot_key(catalog_id, &store.names, &digest)?;
    let bytes = store.objects.read_object(&key, ObjectRead::Expecting(&digest)).await?;
    let SnapshotPage::Root { format, summary, rows: root } = decode(&bytes)? else {
        return Err(corrupt("A census snapshot does not begin with a root page"));
    };
    if !census_pages_step::knows_format(format, SNAPSHOT_FORMAT) {
        return Err(corrupt("The census snapshot uses an unknown page format"));
    }
    let mut rows = OrdMap::new();
    if let Some(root) = root {
        read_snapshot_rows(store, catalog_id, root, &mut Vec::new(), &mut rows).await?;
    }
    let mut census = CensusFold::from(summary);
    census.install_rows(rows)?;
    Ok(census)
}
