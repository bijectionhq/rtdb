use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use imbl::{OrdMap, ordmap::DiffItem};
use {rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace}, rtdb_value::coord::SpaceId};
use rtdb_layout::FIXED;
use rtdb_value::hash::Digest;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_blob::{key::ObjectKey};
use rtdb_store::{ObjectRead};
use rtdb_unit_store::unit_name::UnitName;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::census::{CensusFold, CensusSummary, Row, RowId};
use super::{PageRef, PageStore, corrupt, decode, delta_page, encode, root::RootImage, sha256, walk};

const LEAF_ROWS: usize = 64;
const KEY_BYTES: usize = walk::KEY_BYTES as usize;
const SNAPSHOT_FORMAT: u32 = 3;

#[derive(Clone, Debug, Default)]
pub(super) struct CensusPages {
    rows: OrdMap<RowId, Row>,
    tree: Option<Arc<Node>>,
}

#[derive(Debug)]
struct Node {
    page: PageRef,
    bytes: Bytes,
    children: BTreeMap<u8, Arc<Node>>,
}

#[derive(Serialize, Deserialize)]
pub(super) enum CensusPage {
    Leaf(Vec<(RowId, Row)>),
    Branch(Vec<(u8, PageRef)>),
}

impl CensusPage {
    fn checked(self, parent: PageRef) -> Result<Self> {
        if let Self::Branch(rows) = &self {
            if rows.is_empty() { return Err(corrupt("A census branch has no children")); }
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

    pub(super) fn revised(&self, rows: &OrdMap<RowId, Row>, names: &mut RootImage) -> Result<Self> {
        if self.tree.is_none() {
            let tree = if rows.is_empty() { None } else {
                Some(Node::pack(names, 0, rows.iter().map(|(&id, row)| (id, row.clone())).collect())?)
            };
            return Ok(Self { rows: rows.clone(), tree });
        }
        let mut tree = self.tree.clone();
        for change in self.rows.diff(rows) {
            let (id, after) = match change {
                DiffItem::Add(id, row) | DiffItem::Update { new: (id, row), .. } => (*id, Some(row)),
                DiffItem::Remove(id, _) => (*id, None),
            };
            tree = Node::update(tree.as_deref(), names, 0, id, after)?;
        }
        Ok(Self { rows: rows.clone(), tree })
    }

    pub(super) async fn read(store: &PageStore, page: Option<PageRef>, weight: &mut usize) -> Result<Self> {
        let mut rows = OrdMap::new();
        let tree = match page {
            Some(page) => Some(Node::read(store, page, &mut Vec::new(), &mut rows, weight).await?),
            None => None,
        };
        Ok(Self { rows, tree })
    }

    pub(super) fn localize(&self, names: &mut RootImage) -> Result<Self> {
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

    pub(super) fn life_edges(
        page: PageRef, pages: &BTreeMap<ObjectName, &Bytes>, edges: &mut BTreeMap<ObjectName, Vec<ObjectRef>>,
    ) -> Result<()> {
        let mut pending = vec![(walk::Task::Census(walk::KEY_BYTES), page)];
        while let Some((task, page)) = pending.pop() {
            let Some(node): Option<CensusPage> = delta_page(pages, page)? else { continue; };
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
    fn record(names: &mut RootImage, value: CensusPage, children: BTreeMap<u8, Arc<Self>>) -> Result<Arc<Self>> {
        let bytes = encode(&value)?;
        let page = names.name_bytes(&bytes)?;
        Ok(Arc::new(Self { page, bytes, children }))
    }

    fn branch(names: &mut RootImage, children: BTreeMap<u8, Arc<Self>>) -> Result<Arc<Self>> {
        let wire = children.iter().map(|(&key, node)| (key, node.page)).collect();
        Self::record(names, CensusPage::Branch(wire), children)
    }

    fn pack(names: &mut RootImage, depth: usize, rows: Vec<(RowId, Row)>) -> Result<Arc<Self>> {
        if rows.len() <= LEAF_ROWS {
            return Self::record(names, CensusPage::Leaf(rows), BTreeMap::new());
        }
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for (id, row) in rows {
            groups.entry(key_at(id, depth)).or_default().push((id, row));
        }
        let children = groups.into_iter().map(|(key, rows)| Ok((key, Self::pack(names, depth + 1, rows)?)))
            .collect::<Result<_>>()?;
        Self::branch(names, children)
    }

    fn update(node: Option<&Self>, names: &mut RootImage, depth: usize, id: RowId, after: Option<&Row>) -> Result<Option<Arc<Self>>> {
        let Some(node) = node else {
            return after.map(|row| Self::pack(names, depth, vec![(id, row.clone())])).transpose();
        };
        if !node.children.is_empty() {
            let key = key_at(id, depth);
            let mut children = node.children.clone();
            match Self::update(children.get(&key).map(Arc::as_ref), names, depth + 1, id, after)? {
                Some(child) => { children.insert(key, child); }
                None => { children.remove(&key); }
            }
            return (!children.is_empty()).then(|| Self::branch(names, children)).transpose();
        }
        let CensusPage::Leaf(mut rows) = decode(&node.bytes)? else {
            return Err(corrupt("A census branch has no children"));
        };
        match (rows.binary_search_by_key(&id, |(id, _)| *id), after) {
            (Ok(index), Some(row)) => rows[index].1 = row.clone(),
            (Ok(index), None) => { rows.remove(index); }
            (Err(index), Some(row)) => rows.insert(index, (id, row.clone())),
            (Err(_), None) => return Err(corrupt("A census continuation lost a row")),
        }
        (!rows.is_empty()).then(|| Self::pack(names, depth, rows)).transpose()
    }

    fn read<'a>(
        store: &'a PageStore, page: PageRef, path: &'a mut Vec<u8>, rows: &'a mut OrdMap<RowId, Row>, weight: &'a mut usize,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Arc<Self>>> + Send + 'a>> {
        Box::pin(async move {
            let bytes = store.fetch(page).await?;
            *weight = weight.saturating_add(bytes.len());
            let mut children = BTreeMap::new();
            match decode::<CensusPage>(&bytes)?.checked(page)? {
                CensusPage::Leaf(leaf) => {
                    if leaf.is_empty() || leaf.len() > LEAF_ROWS || !leaf.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                        return Err(corrupt("A census leaf has invalid row bounds or order"));
                    }
                    for (id, row) in leaf {
                        if !path.iter().enumerate().all(|(depth, &key)| key_at(id, depth) == key)
                            || rows.insert(id, row).is_some()
                        {
                            return Err(corrupt("A census row belongs to another page"));
                        }
                    }
                }
                CensusPage::Branch(branch) => {
                    if path.len() == KEY_BYTES {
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

    fn localize(node: &Arc<Self>, names: &mut RootImage) -> Result<Arc<Self>> {
        let owned = node.page.name.space == ObjectSpace::from(names.database_id);
        if node.children.is_empty() {
            if owned { return Ok(Arc::clone(node)); }
            let page = names.name_bytes(&node.bytes)?;
            return Ok(Arc::new(Self { page, bytes: node.bytes.clone(), children: BTreeMap::new() }));
        }
        let children = node.children.iter().map(|(&key, child)| Ok((key, Self::localize(child, names)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        if owned && node.children.values().zip(children.values()).all(|(old, new)| Arc::ptr_eq(old, new)) {
            return Ok(Arc::clone(node));
        }
        Self::branch(names, children)
    }

    fn shift_fresh(
        node: &Arc<Self>,
        is_fresh: &impl Fn(&ObjectName) -> bool,
        shift_name: &impl Fn(ObjectName) -> Result<ObjectName>,
    ) -> Result<Arc<Self>> {
        if !is_fresh(&node.page.name) {
            return Ok(Arc::clone(node));
        }
        let name = shift_name(node.page.name)?;
        if node.children.is_empty() {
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
                if before.is_none_or(|node| !node.children.contains_key(key)) {
                    Self::changes(None, Some(child), removed, added);
                }
            }
        }
    }
}

fn key_at((table, iid): RowId, depth: usize) -> u8 {
    if depth < 16 { iid.0[depth] } else { table.0[depth - 16] }
}

#[derive(Serialize, Deserialize)]
enum SnapshotPage {
    Leaf(Vec<(RowId, Row)>),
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
    let page = if rows.len() <= LEAF_ROWS {
        SnapshotPage::Leaf(rows)
    } else {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for (id, row) in rows {
            groups.entry(key_at(id, depth)).or_default().push((id, row));
        }
        let children = groups.into_iter()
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
            SnapshotPage::Leaf(leaf) => {
                if leaf.is_empty() || leaf.len() > LEAF_ROWS || !leaf.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err(corrupt("A census leaf has invalid row bounds or order"));
                }
                for (id, row) in leaf {
                    if !path.iter().enumerate().all(|(depth, &key)| key_at(id, depth) == key)
                        || rows.insert(id, row).is_some()
                    {
                        return Err(corrupt("A census row belongs to another page"));
                    }
                }
            }
            SnapshotPage::Branch(branch) => {
                if path.len() == KEY_BYTES || branch.is_empty() || !branch.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err(corrupt("A census branch has invalid depth or order"));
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
    if format != SNAPSHOT_FORMAT {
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
