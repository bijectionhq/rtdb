//! The series register and its ordered value directory share one authenticated tree.
//! Metadata is resident. Value leaves are opened only after read admission.
use super::{Arc, BTreeMap, BTreeSet, Bytes, Digest, ObjectName, PageRef, PageStore, Result, RootImage,
    SeriesPages, corrupt, decode, encode, series::Directory, sha256};
use serde::{Deserialize, Serialize};

const FANOUT: usize = 1024;
const WIDTH: usize = 256 << 10;
const CHUNK: usize = WIDTH - 12; // bincode variant and vector length
const MAX_DEPTH: usize = 8;

#[derive(Serialize, Deserialize)]
enum Item {
    Value(Digest, u64),
    Part(PageRef),
}

#[derive(Serialize, Deserialize)]
enum Node {
    Branch(Vec<PageRef>),
    Manifest(Vec<u8>),
    Directory(Vec<Item>),
}

impl Node {
    fn children(&self) -> impl Iterator<Item = PageRef> + '_ {
        let (branches, items): (&[PageRef], &[Item]) = match self {
            Self::Branch(children) => (children, &[]),
            Self::Manifest(_) => (&[], &[]),
            Self::Directory(items) => (&[], items),
        };
        branches.iter().copied().chain(items.iter().filter_map(|item| match item {
            Item::Part(page) => Some(*page),
            Item::Value(..) => None,
        }))
    }

    fn open(page: PageRef, bytes: &[u8]) -> Result<Self> {
        if bytes.len() > WIDTH { return Err(corrupt("Oversized series metadata page")); }
        let node: Self = decode(bytes)?;
        let valid = match &node {
            Self::Branch(children) => (1..=FANOUT).contains(&children.len()),
            Self::Manifest(chunk) => (1..=CHUNK).contains(&chunk.len()),
            Self::Directory(items) => (1..=FANOUT).contains(&items.len()),
        };
        if !valid || node.children().any(|child| !crate::catalog::readback::nested(
            page.name.seq, child.name.space == page.name.space, child.name.seq,
        )) {
            return Err(corrupt("Invalid series metadata children"));
        }
        Ok(node)
    }
}

/// Children precede their parents so shifting a fresh interval rebuilds each digest once.
#[derive(Clone, Debug, Default)]
pub(super) struct SeriesCatalog {
    root: Option<PageRef>,
    nodes: Arc<BTreeMap<PageRef, Bytes>>,
    manifest: Arc<[PageRef]>,
}

impl SeriesCatalog {
    pub(super) fn root(&self) -> Option<PageRef> { self.root }
    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ { self.nodes.keys().copied() }
    pub(super) fn held_bytes(&self) -> usize { self.nodes.values().map(Bytes::len).sum() }

    pub(super) fn register(&self) -> Result<rtdb_history::Entry> {
        use rtdb_value::schema::Schema;
        let mut bytes = Vec::new();
        for page in self.manifest.iter() {
            let raw = self.nodes.get(page).ok_or_else(|| corrupt("Missing series register page"))?;
            let Node::Manifest(chunk) = decode(raw)? else { return Err(corrupt("Expected series register bytes")); };
            bytes.extend(chunk);
        }
        rtdb_history::Entry::try_decode(&bytes)
    }

    pub(super) fn revised(&self, root: &mut RootImage, register: &[u8], values: &SeriesPages) -> Result<Self> {
        let mut prior = BTreeMap::<Digest, Vec<PageRef>>::new();
        for page in self.nodes.keys().rev().copied().filter(|page| page.name.space.bytes() == root.database_id.0) {
            prior.entry(page.digest).or_default().push(page);
        }
        let mut nodes = BTreeMap::new();
        let mut put = |node: Node| -> Result<PageRef> {
            let bytes = encode(&node)?;
            let digest = sha256(&bytes);
            let page = match prior.get_mut(&digest).and_then(Vec::pop) {
                Some(page) => page,
                None => root.rename(digest)?,
            };
            nodes.insert(page, bytes);
            Ok(page)
        };
        let manifest = register.chunks(CHUNK).map(|part| put(Node::Manifest(part.to_vec()))).collect::<Result<Vec<_>>>()?;
        let mut level = manifest.clone();
        let mut items = Vec::new();
        for (id, length, parts) in values.directory() {
            // Content boundaries keep an insertion from shifting every subsequent directory page.
            if id.first() == Some(&0) && !items.is_empty() {
                level.push(put(Node::Directory(std::mem::take(&mut items)))?);
            }
            for item in std::iter::once(Item::Value(id, length)).chain(parts.into_iter().map(Item::Part)) {
                items.push(item);
                if items.len() == FANOUT { level.push(put(Node::Directory(std::mem::take(&mut items)))?); }
            }
        }
        if !items.is_empty() { level.push(put(Node::Directory(items))?); }
        while level.len() > 1 {
            level = level.chunks(FANOUT).map(|chunk| put(Node::Branch(chunk.to_vec()))).collect::<Result<_>>()?;
        }
        Ok(Self { root: level.pop(), nodes: Arc::new(nodes), manifest: manifest.into() })
    }

    pub(super) async fn read(store: &PageStore, root: Option<PageRef>, held: usize) -> Result<(Self, SeriesPages)> {
        let mut nodes = BTreeMap::new();
        let mut directory = Directory::new();
        let mut manifest = Vec::new();
        let mut pending = root.into_iter().map(|page| (page, 0usize)).collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        let mut bytes = held;
        let mut full = true;
        while let Some((page, depth)) = pending.pop() {
            if depth > MAX_DEPTH || !seen.insert(page.name) { return Err(corrupt("Repeated or too deep series page")); }
            let raw = store.fetch(page).await?;
            bytes = bytes.saturating_add(raw.len());
            if let Some(memory) = &store.memory { memory.require(bytes, None)?; }
            match Node::open(page, &raw)? {
                Node::Branch(children) => pending.extend(children.into_iter().rev().map(|child| (child, depth + 1))),
                Node::Manifest(chunk) => {
                    if !full || !directory.is_empty() { return Err(corrupt("Misplaced series register chunk")); }
                    full = chunk.len() == CHUNK;
                    manifest.push(page);
                }
                Node::Directory(items) => {
                    for item in items {
                        match item {
                            Item::Value(id, length) => directory.push((id, length, Vec::new())),
                            Item::Part(part) => {
                                if !seen.insert(part.name) { return Err(corrupt("Repeated series value page")); }
                                directory.last_mut().ok_or_else(|| corrupt("Series page without a value"))?.2.push(part);
                            }
                        }
                    }
                }
            }
            nodes.insert(page, raw);
        }
        if root.is_some() && manifest.is_empty() { return Err(corrupt("Missing series register")); }
        Ok((Self { root, nodes: Arc::new(nodes), manifest: manifest.into() }, SeriesPages::installed(directory)?))
    }

    pub(super) fn shifted(&self, shift: impl Fn(PageRef) -> Result<PageRef>) -> Result<Self> {
        let mut moved = BTreeMap::<PageRef, PageRef>::new();
        let mut nodes = BTreeMap::new();
        for (&page, raw) in self.nodes.iter() {
            let mut next = shift(page)?;
            let bytes = if next == page { raw.clone() } else {
                let mut node = Node::open(page, raw)?;
                match &mut node {
                    Node::Branch(children) => for child in children {
                        if shift(*child)? != *child {
                            *child = *moved.get(&*child).ok_or_else(|| corrupt("Missing shifted series child"))?;
                        }
                    },
                    Node::Directory(items) => for item in items {
                        if let Item::Part(part) = item { *part = shift(*part)?; }
                    },
                    Node::Manifest(_) => {}
                }
                let bytes = encode(&node)?;
                next.digest = sha256(&bytes);
                bytes
            };
            moved.insert(page, next);
            nodes.insert(next, bytes);
        }
        let renamed = |page: &PageRef| moved.get(page).copied().ok_or_else(|| corrupt("Missing shifted series page"));
        Ok(Self {
            root: self.root.as_ref().map(renamed).transpose()?,
            manifest: self.manifest.iter().map(renamed).collect::<Result<Vec<_>>>()?.into(),
            nodes: Arc::new(nodes),
        })
    }

    pub(super) fn write(&self, fresh: &impl Fn(&PageRef) -> bool, out: &mut Vec<(ObjectName, Bytes)>) {
        for (&page, bytes) in self.nodes.iter() {
            if fresh(&page) { out.push((page.name, bytes.clone())); }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn life_edges(root: PageRef, pages: &BTreeMap<ObjectName, &Bytes>,
        edges: &mut BTreeMap<ObjectName, Vec<super::ObjectRef>>) -> Result<()> {
        let mut pending = vec![root];
        while let Some(page) = pending.pop() {
            let Some(bytes) = super::delta_bytes(pages, page)? else { continue };
            let node = Node::open(page, bytes)?;
            if edges.insert(page.name, node.children().map(PageRef::edge).collect()).is_some() {
                return Err(corrupt("Repeated series metadata page"));
            }
            match node {
                Node::Branch(children) => pending.extend(children),
                Node::Directory(_) => for child in node.children() {
                    if super::delta_bytes(pages, child)?.is_some() { edges.insert(child.name, Vec::new()); }
                },
                Node::Manifest(_) => {}
            }
        }
        Ok(())
    }
}

#[test]
fn register_and_directory_split_independently_and_reuse_unchanged_pages() -> Result<()> {
    use crate::history::InstantSeriesManifest;
    use rtdb_value::{coord::SpaceId, schema::Schema};
    use rtdb_history::{Entry, Section};

    let mut root = RootImage::empty(SpaceId([1; 32]));
    let entry = Entry::new(vec![Section::from_parts(InstantSeriesManifest::NAME.into(),
        InstantSeriesManifest::ID, vec![7; 2 * WIDTH])])?;
    let register = entry.encode()?;
    let mut values = BTreeMap::new();
    for index in 0..(FANOUT as u64) {
        let data = Bytes::copy_from_slice(&index.to_be_bytes());
        values.insert(sha256(&data), (8, Some(data)));
    }
    let empty = SeriesPages::default();
    let values = empty.revised(&mut root, &empty, values)?;
    let catalog = SeriesCatalog::default().revised(&mut root, &register, &values)?;
    assert_eq!(catalog.manifest.len(), 3);
    assert!(catalog.nodes.len() >= 6);
    assert!(catalog.nodes.values().all(|raw| raw.len() <= WIDTH));
    assert_eq!(catalog.register()?, entry);
    let next = root.next_page;
    let again = catalog.revised(&mut root, &register, &values)?;
    assert_eq!(again.root(), catalog.root());
    assert_eq!(root.next_page, next);
    Ok(())
}
