//! The series register and its ordered value directory share one authenticated tree.
//! Metadata is resident. Value leaves are opened only after read admission.
use super::{Arc, BTreeMap, BTreeSet, Bytes, Digest, ObjectName, PageRef, PageStore, Result, RootImage,
    SeriesPages, corrupt, decode, encode, series::Directory, sha256};
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_catalog_step;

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
            Self::Branch(children) => series_catalog_step::is_filled(children.len(), FANOUT),
            Self::Manifest(chunk) => series_catalog_step::is_filled(chunk.len(), CHUNK),
            Self::Directory(items) => series_catalog_step::is_filled(items.len(), FANOUT),
        };
        if !valid || node.children().any(|child| !rtdb_catalog::page_names::readback::nested(
            page.name.seq, child.name.space == page.name.space, child.name.seq,
        )) {
            return Err(corrupt("Invalid series metadata children"));
        }
        Ok(node)
    }

    /// The node with each child under its new name. `moved` has the children that were shifted before it.
    fn shifted(mut self, shift: &impl Fn(PageRef) -> Result<PageRef>, moved: &BTreeMap<PageRef, PageRef>) -> Result<Self> {
        match &mut self {
            Self::Branch(children) => for child in children {
                if shift(*child)? != *child {
                    *child = *moved.get(&*child).ok_or_else(|| corrupt("Missing shifted series child"))?;
                }
            },
            Self::Directory(items) => for item in items {
                if let Item::Part(part) = item { *part = shift(*part)?; }
            },
            Self::Manifest(_) => {}
        }
        Ok(self)
    }
}

/// Names the nodes of a revision. One that the prior catalog holds keeps its page.
struct Naming<'a> {
    root: &'a mut RootImage,
    prior: BTreeMap<Digest, Vec<PageRef>>,
    nodes: BTreeMap<PageRef, Bytes>,
}

impl Naming<'_> {
    fn put(&mut self, node: &Node) -> Result<PageRef> {
        let bytes = encode(node)?;
        let digest = sha256(&bytes);
        let page = match self.prior.get_mut(&digest).and_then(Vec::pop) {
            Some(page) => page,
            None => self.root.rename(digest)?,
        };
        self.nodes.insert(page, bytes);
        Ok(page)
    }

    fn put_directory(&mut self, values: &SeriesPages, level: &mut Vec<PageRef>) -> Result<()> {
        let mut items = Vec::new();
        for (id, length, parts) in values.directory() {
            // Content boundaries keep an insertion from shifting every subsequent directory page.
            if series_catalog_step::begins_page(id.first().copied(), items.len()) {
                level.push(self.put(&Node::Directory(std::mem::take(&mut items)))?);
            }
            for item in std::iter::once(Item::Value(id, length)).chain(parts.into_iter().map(Item::Part)) {
                items.push(item);
                if series_catalog_step::is_full(items.len(), FANOUT) {
                    level.push(self.put(&Node::Directory(std::mem::take(&mut items)))?);
                }
            }
        }
        if !items.is_empty() { level.push(self.put(&Node::Directory(items))?); }
        Ok(())
    }
}

/// What a reader has of a catalog so far.
struct Gathered {
    seen: BTreeSet<ObjectName>,
    directory: Directory,
    manifest: Vec<PageRef>,
    /// Whether every register chunk so far was a full one.
    full: bool,
}

impl Gathered {
    /// Takes one node and returns the pages below it that are nodes themselves.
    fn take(&mut self, page: PageRef, node: Node) -> Result<Vec<PageRef>> {
        match node {
            Node::Branch(children) => return Ok(children),
            Node::Manifest(chunk) => {
                self.full = series_catalog_step::after_chunk(self.full, self.directory.len(), chunk.len(), CHUNK)
                    .ok_or_else(|| corrupt("Misplaced series register chunk"))?;
                self.manifest.push(page);
            }
            Node::Directory(items) => for item in items { self.take_item(item)?; },
        }
        Ok(Vec::new())
    }

    fn take_item(&mut self, item: Item) -> Result<()> {
        match item {
            Item::Value(id, length) => self.directory.push((id, length, Vec::new())),
            Item::Part(part) => {
                if !self.seen.insert(part.name) { return Err(corrupt("Repeated series value page")); }
                self.directory.last_mut().ok_or_else(|| corrupt("Series page without a value"))?.2.push(part);
            }
        }
        Ok(())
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
        let prior = self.reusable(root);
        let mut naming = Naming { root, prior, nodes: BTreeMap::new() };
        let manifest = register.chunks(CHUNK).map(|part| naming.put(&Node::Manifest(part.to_vec()))).collect::<Result<Vec<_>>>()?;
        let mut level = manifest.clone();
        naming.put_directory(values, &mut level)?;
        while series_catalog_step::needs_level(level.len()) {
            level = level.chunks(FANOUT).map(|chunk| naming.put(&Node::Branch(chunk.to_vec()))).collect::<Result<_>>()?;
        }
        Ok(Self { root: level.pop(), nodes: Arc::new(naming.nodes), manifest: manifest.into() })
    }

    /// The pages of this database that a revision may keep, by what they hold. The last of each is the first by name.
    fn reusable(&self, root: &RootImage) -> BTreeMap<Digest, Vec<PageRef>> {
        let mut prior = BTreeMap::<Digest, Vec<PageRef>>::new();
        for page in self.nodes.keys().rev().copied().filter(|page| page.name.space.bytes() == root.database_id.0) {
            prior.entry(page.digest).or_default().push(page);
        }
        prior
    }

    pub(super) async fn read(store: &PageStore, root: Option<PageRef>, held: usize) -> Result<(Self, SeriesPages)> {
        let mut nodes = BTreeMap::new();
        let mut gathered = Gathered { seen: BTreeSet::new(), directory: Directory::new(), manifest: Vec::new(), full: true };
        let mut pending = root.into_iter().map(|page| (page, 0usize)).collect::<Vec<_>>();
        let mut bytes = held;
        while let Some((page, depth)) = pending.pop() {
            if !series_catalog_step::may_open(gathered.seen.insert(page.name), depth, MAX_DEPTH) {
                return Err(corrupt("Repeated or too deep series page"));
            }
            let raw = store.fetch(page).await?;
            bytes = series_catalog_step::held_with(bytes, raw.len());
            if let Some(memory) = &store.memory { memory.require(bytes, None)?; }
            let children = gathered.take(page, Node::open(page, &raw)?)?;
            pending.extend(children.into_iter().rev().map(|child| (child, depth + 1)));
            nodes.insert(page, raw);
        }
        let Gathered { directory, manifest, .. } = gathered;
        if series_catalog_step::lacks_register(root.is_some(), manifest.len()) { return Err(corrupt("Missing series register")); }
        Ok((Self { root, nodes: Arc::new(nodes), manifest: manifest.into() }, SeriesPages::installed(directory)?))
    }

    pub(super) fn shifted(&self, shift: impl Fn(PageRef) -> Result<PageRef>) -> Result<Self> {
        let mut moved = BTreeMap::<PageRef, PageRef>::new();
        let mut nodes = BTreeMap::new();
        for (&page, raw) in self.nodes.iter() {
            let mut next = shift(page)?;
            let bytes = if next == page { raw.clone() } else {
                let bytes = encode(&Node::open(page, raw)?.shifted(&shift, &moved)?)?;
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
