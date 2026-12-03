//! Keyrings: one per publication, sealed under its lineage key in the key home.
//!
//! A keyring holds the publication's GGM cover, the successors that replace pages an erase rewrote, and the subtrees
//! it punctured. Every change is a set addition, so writers merge by re-reading: [`Keyrings::update`] applies its
//! change to the state it has just read, never to a copy held across a conflict, and a seed a concurrent puncture
//! removed cannot come back.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::{Buf, BufMut};
use ring::rand::{SecureRandom, SystemRandom};

use crate::{
    Error, Key32, Leaf, LineageId, LineageSecrets, PageKey, Result,
    ggm::{Cover, Node, OBJECT_BITS, PAGE_BITS, Subtree},
};

/// The keyring format this build writes and the highest it reads.
pub const KEYRING_FORMAT: u32 = 2;

/// How many times a keyring write re-reads and retries before refusing [`Error::Busy`].
pub(crate) const RETRIES: u32 = 8;

/// What replaces `leaf`'s page for the databases in `scope`: entry `page` of the patch object `patch`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Successor {
    pub patch: String,
    pub page: u32,
    /// The database whose lineage subtree the successor applies to: that database and every descendant of it.
    pub scope: [u8; 16],
    /// The tenure of `scope` the erase job recorded it under, so that which tenure named a patch is read from the
    /// compare-and-swap that named it, not from the patch's tag.
    pub tenure: u64,
}

/// A keyring's name within its lineage: one path segment.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyringName(String);

impl KeyringName {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let valid = !name.is_empty() && name.len() <= 200
            && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
        if valid { Ok(Self(name)) } else { Err(Error::Invalid(format!("keyring name {name:?}"))) }
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keyring {
    cover: Cover,
    punctures: BTreeSet<Subtree>,
    successors: BTreeMap<Leaf, BTreeSet<Successor>>,
    /// The name of each object the keyring covers, by ordinal, so that a whole object is found without listing.
    names: BTreeMap<u32, String>,
}

impl Keyring {
    /// A keyring with a fresh root seed.
    pub fn new() -> Result<Self> {
        let mut seed = [0; 32];
        SystemRandom::new().fill(&mut seed).map_err(|_| Error::Unavailable("no system randomness".into()))?;
        Ok(Self { cover: Cover::new(Key32::new(seed)), punctures: BTreeSet::new(), successors: BTreeMap::new(), names: BTreeMap::new() })
    }

    /// `leaf`'s page key, or [`Error::Punctured`].
    pub fn page_key(&self, leaf: Leaf) -> Result<PageKey> {
        Ok(PageKey::derive(&self.cover.leaf(leaf)?, leaf))
    }

    pub fn is_punctured(&self, leaf: Leaf) -> bool { matches!(self.cover.leaf(leaf), Err(Error::Punctured)) }

    pub fn successors(&self, leaf: Leaf) -> impl Iterator<Item = &Successor> {
        self.successors.get(&leaf).into_iter().flatten()
    }

    /// The successor of `leaf` a reader follows: the one recorded for the nearest of `lineage`, the reading database
    /// first and then its ancestors nearest first. A database outside every successor's scope reads the page itself.
    pub fn successor_for(&self, leaf: Leaf, lineage: &[[u8; 16]]) -> Option<&Successor> {
        lineage.iter().find_map(|database| self.successors(leaf).find(|successor| successor.scope == *database))
    }

    pub fn add_successor(&mut self, leaf: Leaf, successor: Successor) -> Result<()> {
        leaf.index()?;
        if successor.patch.is_empty() || successor.patch.len() > usize::from(u16::MAX) {
            return Err(Error::Invalid("a successor's patch name".into()));
        }
        self.successors.entry(leaf).or_default().insert(successor);
        Ok(())
    }

    /// Records `name` as object `object`'s; refuses [`Error::Invalid`] where the ordinal already names another object.
    pub fn name_object(&mut self, object: u32, name: &str) -> Result<()> {
        Leaf { object, page: 0 }.index()?;
        if name.is_empty() || name.len() > usize::from(u16::MAX) {
            return Err(Error::Invalid("an object name".into()));
        }
        match self.names.get(&object) {
            Some(held) if held != name => Err(Error::Invalid(format!("object {object} is already {held}"))),
            Some(_) => Ok(()),
            None => {
                self.names.insert(object, name.to_owned());
                Ok(())
            }
        }
    }

    pub fn object_name(&self, object: u32) -> Option<&str> { self.names.get(&object).map(String::as_str) }

    /// The ordinal and name of every object the keyring names, in ordinal order.
    pub fn objects(&self) -> impl Iterator<Item = (u32, &str)> { self.names.iter().map(|(object, name)| (*object, name.as_str())) }

    pub fn puncture_page(&mut self, leaf: Leaf) -> Result<()> { self.puncture(Subtree::page(leaf)?) }

    /// Punctures every page of `object`, as when the whole object is deleted.
    pub fn puncture_object(&mut self, object: u32) -> Result<()> { self.puncture(Subtree::object(object)?) }

    fn puncture(&mut self, gone: Subtree) -> Result<()> {
        self.cover.puncture(gone);
        self.punctures.insert(gone);
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.put_u8(OBJECT_BITS);
        out.put_u8(PAGE_BITS);
        out.put_u32(u32::try_from(self.cover.0.len()).expect("a cover is bounded by its punctures"));
        for node in &self.cover.0 {
            out.put_u8(node.at.depth);
            out.put_u64(node.at.prefix);
            out.put_slice(node.seed.as_bytes());
        }
        out.put_u32(u32::try_from(self.punctures.len()).expect("punctures fit"));
        for gone in &self.punctures {
            out.put_u8(gone.depth);
            out.put_u64(gone.prefix);
        }
        let successors: Vec<(&Leaf, &Successor)> =
            self.successors.iter().flat_map(|(leaf, all)| all.iter().map(move |successor| (leaf, successor))).collect();
        out.put_u32(u32::try_from(successors.len()).expect("successors fit"));
        for (leaf, successor) in successors {
            out.put_u32(leaf.object);
            out.put_u32(leaf.page);
            out.put_u16(u16::try_from(successor.patch.len()).expect("checked when added"));
            out.put_slice(successor.patch.as_bytes());
            out.put_u32(successor.page);
            out.put_slice(&successor.scope);
            out.put_u64(successor.tenure);
        }
        out.put_u32(u32::try_from(self.names.len()).expect("names fit"));
        for (object, name) in &self.names {
            out.put_u32(*object);
            out.put_u16(u16::try_from(name.len()).expect("checked when named"));
            out.put_slice(name.as_bytes());
        }
        out
    }

    fn decode(mut bytes: &[u8]) -> Result<Self> {
        let corrupt = || Error::Corrupt("a keyring body is truncated".into());
        let need = |bytes: &[u8], n: usize| if bytes.remaining() >= n { Ok(()) } else { Err(corrupt()) };
        need(bytes, 2)?;
        if (bytes.get_u8(), bytes.get_u8()) != (OBJECT_BITS, PAGE_BITS) {
            return Err(Error::Unsupported("a keyring leaf layout this build does not read".into()));
        }
        need(bytes, 4)?;
        let mut nodes = Vec::new();
        for _ in 0..bytes.get_u32() {
            need(bytes, 41)?;
            let at = Subtree { depth: bytes.get_u8(), prefix: bytes.get_u64() };
            let mut seed = [0; 32];
            bytes.copy_to_slice(&mut seed);
            if !at.valid() { return Err(Error::Corrupt("a cover node outside the tree".into())); }
            nodes.push(Node { at, seed: Key32::new(seed) });
        }
        need(bytes, 4)?;
        let mut punctures = BTreeSet::new();
        for _ in 0..bytes.get_u32() {
            need(bytes, 9)?;
            let gone = Subtree { depth: bytes.get_u8(), prefix: bytes.get_u64() };
            if !gone.valid() { return Err(Error::Corrupt("a puncture outside the tree".into())); }
            punctures.insert(gone);
        }
        need(bytes, 4)?;
        let mut successors: BTreeMap<Leaf, BTreeSet<Successor>> = BTreeMap::new();
        for _ in 0..bytes.get_u32() {
            need(bytes, 10)?;
            let leaf = Leaf { object: bytes.get_u32(), page: bytes.get_u32() };
            let length = usize::from(bytes.get_u16());
            need(bytes, length + 28)?;
            let patch = String::from_utf8(bytes[..length].to_vec()).map_err(|_| Error::Corrupt("a patch name".into()))?;
            bytes.advance(length);
            let page = bytes.get_u32();
            let mut scope = [0; 16];
            bytes.copy_to_slice(&mut scope);
            let tenure = bytes.get_u64();
            leaf.index()?;
            successors.entry(leaf).or_default().insert(Successor { patch, page, scope, tenure });
        }
        need(bytes, 4)?;
        let mut names = BTreeMap::new();
        for _ in 0..bytes.get_u32() {
            need(bytes, 6)?;
            let object = bytes.get_u32();
            let length = usize::from(bytes.get_u16());
            need(bytes, length)?;
            let name = String::from_utf8(bytes[..length].to_vec()).map_err(|_| Error::Corrupt("an object name".into()))?;
            bytes.advance(length);
            Leaf { object, page: 0 }.index()?;
            names.insert(object, name);
        }
        if bytes.has_remaining() { return Err(Error::Corrupt("trailing bytes after a keyring".into())); }
        Ok(Self { cover: Cover(nodes), punctures, successors, names })
    }
}

/// The keyrings of the key home, opened under their lineage keys.
pub struct Keyrings {
    lineages: Arc<LineageSecrets>,
}

fn path(lineage: LineageId, name: &KeyringName) -> String { format!("keyrings/{}/{}", lineage.hex(), name.as_str()) }

impl Keyrings {
    pub fn new(lineages: Arc<LineageSecrets>) -> Self { Self { lineages } }

    async fn seal(&self, lineage: LineageId, name: &KeyringName, keyring: &Keyring) -> Result<Vec<u8>> {
        let key = self.lineages.key(lineage).await?;
        let path = path(lineage, name);
        let mut out = KEYRING_FORMAT.to_be_bytes().to_vec();
        out.extend(crate::seal(&key, &aad(&path), &keyring.encode())?);
        Ok(out)
    }

    async fn open(&self, lineage: LineageId, name: &KeyringName, payload: &[u8]) -> Result<Keyring> {
        let (format, sealed) = payload.split_at_checked(4).ok_or_else(|| Error::Corrupt("a keyring lacks its format".into()))?;
        let format = u32::from_be_bytes(format.try_into().expect("four bytes"));
        if format != KEYRING_FORMAT {
            return Err(Error::Unsupported(format!("keyring format {format}, this build reads {KEYRING_FORMAT}")));
        }
        let key = self.lineages.key(lineage).await?;
        Keyring::decode(&crate::open(&key, &aad(&path(lineage, name)), sealed)?)
    }

    /// Stores `keyring` as `name`'s, refusing [`Error::Conflict`] where one is already stored and [`Error::Punctured`]
    /// where the name was retired.
    pub async fn create(&self, lineage: LineageId, name: &KeyringName, keyring: &Keyring) -> Result<()> {
        let sealed = self.seal(lineage, name, keyring).await?;
        self.lineages.home().write(&path(lineage, name), None, &sealed).await
    }

    pub async fn read(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<Keyring>> {
        match self.lineages.home().read(&path(lineage, name)).await? {
            None => Ok(None),
            Some(stored) => Ok(Some(self.open(lineage, name, &stored.payload).await?)),
        }
    }

    /// Applies `change` to `name`'s keyring as freshly read, and writes it by compare-and-swap, re-reading on every
    /// conflict; refuses [`Error::Busy`] after [`RETRIES`] conflicts. Returns the keyring as written.
    pub async fn update(&self, lineage: LineageId, name: &KeyringName, mut change: impl FnMut(&mut Keyring) -> Result<()>) -> Result<Keyring> {
        let home = self.lineages.home();
        for attempt in 0..RETRIES {
            let stored = home.read(&path(lineage, name)).await?
                .ok_or_else(|| Error::Invalid(format!("keyring {} does not exist", name.as_str())))?;
            let current = self.open(lineage, name, &stored.payload).await?;
            let mut next = current.clone();
            change(&mut next)?;
            if next == current { return Ok(next); }
            let sealed = self.seal(lineage, name, &next).await?;
            match home.write(&path(lineage, name), Some(&stored), &sealed).await {
                Ok(()) => return Ok(next),
                Err(Error::Conflict) => tokio::time::sleep(jitter(attempt)).await,
                Err(error) => return Err(error),
            }
        }
        Err(Error::Busy(format!("keyring {} kept changing", name.as_str())))
    }

    /// Retires `name`'s keyring in both buckets, once every object it covers is gone: its seeds are overwritten, and
    /// the name is never created again.
    pub async fn retire(&self, lineage: LineageId, name: &KeyringName) -> Result<()> {
        self.lineages.home().tombstone(&path(lineage, name)).await
    }
}

fn aad(path: &str) -> Vec<u8> { [&KEYRING_FORMAT.to_be_bytes()[..], path.as_bytes()].concat() }

/// A random wait below `2^attempt` milliseconds, capped at 128.
fn jitter(attempt: u32) -> Duration {
    let mut byte = [0; 2];
    let _ = SystemRandom::new().fill(&mut byte);
    let bound = 1u64 << attempt.min(7);
    Duration::from_millis(u64::from(u16::from_be_bytes(byte)) % bound + 1)
}

#[cfg(test)]
mod tests {
    use futures::future::BoxFuture;

    use super::*;
    use crate::{KeyBucket, KeyHome, MemoryKeyBucket, Precondition, Tag, Versioning, MemoryKms};

    const LINEAGE: LineageId = LineageId([4; 16]);

    async fn keyrings(primary: Arc<dyn KeyBucket>, secondary: Arc<dyn KeyBucket>) -> Keyrings {
        let home = Arc::new(KeyHome::open("d", primary, secondary).await.unwrap());
        let lineages = Arc::new(LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([9; 32])))));
        lineages.create(LINEAGE).await.unwrap();
        Keyrings::new(lineages)
    }

    #[tokio::test]
    async fn a_keyring_round_trips_through_the_key_home_and_a_later_format_is_refused() {
        let rings = keyrings(Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b"))).await;
        let name = KeyringName::new("pub-1").unwrap();
        let mut keyring = Keyring::new().unwrap();
        keyring.add_successor(Leaf { object: 0, page: 2 }, Successor { patch: "p".into(), page: 0, scope: [1; 16], tenure: 3 }).unwrap();
        keyring.puncture_page(Leaf { object: 0, page: 2 }).unwrap();
        keyring.name_object(0, "~objects/a/0").unwrap();
        assert!(matches!(keyring.name_object(0, "~objects/a/1"), Err(Error::Invalid(_))), "an ordinal names one object");
        rings.create(LINEAGE, &name, &keyring).await.unwrap();
        assert_eq!(rings.read(LINEAGE, &name).await.unwrap(), Some(keyring.clone()));
        assert_eq!(rings.read(LINEAGE, &name).await.unwrap().unwrap().object_name(0), Some("~objects/a/0"));
        assert!(matches!(rings.create(LINEAGE, &name, &keyring).await, Err(Error::Conflict)));
        let mut later = (KEYRING_FORMAT + 1).to_be_bytes().to_vec();
        later.extend([0; 40]);
        assert!(matches!(rings.open(LINEAGE, &name, &later).await, Err(Error::Unsupported(_))));
        rings.retire(LINEAGE, &name).await.unwrap();
        assert!(matches!(rings.read(LINEAGE, &name).await, Err(Error::Punctured)));
        assert!(matches!(rings.create(LINEAGE, &name, &keyring).await, Err(Error::Punctured)), "a retired name stays retired");
    }

    /// A bucket that runs another writer's whole update just before the first compare-and-swap that replaces a value.
    struct Interleave {
        inner: Arc<MemoryKeyBucket>,
        before: parking_lot::Mutex<Option<BoxFuture<'static, ()>>>,
    }

    impl KeyBucket for Interleave {
        fn name(&self) -> &str { self.inner.name() }
        fn versioning(&self) -> BoxFuture<'_, Result<Versioning>> { self.inner.versioning() }
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<(bytes::Bytes, Tag)>>> { self.inner.get(path) }
        fn put<'a>(&'a self, path: &'a str, bytes: bytes::Bytes, condition: Option<Precondition>) -> BoxFuture<'a, Result<Tag>> {
            Box::pin(async move {
                let before = matches!(condition, Some(Precondition::Matches(_))).then(|| self.before.lock().take()).flatten();
                if let Some(before) = before { before.await; }
                self.inner.put(path, bytes, condition).await
            })
        }
    }

    #[tokio::test]
    async fn a_puncture_and_a_concurrent_successor_both_survive_and_the_punctured_seed_never_returns() {
        let (a, b) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let other = Arc::new(keyrings(a.clone(), b.clone()).await);
        let name = KeyringName::new("pub-2").unwrap();
        other.create(LINEAGE, &name, &Keyring::new().unwrap()).await.unwrap();
        let (gone, kept) = (Leaf { object: 1, page: 1 }, Leaf { object: 1, page: 2 });
        let successor = Successor { patch: "patch".into(), page: 0, scope: [2; 16], tenure: 1 };
        let concurrent = {
            let (other, name, successor) = (Arc::clone(&other), name.clone(), successor.clone());
            Box::pin(async move {
                other.update(LINEAGE, &name, |keyring| keyring.add_successor(kept, successor.clone())).await.unwrap();
            }) as BoxFuture<'static, ()>
        };
        let interleaved = Arc::new(Interleave { inner: a.clone(), before: parking_lot::Mutex::new(Some(concurrent)) });
        let puncturer = keyrings(interleaved, b.clone()).await;
        puncturer.update(LINEAGE, &name, |keyring| keyring.puncture_page(gone)).await.unwrap();

        let stored = other.read(LINEAGE, &name).await.unwrap().unwrap();
        assert!(stored.is_punctured(gone), "the puncture survived the conflict");
        assert_eq!(stored.successors(kept).cloned().collect::<Vec<_>>(), [successor], "the concurrent successor survived");
        other.update(LINEAGE, &name, |keyring| keyring.add_successor(kept, Successor { patch: "later".into(), page: 1, scope: [2; 16], tenure: 2 }))
            .await.unwrap();
        assert!(other.read(LINEAGE, &name).await.unwrap().unwrap().is_punctured(gone), "a later writer cannot restore the seed");
    }
}
