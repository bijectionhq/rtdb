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

use keyhome::{Error, Key32, Result};
use rtdb_crypto::symmetric::fill_random;

use super::{
    LineageId, LineageSecrets,
    ggm::{Cover, Leaf, Subtree},
    hex,
    page::PageKey,
};

mod format;
mod rotation;

pub use format::{Keyring, Successor};

const RETRIES: u32 = 8;

/// A keyring's name within its lineage: one path segment.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyringName(String);

impl KeyringName {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let valid = !name.is_empty()
            && !matches!(name.as_str(), "." | "..")
            && name.len() <= 200
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
        if valid {
            Ok(Self(name))
        } else {
            Err(Error::Invalid(format!("keyring name {name:?}")))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Keyring {
    /// A keyring with a fresh root seed.
    pub fn new() -> Result<Self> {
        Ok(Self {
            cover: Cover::new(Key32::random()?),
            punctures: BTreeSet::new(),
            successors: BTreeMap::new(),
            names: BTreeMap::new(),
        })
    }

    /// `leaf`'s page key, or [`Error::Punctured`].
    pub fn page_key(&self, leaf: Leaf) -> Result<PageKey> {
        Ok(PageKey::derive(&self.cover.leaf(leaf)?, leaf))
    }

    pub fn is_punctured(&self, leaf: Leaf) -> bool {
        rotation::is_punctured(self, leaf)
    }

    pub fn successors(&self, leaf: Leaf) -> impl Iterator<Item = &Successor> {
        rotation::successors(self, leaf)
    }

    /// The successor of `leaf` a reader follows: the one recorded for the nearest of `lineage`, the reading database
    /// first and then its ancestors nearest first. A database outside every successor's scope reads the page itself.
    pub fn successor_for(&self, leaf: Leaf, lineage: &[[u8; 16]]) -> Option<&Successor> {
        rotation::successor_for(self, leaf, lineage)
    }

    pub fn add_successor(&mut self, leaf: Leaf, successor: Successor) -> Result<()> {
        rotation::add_successor(self, leaf, successor)
    }

    /// Records `name` as object `object`'s; refuses [`Error::Invalid`] where the ordinal already names another object.
    pub fn name_object(&mut self, object: u32, name: &str) -> Result<()> {
        Leaf { object, page: 0 }.index()?;
        if name.is_empty() || name.len() > usize::from(u16::MAX) {
            return Err(Error::Invalid("an object name".into()));
        }
        match self.names.get(&object) {
            Some(held) if held != name => {
                Err(Error::Invalid(format!("object {object} is already {held}")))
            }
            Some(_) => Ok(()),
            None => {
                self.names.insert(object, name.to_owned());
                Ok(())
            }
        }
    }

    pub fn object_name(&self, object: u32) -> Option<&str> {
        self.names.get(&object).map(String::as_str)
    }

    /// The ordinal and name of every object the keyring names, in ordinal order.
    pub fn objects(&self) -> impl Iterator<Item = (u32, &str)> {
        self.names
            .iter()
            .map(|(object, name)| (*object, name.as_str()))
    }

    pub fn puncture_page(&mut self, leaf: Leaf) -> Result<()> {
        rotation::puncture(self, Subtree::page(leaf)?)
    }

    /// Punctures every page of `object`, as when the whole object is deleted.
    pub fn puncture_object(&mut self, object: u32) -> Result<()> {
        rotation::puncture(self, Subtree::object(object)?)
    }
}

/// The keyrings of the key home, opened under their lineage keys.
pub struct Keyrings {
    lineages: Arc<LineageSecrets>,
}

fn path(lineage: LineageId, name: &KeyringName) -> String {
    format!("keyrings/{}/{}", hex(&lineage.0), name.as_str())
}

impl Keyrings {
    pub fn new(lineages: Arc<LineageSecrets>) -> Self {
        Self { lineages }
    }

    async fn seal(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        keyring: &Keyring,
    ) -> Result<Vec<u8>> {
        let key = self.lineages.key(lineage).await?;
        let path = path(lineage, name);
        format::seal(&key, &path, keyring)
    }

    async fn open(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        payload: &[u8],
    ) -> Result<Keyring> {
        let sealed = format::sealed_payload(payload)?;
        let key = self.lineages.key(lineage).await?;
        format::open(&key, &path(lineage, name), sealed)
    }

    /// Stores `keyring` as `name`'s in both buckets, refusing [`Error::Conflict`] where one is already stored and
    /// [`Error::Punctured`] where the name was retired. A conflict confirms nothing about the stored keyring's
    /// secondary copy, which an earlier create may have failed to follow: [`Self::settle`] brings it there.
    pub async fn create(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        keyring: &Keyring,
    ) -> Result<()> {
        let sealed = self.seal(lineage, name, keyring).await?;
        self.lineages
            .home()
            .write(&path(lineage, name), None, &sealed)
            .await
    }

    pub async fn read(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<Keyring>> {
        match self.lineages.home().read(&path(lineage, name)).await? {
            None => Ok(None),
            Some(stored) => Ok(Some(self.open(lineage, name, stored.payload()).await?)),
        }
    }

    /// Applies `change` to `name`'s keyring as freshly read, and writes it by compare-and-swap, re-reading on every
    /// conflict; refuses [`Error::Busy`] after [`RETRIES`] conflicts. Returns the keyring as written. Success means both
    /// buckets hold the change: where it is already made, as when a retry finds the primary holding the puncture an
    /// earlier attempt wrote before its follow failed, nothing is written but the secondary is still brought up to the
    /// primary's revision.
    pub async fn update(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        mut change: impl FnMut(&mut Keyring) -> Result<()>,
    ) -> Result<Keyring> {
        let home = self.lineages.home();
        let path = path(lineage, name);
        for attempt in 0..RETRIES {
            let stored = home
                .read(&path)
                .await?
                .ok_or_else(|| Error::NotFound(name.as_str().to_owned()))?;
            let current = self.open(lineage, name, stored.payload()).await?;
            let mut next = current.clone();
            change(&mut next)?;
            if next == current {
                let settled = home
                    .settle(&path)
                    .await?
                    .ok_or_else(|| Error::NotFound(name.as_str().to_owned()))?;
                return self.open(lineage, name, settled.payload()).await;
            }
            let sealed = self.seal(lineage, name, &next).await?;
            match home.write(&path, Some(&stored), &sealed).await {
                Ok(()) => return Ok(next),
                Err(Error::Conflict) => tokio::time::sleep(jitter(attempt)).await,
                Err(error) => return Err(error),
            }
        }
        Err(Error::Busy(format!(
            "keyring {} kept changing",
            name.as_str()
        )))
    }

    /// Retires `name`'s keyring in both buckets, once every object it covers is gone: its seeds are overwritten, and
    /// the name is never created again. Retiring a retired keyring succeeds once the secondary holds the tombstone too.
    pub async fn retire(&self, lineage: LineageId, name: &KeyringName) -> Result<()> {
        self.lineages.home().tombstone(&path(lineage, name)).await
    }

    /// Brings the secondary bucket's copy of `name`'s keyring up to the primary's, and answers once it holds the
    /// primary's revision or a later one. Every revision of a keyring holds every puncture of the revisions before it,
    /// so a puncture read in the keyring before this call is then in both buckets: an erase is complete in the key home
    /// once its punctures are read in the keyring and this succeeds afterwards. It reads no key material.
    ///
    /// It needs the primary: while the primary is unreachable, or the secondary refuses the copy, it refuses
    /// [`Error::Unavailable`] (or [`Error::Busy`] under contention), and the keyring may still be behind in the
    /// secondary. A keyring the key home does not hold refuses [`Error::NotFound`].
    pub async fn settle(&self, lineage: LineageId, name: &KeyringName) -> Result<Settled> {
        match self.lineages.home().settle(&path(lineage, name)).await {
            Ok(Some(_)) => Ok(Settled::Live),
            Ok(None) => Err(Error::NotFound(name.as_str().to_owned())),
            Err(Error::Punctured) => Ok(Settled::Retired),
            Err(error) => Err(error),
        }
    }
}

/// What [`Keyrings::settle`] found both buckets of the key home holding for a keyring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The secondary holds the primary's revision of the keyring, or a later one: every puncture the primary held is
    /// in both.
    Live,
    /// Both buckets hold the keyring's tombstone: its seeds are gone from both.
    Retired,
}

/// A random wait below `2^attempt` milliseconds, capped at 128.
fn jitter(attempt: u32) -> Duration {
    let mut byte = [0; 2];
    let _ = fill_random(&mut byte);
    let bound = 1u64 << attempt.min(7);
    Duration::from_millis(u64::from(u16::from_be_bytes(byte)) % bound + 1)
}
