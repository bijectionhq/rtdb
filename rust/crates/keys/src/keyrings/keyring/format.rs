//! The stored keyring format and its decoded fields.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut};

use keyhome::{Error, Key32, Result, open as open_sealed, seal as seal_bytes};

use super::super::ggm::{Cover, Leaf, Node, OBJECT_BITS, PAGE_BITS, Subtree};

/// The keyring format this build writes and the highest it reads.
pub const KEYRING_FORMAT: u32 = 3;

/// What replaces `leaf`'s page for the databases in `scope`: entry `page` of the patch object `patch`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Successor {
    pub patch: String,
    pub page: u32,
    /// The database whose lineage subtree the successor applies to: that database and every descendant of it.
    pub scope: [u8; 16],
    /// The segment ordinal of `scope` the erase job recorded it under, so that which segment named a patch is read from
    /// the compare-and-swap that named it, not from the patch's tag.
    pub segment: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keyring {
    pub(super) cover: Cover,
    pub(super) punctures: BTreeSet<Subtree>,
    pub(super) successors: BTreeMap<Leaf, BTreeSet<Successor>>,
    /// The name of each object the keyring covers, by ordinal, so that a whole object is found without listing.
    pub(super) names: BTreeMap<u32, String>,
}

pub(super) fn seal(key: &Key32, path: &str, keyring: &Keyring, entropy: &dyn logkeeper_contract::effects::Entropy) -> Result<Vec<u8>> {
    exclude_punctures(&keyring.cover, &keyring.punctures)?;
    let mut out = KEYRING_FORMAT.to_be_bytes().to_vec();
    out.extend(seal_bytes(key, &aad(path), &encode(keyring)?, entropy)?);
    Ok(out)
}

pub(super) fn sealed_payload(payload: &[u8]) -> Result<&[u8]> {
    let (format, sealed) = payload
        .split_first_chunk::<4>()
        .ok_or_else(|| Error::Corrupt("a keyring lacks its format".into()))?;
    let format = u32::from_be_bytes(*format);
    if format != KEYRING_FORMAT {
        return Err(Error::Unsupported(format!(
            "keyring format {format}, this build reads {KEYRING_FORMAT}"
        )));
    }
    Ok(sealed)
}

pub(super) fn open(key: &Key32, path: &str, sealed: &[u8]) -> Result<Keyring> {
    decode(&open_sealed(key, &aad(path), sealed)?)
}

/// No keyring is stored or read that still derives a page it records as punctured.
fn exclude_punctures(cover: &Cover, punctures: &BTreeSet<Subtree>) -> Result<()> {
    if cover.excludes(punctures) { return Ok(()); }
    Err(Error::Corrupt("a keyring cover overlaps itself or a page it punctured".into()))
}

fn aad(path: &str) -> Vec<u8> {
    [&KEYRING_FORMAT.to_be_bytes()[..], path.as_bytes()].concat()
}

/// `length` in the width that the format counts it by.
fn counted<N: TryFrom<usize>>(length: usize) -> Result<N> {
    N::try_from(length).map_err(|_| Error::Invalid("a keyring holds more than its format can count".into()))
}

fn encode(keyring: &Keyring) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.put_u8(OBJECT_BITS);
    out.put_u8(PAGE_BITS);
    out.put_u32(counted(keyring.cover.nodes.len())?);
    for node in &keyring.cover.nodes {
        out.put_u8(node.at.depth);
        out.put_u64(node.at.prefix);
        out.put_slice(node.seed.as_bytes());
    }
    out.put_u32(counted(keyring.punctures.len())?);
    for gone in &keyring.punctures {
        out.put_u8(gone.depth);
        out.put_u64(gone.prefix);
    }
    let successors: Vec<(&Leaf, &Successor)> = keyring
        .successors
        .iter()
        .flat_map(|(leaf, all)| all.iter().map(move |successor| (leaf, successor)))
        .collect();
    out.put_u32(counted(successors.len())?);
    for (leaf, successor) in successors {
        out.put_u32(leaf.object);
        out.put_u32(leaf.page);
        out.put_u16(counted(successor.patch.len())?);
        out.put_slice(successor.patch.as_bytes());
        out.put_u32(successor.page);
        out.put_slice(&successor.scope);
        out.put_u64(successor.segment);
    }
    out.put_u32(counted(keyring.names.len())?);
    for (object, name) in &keyring.names {
        out.put_u32(*object);
        out.put_u16(counted(name.len())?);
        out.put_slice(name.as_bytes());
    }
    Ok(out)
}

fn decode(mut bytes: &[u8]) -> Result<Keyring> {
    let corrupt = || Error::Corrupt("a keyring body is truncated".into());
    let need = |bytes: &[u8], n: usize| {
        if bytes.remaining() >= n {
            Ok(())
        } else {
            Err(corrupt())
        }
    };
    need(bytes, 2)?;
    if (bytes.get_u8(), bytes.get_u8()) != (OBJECT_BITS, PAGE_BITS) {
        return Err(Error::Unsupported(
            "a keyring leaf layout this build does not read".into(),
        ));
    }
    need(bytes, 4)?;
    let mut nodes = Vec::new();
    for _ in 0..bytes.get_u32() {
        need(bytes, 41)?;
        let at = Subtree {
            depth: bytes.get_u8(),
            prefix: bytes.get_u64(),
        };
        let mut seed = [0; 32];
        bytes.copy_to_slice(&mut seed);
        if !at.valid() {
            return Err(Error::Corrupt("a cover node outside the tree".into()));
        }
        nodes.push(Node {
            at,
            seed: Key32::new(seed),
        });
    }
    need(bytes, 4)?;
    let mut punctures = BTreeSet::new();
    for _ in 0..bytes.get_u32() {
        need(bytes, 9)?;
        let gone = Subtree {
            depth: bytes.get_u8(),
            prefix: bytes.get_u64(),
        };
        if !gone.valid() {
            return Err(Error::Corrupt("a puncture outside the tree".into()));
        }
        punctures.insert(gone);
    }
    need(bytes, 4)?;
    let mut successors: BTreeMap<Leaf, BTreeSet<Successor>> = BTreeMap::new();
    for _ in 0..bytes.get_u32() {
        need(bytes, 10)?;
        let leaf = Leaf {
            object: bytes.get_u32(),
            page: bytes.get_u32(),
        };
        let length = usize::from(bytes.get_u16());
        need(bytes, length + 28)?;
        let (patch, rest) = bytes.split_at_checked(length).ok_or_else(corrupt)?;
        let patch = String::from_utf8(patch.to_vec())
            .map_err(|_| Error::Corrupt("a patch name".into()))?;
        bytes = rest;
        let page = bytes.get_u32();
        let mut scope = [0; 16];
        bytes.copy_to_slice(&mut scope);
        let segment = bytes.get_u64();
        leaf.index()?;
        successors.entry(leaf).or_default().insert(Successor {
            patch,
            page,
            scope,
            segment,
        });
    }
    need(bytes, 4)?;
    let mut names = BTreeMap::new();
    for _ in 0..bytes.get_u32() {
        need(bytes, 6)?;
        let object = bytes.get_u32();
        let length = usize::from(bytes.get_u16());
        let (name, rest) = bytes.split_at_checked(length).ok_or_else(corrupt)?;
        let name = String::from_utf8(name.to_vec())
            .map_err(|_| Error::Corrupt("an object name".into()))?;
        bytes = rest;
        Leaf { object, page: 0 }.index()?;
        names.insert(object, name);
    }
    if bytes.has_remaining() {
        return Err(Error::Corrupt("trailing bytes after a keyring".into()));
    }
    let cover = Cover::from_nodes(nodes);
    exclude_punctures(&cover, &punctures)?;
    Ok(Keyring {
        cover,
        punctures,
        successors,
        names,
    })
}
