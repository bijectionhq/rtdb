//! The stored keyring format and its decoded fields.

#[path = "format_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod format_step;
use format_step as step;

use std::collections::{BTreeMap, BTreeSet};

use {keyhome::{Error, Result, open as open_sealed, seal as seal_bytes}, logkeeper_primitives::Key32};
use {rtdb_storage_encoding::byte_reader::{Misread, Reader}, rtdb_value::codec::{ImageError, image, read_image}};

use super::{
    successor_fields::{PatchPage, SourcePage},
    stored::{self, Entry, NAMES, NODES, PUNCTURES, SUCCESSORS, Shape, Unsound},
    super::ggm::{Cover, Leaf, Node, OBJECT_BITS, PAGE_BITS, Subtree},
};

/// The keyring format this build writes and the highest it reads.
pub const KEYRING_FORMAT: u32 = 4;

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
    /// Every swap generation up to this one is closed: no erase at or below it changes the keyring. It only rises.
    pub(super) closed_through: u64,
    pub(super) cover: Cover,
    pub(super) punctures: BTreeSet<Subtree>,
    pub(super) successors: BTreeMap<Leaf, BTreeSet<Successor>>,
    /// The name of each object the keyring covers, by ordinal, so that a whole object is found without listing.
    pub(super) names: BTreeMap<u32, String>,
}

pub(super) fn seal(key: &Key32, path: &str, keyring: &Keyring, entropy: &dyn bijection_effects::Entropy) -> Result<Vec<u8>> {
    exclude_punctures(&keyring.cover, &keyring.punctures)?;
    let body = encode(keyring)?;
    // A keyring that does not open again would lose its databases, so none is stored.
    decode(&body)?;
    let mut out = step::format_bytes(KEYRING_FORMAT).to_vec();
    out.extend(seal_bytes(key, &aad(path), &body, entropy)?);
    Ok(out)
}

pub(super) fn sealed_payload(payload: &[u8]) -> Result<&[u8]> {
    let (format, sealed) = payload
        .split_first_chunk::<4>()
        .ok_or_else(|| Error::Corrupt("a keyring lacks its format".into()))?;
    let format = step::read_format(*format);
    if !step::supported(format, KEYRING_FORMAT) {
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
    [&step::format_bytes(KEYRING_FORMAT)[..], path.as_bytes()].concat()
}

fn corrupt(what: &str) -> Error { Error::Corrupt(what.into()) }

/// Appends the count of a run and its entries.
fn put_run<'a>(out: &mut Vec<u8>, shape: Shape, count: usize, mut entries: impl Iterator<Item = Entry<'a>>) -> Result<()> {
    let too_much = || Error::Invalid("a keyring holds more than its format can count".into());
    out.extend(step::run_count(count).ok_or_else(too_much)?.to_be_bytes());
    if entries.all(|entry| entry.write(shape, out)) { Ok(()) } else { Err(too_much()) }
}

fn subtree_head(at: Subtree) -> [u8; 9] {
    step::subtree_bytes(at.depth, at.prefix.to_be_bytes())
}

fn encode(keyring: &Keyring) -> Result<Vec<u8>> {
    let mut out = step::leaf_layout(OBJECT_BITS, PAGE_BITS).to_vec();
    out.extend(keyring.closed_through.to_be_bytes());
    let nodes: Vec<_> = keyring.cover.nodes.iter().map(|node| (subtree_head(node.at), node)).collect();
    put_run(&mut out, NODES, nodes.len(), nodes.iter()
        .map(|(head, node)| Entry { head, text: &[], tail: node.seed.as_bytes() }))?;

    let punctures: Vec<_> = keyring.punctures.iter().map(|gone| subtree_head(*gone)).collect();
    put_run(&mut out, PUNCTURES, punctures.len(), punctures.iter().map(|head| Entry { head, text: &[], tail: &[] }))?;

    let successors: Vec<_> = keyring
        .successors
        .iter()
        .flat_map(|(leaf, all)| all.iter().map(move |successor| (leaf, successor)))
        .map(|(leaf, successor)| {
            let head = image(&SourcePage { object: leaf.object, page: leaf.page });
            let tail = image(&PatchPage { page: successor.page, scope: successor.scope, segment: successor.segment });
            (head, successor.patch.as_bytes(), tail)
        })
        .collect();
    put_run(&mut out, SUCCESSORS, successors.len(), successors.iter()
        .map(|(head, text, tail)| Entry { head, text, tail }))?;

    let names: Vec<_> = keyring.names.iter().map(|(object, name)| (object.to_be_bytes(), name.as_bytes())).collect();
    put_run(&mut out, NAMES, names.len(), names.iter().map(|(head, text)| Entry { head, text, tail: &[] }))?;
    Ok(out)
}

fn read_subtree(entry: &Entry<'_>) -> std::result::Result<Subtree, Misread> {
    let (depth, prefix) = step::subtree_fields(Reader::new(entry.head).array()?);
    Ok(Subtree { depth, prefix: u64::from_be_bytes(prefix) })
}

fn read_successor(entry: &Entry<'_>) -> std::result::Result<(Leaf, PatchPage), ImageError> {
    let SourcePage { object, page } = read_image(entry.head)?;
    Ok((Leaf { object, page }, read_image(entry.tail)?))
}

fn text(entry: &Entry<'_>, what: &str) -> Result<String> {
    String::from_utf8(entry.text.to_vec()).map_err(|_| corrupt(what))
}

fn read_nodes(entries: &[Entry<'_>]) -> Result<Vec<Node>> {
    let cut = |_: Misread| corrupt("a keyring body is truncated");
    let mut nodes = Vec::with_capacity(entries.len());
    for entry in entries {
        let at = read_subtree(entry).map_err(cut)?;
        let seed = Reader::new(entry.tail).array().map_err(cut)?;
        if !at.valid() { return Err(corrupt("a cover node outside the tree")); }
        nodes.push(Node { at, seed: Key32::new(seed) });
    }
    Ok(nodes)
}

fn read_punctures(entries: &[Entry<'_>]) -> Result<BTreeSet<Subtree>> {
    let cut = |_: Misread| corrupt("a keyring body is truncated");
    let mut punctures = BTreeSet::new();
    for entry in entries {
        let gone = read_subtree(entry).map_err(cut)?;
        if !gone.valid() { return Err(corrupt("a puncture outside the tree")); }
        punctures.insert(gone);
    }
    Ok(punctures)
}

/// The one keyring that is stored as `bytes`. Entries in another order than [`encode`] writes, or twice, are refused.
fn decode(bytes: &[u8]) -> Result<Keyring> {
    let cut = |_: Misread| corrupt("a keyring body is truncated");
    let mut input = Reader::new(bytes);
    if !step::reads_layout(input.array().map_err(cut)?, OBJECT_BITS, PAGE_BITS) {
        return Err(Error::Unsupported(
            "a keyring leaf layout this build does not read".into(),
        ));
    }
    let closed_through = input.u64_be().map_err(cut)?;
    let stored = stored::read(input.left()).map_err(|unsound| corrupt(match unsound {
        Unsound::Truncated => "a keyring body is truncated",
        Unsound::Trailing => "trailing bytes after a keyring",
        Unsound::Order => "a keyring's entries are out of order or stand there twice",
    }))?;

    let nodes = read_nodes(&stored.nodes)?;
    let punctures = read_punctures(&stored.punctures)?;
    let mut successors: BTreeMap<Leaf, BTreeSet<Successor>> = BTreeMap::new();
    for entry in &stored.successors {
        let (leaf, PatchPage { page, scope, segment }) = read_successor(entry)
            .map_err(|_| corrupt("a keyring body is truncated"))?;
        leaf.index()?;
        let patch = text(entry, "a patch name")?;
        successors.entry(leaf).or_default().insert(Successor { patch, page, scope, segment });
    }
    let mut names = BTreeMap::new();
    for entry in &stored.names {
        let object = Reader::new(entry.head).u32_be().map_err(cut)?;
        Leaf { object, page: 0 }.index()?;
        names.insert(object, text(entry, "an object name")?);
    }
    let cover = Cover::from_nodes(nodes);
    exclude_punctures(&cover, &punctures)?;
    Ok(Keyring {
        closed_through,
        cover,
        punctures,
        successors,
        names,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(names: &[(u32, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (object, name) in names {
            assert!(Entry { head: &object.to_be_bytes(), text: name.as_bytes(), tail: &[] }.write(NAMES, &mut out));
        }
        out
    }

    fn successor(patch: &str, segment: u64) -> Successor {
        Successor { patch: patch.into(), page: 1, scope: [7; 16], segment }
    }

    fn keyring() -> Keyring {
        let leaf = |page| Leaf { object: 1, page };
        Keyring {
            closed_through: 15,
            cover: Cover::from_nodes(Vec::new()),
            punctures: [2, 1].map(|page| Subtree::page(leaf(page)).unwrap()).into(),
            // The order of the texts is not that of their lengths, which stand before them.
            successors: [(leaf(1), ["b", "aa", ""].map(|patch| successor(patch, 9)).into()), (leaf(2), [successor("b", 1)].into())].into(),
            names: [(2, "first".into()), (1, "second".into())].into(),
        }
    }

    #[test]
    fn lineage_order_precedes_patch_order_and_requires_the_entire_scope() {
        let leaf = Leaf { object: 1, page: 1 };
        let parent = successor("a", 1);
        let child = Successor { scope: [8; 16], ..successor("z", 2) };
        let mut other = child.scope;
        other[15] ^= 1;
        let mut ring = keyring();
        ring.successors.insert(leaf, [parent.clone(), child.clone()].into());
        assert_eq!(ring.successor_for(leaf, &[child.scope, parent.scope]), Some(&child));
        assert_eq!(ring.successor_for(leaf, &[other, parent.scope]), Some(&parent));
        assert_eq!(ring.successor_for(leaf, &[other]), None);
        assert_eq!(ring.successor_for(leaf, &[]), None);
    }

    #[test]
    fn successor_fields_keep_the_run_order_and_refuse_extra_bytes() {
        let head = image(&SourcePage { object: 0x01020304, page: 0x05060708 });
        let mut tail = image(&PatchPage { page: 0x090a0b0c, scope: [13; 16], segment: 0x0e0f101112131415 });
        assert_eq!(head, [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(tail, [&[9, 10, 11, 12][..], &[13; 16], &[14, 15, 16, 17, 18, 19, 20, 21]].concat());
        assert_eq!((head.len(), tail.len()), (SUCCESSORS.head, SUCCESSORS.tail));
        tail.push(0);
        assert!(read_successor(&Entry { head: &head, text: b"patch", tail: &tail }).is_err());
    }

    #[test]
    fn a_keyring_opens_as_it_was_written() {
        let keyring = keyring();
        assert_eq!(decode(&encode(&keyring).unwrap()).unwrap(), keyring);
    }

    #[test]
    fn one_object_has_one_name_and_each_run_one_order() {
        let bytes = encode(&keyring()).unwrap();
        let sound = named(&[(1, "second"), (2, "first")]);
        let at = bytes.len() - sound.len();
        assert_eq!(bytes[at..], sound);
        for other in [[(1, "second"), (1, "second")], [(1, "first"), (1, "second")], [(2, "first"), (1, "second")]] {
            let other = [&bytes[..at], &named(&other)].concat();
            let refused = decode(&other).unwrap_err();
            assert!(matches!(&refused, Error::Corrupt(why) if why.contains("out of order")), "{refused:?}");
        }
        // The two punctures stand behind the layout, the swap floor and the counts of the nodes and of them.
        let mut turned = bytes.clone();
        let (first, second) = turned[18..36].split_at_mut(9);
        first.swap_with_slice(second);
        assert!(decode(&turned).is_err());
    }

    #[test]
    fn cut_or_longer_bytes_are_no_keyring() {
        let bytes = encode(&keyring()).unwrap();
        for end in 0..bytes.len() { assert!(decode(&bytes[..end]).is_err(), "{end}"); }
        assert!(decode(&[&bytes[..], &[0]].concat()).is_err());
    }
}
