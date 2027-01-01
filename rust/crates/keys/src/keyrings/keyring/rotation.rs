//! Successor and puncture decisions on a decoded keyring.

#[path = "rotation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rotation_step;

use std::collections::BTreeSet;

use keyhome::{Error, Result};

use super::super::{edit_step, ggm::{Leaf, Subtree}};

use super::{Keyring, Successor, keyring_step};

pub(super) fn is_punctured(keyring: &Keyring, leaf: Leaf) -> bool {
    let failure = keyring.cover.leaf(leaf).err().map(|error| matches!(error, super::super::LeafError::Punctured));
    rotation_step::punctured(failure)
}

pub(super) fn successors(keyring: &Keyring, leaf: Leaf) -> impl Iterator<Item = &Successor> {
    keyring.successors.get(&leaf).into_iter().flatten()
}

pub(super) fn successor_for<'a>(
    keyring: &'a Keyring,
    leaf: Leaf,
    lineage: &[[u8; 16]],
) -> Option<&'a Successor> {
    lineage.iter().find_map(|database| {
        successors(keyring, leaf).find(|successor| {
            edit_step::same_scope(u128::from_be_bytes(successor.scope), u128::from_be_bytes(*database))
        })
    })
}

pub(super) fn add_successor(keyring: &mut Keyring, leaf: Leaf, successor: Successor) -> Result<()> {
    leaf.index()?;
    if !rotation_step::admit_one(successor.patch.len()) {
        return Err(invalid_patch());
    }
    keyring
        .successors
        .entry(leaf)
        .or_default()
        .insert(successor);
    Ok(())
}

/// Puts `next` in the place of every successor of `leaf`.
pub(super) fn replace_successors(keyring: &mut Keyring, leaf: Leaf, next: &BTreeSet<Successor>) -> Result<()> {
    keyring.successors.remove(&leaf);
    if !rotation_step::needs_leaf(next.len()) { return Ok(()); }
    leaf.index()?;
    let bad = next.iter().enumerate().find_map(|(i, successor)| rotation_step::rejected_patch(i, successor.patch.len()));
    let (keep, complete) = rotation_step::replacement(next.len(), bad);
    install_prefix(keyring, leaf, next, keep, complete)
}

fn install_prefix(
    keyring: &mut Keyring, leaf: Leaf, next: &BTreeSet<Successor>, keep: Option<usize>, complete: bool,
) -> Result<()> {
    if let Some(count) = keep {
        let set = if complete { next.clone() } else { next.iter().take(count).cloned().collect() };
        keyring.successors.insert(leaf, set);
    }
    if complete { Ok(()) } else { Err(invalid_patch()) }
}

fn invalid_patch() -> Error {
    Error::Invalid("a successor's patch name".into())
}

pub(super) fn puncture(keyring: &mut Keyring, gone: Subtree) -> Result<()> {
    keyring.cover.puncture(gone);
    keyring.punctures.insert(gone);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyrings::ggm::Cover;

    #[test]
    fn a_failed_replacement_keeps_only_the_valid_prefix() {
        let mut ring = Keyring {
            closed_through: 0, cover: Cover::from_nodes(Vec::new()), punctures: BTreeSet::new(),
            successors: Default::default(), names: Default::default(),
        };
        let leaf = Leaf { object: 1, page: 2 };
        let patch = |name: &str| Successor { patch: name.into(), page: 0, scope: [1; 16], segment: 0 };
        add_successor(&mut ring, leaf, patch("old")).unwrap();
        let invalid = "m".repeat(usize::from(u16::MAX) + 1);
        let next = BTreeSet::from([patch("a"), patch(&invalid), patch("z")]);
        assert!(replace_successors(&mut ring, leaf, &next).is_err());
        assert_eq!(ring.successors[&leaf], BTreeSet::from([patch("a")]));
        replace_successors(&mut ring, leaf, &BTreeSet::new()).unwrap();
        assert!(!ring.successors.contains_key(&leaf));
        let outside = Leaf { object: u32::MAX, page: 0 };
        replace_successors(&mut ring, outside, &BTreeSet::new()).unwrap();
        assert!(replace_successors(&mut ring, outside, &next).is_err());
    }
}
