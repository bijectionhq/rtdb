//! Successor and puncture decisions on a decoded keyring.

use std::collections::BTreeSet;

use keyhome::{Error, Result};

use super::super::{edit_step, ggm::{Leaf, Subtree}};

use super::format::{Keyring, Successor};

pub(super) fn is_punctured(keyring: &Keyring, leaf: Leaf) -> bool {
    matches!(keyring.cover.leaf(leaf), Err(Error::Punctured))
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
    if !super::keyring_step::names_object(successor.patch.len()) {
        return Err(Error::Invalid("a successor's patch name".into()));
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
    next.iter().try_for_each(|successor| add_successor(keyring, leaf, successor.clone()))
}

pub(super) fn puncture(keyring: &mut Keyring, gone: Subtree) -> Result<()> {
    keyring.cover.puncture(gone);
    keyring.punctures.insert(gone);
    Ok(())
}
