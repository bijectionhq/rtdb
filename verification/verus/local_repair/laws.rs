use crate::anchor::{
    AnchorInstallation, RecoveryCollection, collect_recovery_file, install_anchor,
};
use crate::digest::same_publication_digest;
use vstd::prelude::*;

verus! {

pub fn only_a_same_journal_successor_replaces_an_anchor(
    old_block: i64, old_boundary: i64, new_block: i64, new_boundary: i64, same_digest: bool,
)
    requires old_block >= 0, old_boundary >= 0,
{
    let decision = install_anchor(Some((old_block, old_boundary)), new_block, new_boundary, same_digest);
    if matches!(decision, AnchorInstallation::Replace) {
        assert(new_block > old_block);
        assert(new_boundary > old_boundary);
        assert(new_boundary >> 48 == old_boundary >> 48);
    }
}

pub fn confirming_an_anchor_requires_its_exact_receipt(
    block: i64, boundary: i64, same_digest: bool,
)
    requires block >= 0, boundary >= 0,
{
    let decision = install_anchor(Some((block, boundary)), block, boundary, same_digest);
    assert(matches!(decision, AnchorInstallation::Confirm) == same_digest);
    assert(!matches!(decision, AnchorInstallation::Replace));
}

pub fn files_at_and_after_an_anchor_stay(first: i64, file: i64)
    requires file >= first,
{
    let decision = collect_recovery_file(Some(first), file);
    assert(matches!(decision, RecoveryCollection::Keep));
}

pub fn an_anchored_removal_requires_synchronization(first: i64, file: i64)
    requires file < first,
{
    let decision = collect_recovery_file(Some(first), file);
    assert(matches!(decision, RecoveryCollection::SynchronizeAndRemove));
}

pub fn every_digest_byte_must_match(expected: [u8; 32], observed: [u8; 32], byte: usize)
    requires byte < 32, expected@[byte as int] != observed@[byte as int],
{
    let matches = same_publication_digest(expected, observed);
    assert(!matches);
}

}
