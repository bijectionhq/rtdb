//! Consequences of combining the source, control, custody and posting decisions.

use crate::{
    ArchiveError, archive::Refusal, archive_w42_step, ended_w42_step, seat_w42_step,
    address_history_w42_step::{pruning, Prune},
    scoped_head_w32_step::source_matches,
    scoped_head_w42_step::{check_for, consumes, database_matches, Posture},
};
use vstd::prelude::*;

verus! {

/// When a stored observation passes both checks, it has the right database, register and key.
fn stored_observation_is_bound(same_log: bool, scoped: bool, owner: bool, same_key: bool)
    requires database_matches(Some(same_log)),
{
    let accepted = source_matches(true, scoped, owner, same_key);
    assert(accepted ==> same_log && scoped && owner && same_key);
}

/// A register cannot supply the source of an unregistered observation.
fn no_register_for_a_local_head(scoped: bool, owner: bool, key: bool) {
    let accepted = source_matches(false, scoped, owner, key);
    assert(accepted ==> !scoped);
}

/// Only a parked head at the exact predecessor can ask for its selected control.
proof fn control_requires_parked_predecessor(moving: bool, current: u64, expected: u64, head: Posture)
    requires check_for(moving, current, expected, head) is Selected,
    ensures
        moving,
        current == expected,
        head is Sealed,
        check_for(moving, current, expected, Posture::Open) is LiveWriter,
{
}

/// At a parked predecessor, a single input cannot consume two different controls.
proof fn selected_control_is_unique(current: u64, expected: u64, input: Seq<u8>, first: Seq<u8>, second: Seq<u8>)
    requires
        check_for(true, current, expected, Posture::Sealed) is Selected,
        consumes(input, first),
        consumes(input, second),
    ensures
        current == expected,
        first == second,
{
}

/// No other incarnation or audience can corroborate disposal of the hidden child.
proof fn hidden_drop_identifies_the_reservation(
    dropped: bool, same_parent: bool, same_birth: bool, access: Option<(bool, bool)>,
)
    requires
        ended_w42_step::child(dropped, same_parent),
        ended_w42_step::hidden(same_birth, access),
    ensures
        dropped,
        same_parent,
        same_birth,
        access == Some((true, true)),
{
}

/// The last posting of one place cannot remove a sibling place.
proof fn siblings_survive_pruning(places: usize)
    requires places > 1,
    ensures
        pruning(true, places) == Prune::Place,
        pruning(false, places) == Prune::Nothing,
        pruning(true, 1) == Prune::Table,
{
}

/// Only a fence can postpone an unsuccessful suffix replay until the seal.
proof fn only_fences_defer_replay<E>(fenced: bool, error: E)
    ensures
        seat_w42_step::suffix_result(Err((fenced, error))) is Ok <==> fenced,
        !fenced ==> seat_w42_step::suffix_result(Err((fenced, error))) == Err(error),
{
}

/// Different refusals remain distinguishable to the archive caller.
proof fn archive_errors_distinguish_refusals(first: Refusal, second: Refusal, error: ArchiveError)
    requires
        archive_w42_step::translates(first, error),
        archive_w42_step::translates(second, error),
    ensures first == second,
{
    match error {
        ArchiveError::AuthorityUnavailable => {}
        ArchiveError::GrantRevoked => {}
        ArchiveError::SourceChanged => {}
        ArchiveError::Unavailable => {}
        ArchiveError::ClosurePending => {}
        ArchiveError::PublicationUnknown => {}
        ArchiveError::InvalidHistory => {}
        ArchiveError::OutsideArchive => {}
        ArchiveError::Corrupt => {}
        ArchiveError::Pinned => {}
        ArchiveError::TooLarge => {}
    }
}

}
