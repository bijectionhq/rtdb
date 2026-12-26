//! Composition laws for the decisions used by the five production callers.

use crate::{
    binding_step::{self as binding, Standing}, pending_step as pending, reaction_retirement_step::{self as retirement, Revision},
    revocation_carry_step as carry, stability_step::{self as stability, Boxing},
};
use vstd::prelude::*;

verus! {

/// A rank without candidates holds in every corpus, and no other rank does.
proof fn only_an_empty_rank_is_unbounded(candidates: nat, centers: bool)
    ensures stability::boxed(candidates as int, centers) is Unbounded <==> candidates == 0,
{
}

/// A rank whose center carries no box is checked at that center alone.
proof fn an_unsound_center_admits_only_itself(candidates: nat)
    requires candidates > 0,
    ensures stability::boxed(candidates as int, false) is Exact,
{
}

/// A nil firing retires nothing, whatever sources it names.
proof fn a_nil_firing_retires_nothing(sources: int, events: bool)
    ensures !retirement::retired(0, sources, events),
{
}

/// A revision is taken only with both of its fields, and the fields are the ones that were read.
proof fn a_recorded_revision_has_both_fields<D, V>(digest: Option<D>, version: Option<V>)
    ensures
        retirement::paired(digest, version) matches Revision::Recorded(d, v) ==> digest == Some(d) && version == Some(v),
        retirement::paired(digest, version) is Absent <==> digest is None && version is None,
{
}

/// A revision that was written is read back.
proof fn a_written_revision_reads_back<D, V>(digest: D, version: V)
    ensures retirement::paired(Some(digest), Some(version)) == Revision::Recorded(digest, version),
{
}

/// An erase of a bound unit frees its point, and nothing else does.
proof fn only_an_erase_frees_a_point(erased: bool)
    ensures
        binding::stands(binding::closed_by(erased)) is Vacant <==> erased,
        binding::stands(binding::closed_by(erased)) != Standing::Freezing,
{
}

/// A scope of one owner takes Home only where that owner is Home.
proof fn one_owner_never_stands_for_another(owner: u32, home: u32)
    requires owner != home,
    ensures !pending::owned(Some(owner), home), pending::owned(None, home),
{
}

/// A reader with limited labels sees no slot of a reaction.
proof fn a_limited_reader_sees_no_reaction(addressed: bool, for_reaction: bool)
    ensures pending::slot(addressed, for_reaction, false) != Some(true),
{
}

/// More patience keeps a pace that fits.
proof fn more_patience_keeps_the_pace(every: u64, patience: u64, longer: u64)
    requires carry::paced(every, patience), patience <= longer,
    ensures carry::paced(every, longer),
{
}

}
