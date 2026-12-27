//! Composition laws for the production decisions mounted here.

use crate::{counts::{self, TextBounds, TextStatistics}, pending_step as pending, revocation_carry_step as carry, stability_step::{self as stability, Boxing}};
use vstd::prelude::*;

verus! {

/// Full bands admit exactly the valid integer counts of the original term width.
/// The scorer independently checks its rounded average.
fn empty_rank_admits_exactly_the_valid_counts(now: &TextStatistics, terms: usize) -> (out: bool)
    ensures out <==> (counts::valid(now) && now.frequencies@.len() == terms),
{
    let bounds = TextBounds::uniform(terms, stability::every_count());
    let admitted = bounds.admits_counts(now, terms);
    proof {
        assert(bounds.documents.max == i128::MAX);
        if counts::valid(now) && now.frequencies@.len() == terms {
            assert forall|i: int| 0 <= i < terms implies
                bounds.frequencies@[i].min <= #[trigger] now.frequencies@[i] <= bounds.frequencies@[i].max by {
                assert(bounds.frequencies@[i] == bounds.documents);
            }
        }
    }
    admitted
}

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

/// A revision is taken only with both of its fields, and the fields are the ones that were read.
fn a_recorded_revision_has_both_fields<D>(digest: Option<D>, version: Option<u64>)
    -> (opened: Result<Option<(D, u64)>, ()>)
    ensures
        opened matches Ok(Some((d, v))) ==> digest == Some(d) && version == Some(v),
        opened == Ok(None) <==> digest is None && version is None,
        opened is Err <==> (digest is Some) != (version is Some),
{
    retirement::read_policy(digest, version)
}

/// A revision that was written is read back.
fn a_written_revision_reads_back<D>(digest: D, version: u64) -> (opened: Result<Option<(D, u64)>, ()>)
    ensures opened == Ok(Some((digest, version))),
{
    let (bytes, at) = retirement::write_policy(Some((digest, version)));
    retirement::read_policy(bytes, at)
}

fn inherited_evidence_preserves_the_original_cut<T>(cut: T, at: u64, terminal: bool, restores: bool, dues: bool)
    -> (out: Option<T>)
    requires at > 0,
    ensures out == Some(cut),
{
    let evidence = pending::open_cut(Some((cut, at)), true, terminal, restores, dues);
    assert(evidence == Some(pending::PendingCut::Inherited(cut)));
    match evidence {
        Some(opened) => opened.through(),
        None => None,
    }
}

/// A scope of one owner takes Home only where that owner is Home.
proof fn one_owner_never_stands_for_another(owner: u32, home: u32)
    requires owner != home,
    ensures !pending::owned(Some(owner), home), pending::owned(None, home),
{
}

/// More patience keeps a pace that fits.
proof fn more_patience_keeps_the_pace(every: u64, patience: u64, longer: u64)
    requires carry::paced(every, patience), patience <= longer,
    ensures carry::paced(every, longer),
{
}

}
