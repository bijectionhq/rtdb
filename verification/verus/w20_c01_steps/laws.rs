//! Composition laws for the decisions used by the six production callers.

use crate::{
    bucket_ledger_step, column_type::{EndWidth, KeyWidth}, column_type_step,
    custody_observation::{Sent, covers},
    edep_opening_step::{self, Observed}, edep_step, ended_step::{self, EndFacts}, reads_step::{self, Trace},
};
use vstd::prelude::*;

verus! {

/// The form in which a reader gets what a server states.
spec fn sent_as(observed: Observed) -> Sent {
    match observed {
        Observed::Base(version) => Sent::Version(version),
        Observed::NoneThrough(looked) => Sent::NoneThrough(looked),
    }
}


/// M59: a stated version survives, and a negative statement covers exactly the cut examined.
fn what_a_server_states_opens_at_its_cut(dependency: Option<u64>, cut: u64) {
    let stated = edep_opening_step::stated(dependency, cut);
    assert(covers(sent_as(stated), cut));
    let sent = match stated {
        Observed::Base(version) => Sent::Version(version),
        Observed::NoneThrough(looked) => Sent::NoneThrough(looked),
    };
    assert(sent == sent_as(stated));
    let answer = crate::custody_observation::observed(sent, cut);
    assert(answer == Ok(dependency));
}

/// A dependency that is stated beside a refusal is never refused for the cut that such an answer owes.
proof fn a_stated_dependency_of_a_refusal_opens(observed: Observed)
    ensures covers(sent_as(observed), 0),
{
}


/// A report with no owner never becomes an absent report, even at cut zero.
/// In particular a negative observation is judged against the owner's own horizon.
fn owner_progress_at_its_cut(id: u32, through: u64, observation: Sent, page_version: u64) {
    let absent = edep_opening_step::owner_progress(None::<(Option<u32>, u64, Sent)>);
    let lost = edep_opening_step::owner_progress(Some((None, through, observation)));
    assert(absent == Ok(None));
    assert(lost is Err);
    match edep_opening_step::owner_progress(Some((Some(id), through, observation))) {
        Ok(Some((cut, evidence))) => {
            assert(cut == through && evidence == observation);
            let opened = crate::custody_observation::observed(evidence, cut);
            assert((opened is Ok) == covers(observation, through));
            if let Ok(version) = opened {
                let page = edep_step::seen(Some(page_version));
                let progress = edep_step::seen(version);
                let joined = edep_step::newest(page, progress);
                match observation {
                    Sent::Version(v) => {
                        assert(joined == Ok(Some((edep_step::Opening::SingleLog,
                            if page_version >= v { page_version } else { v }))));
                    },
                    Sent::NoneThrough(looked) => {
                        assert(through <= looked && joined == Ok(page));
                    },
                    Sent::Nothing | Sent::Unnamed => assert(false),
                }
            }
        },
        _ => assert(false),
    }
}

/// Reversing the observations preserves both the maximum and a refusal of incompatible logs.
fn the_newest_version_ignores_the_order(
    page: Option<(edep_step::Opening, u64)>, owner: Option<(edep_step::Opening, u64)>,
) {
    let first = edep_step::newest(page, owner);
    let second = edep_step::newest(owner, page);
    assert(first == second);
}

/// The register is read only after both of the places that a disposal clears.
proof fn the_register_is_read_last(last: Option<Trace>)
    ensures reads_step::traces_read(last) <= reads_step::traces_read(Some(Trace::Register)),
        reads_step::traces_read(last) == reads_step::traces_read(Some(Trace::Register)) ==> last == Some(Trace::Register),
{
}

/// The record that a disposal writes of an end agrees with every later look at the same head.
proof fn a_record_agrees_with_its_own_head(facts: EndFacts)
    ensures ended_step::same_end(facts, facts),
{
}

/// A record from before the times and the order were kept is judged by its place alone.
proof fn an_old_record_is_judged_by_its_place(kept: EndFacts, read: EndFacts)
    requires kept.unreadable_by is None, kept.dropped_at is None, kept.ordered is None,
    ensures ended_step::same_end(kept, read) <==> kept.head_version == read.head_version && kept.position == read.position,
{
}

/// Which bucket is looked at first changes neither the oldest expiry nor the count.
proof fn overdue_buckets_are_told_in_any_order(oldest: i64, buckets: u64, one: i64, other: i64)
    ensures
        bucket_ledger_step::older_of(bucket_ledger_step::older_of(oldest, one), other)
            == bucket_ledger_step::older_of(bucket_ledger_step::older_of(oldest, other), one),
        bucket_ledger_step::one_more(buckets) >= buckets,
        bucket_ledger_step::one_more(buckets) > 0,
{
}

/// The width of the keys of a dictionary is told by their type alone, and so is that of run ends.
proof fn a_type_names_one_width(one: KeyWidth, other: KeyWidth, first: EndWidth, second: EndWidth)
    ensures
        column_type_step::kind_of_key(one) == column_type_step::kind_of_key(other) ==> one == other,
        column_type_step::kind_of_end(first) == column_type_step::kind_of_end(second) ==> first == second,
{
}

/// Whatever can say where a run ends can also be the key of a dictionary.
proof fn run_ends_are_integers(width: EndWidth, key: KeyWidth)
    ensures
        column_type_step::is_integer(column_type_step::kind_of_end(width)),
        column_type_step::is_integer(column_type_step::kind_of_key(key)),
{
}

}
