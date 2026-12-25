//! KEY-NEEDS-1..2: a key is destroyed only if no root, fork, hold, reader's lease or pending erase needs what it opens.
//!
//! `Request` holds what the drivers read for each kind of key, and `needs` says what that reading answers to the five
//! questions. The mapping is the reviewed part. That the drivers read these facts truly is not proved here.
//!
//! No request is about a pool key, because nothing in RTDB destroys one.

use crate::{
    ReadSince, coord::DatabaseId, key::ObjectKey,
    condemned::CondemnedSeries, family_end::*, kernel_step::{Disposal, DisposalFacts, coverage_settled}, key_step::{Key, opens},
    older_keys::*, ring_end::*, unneeded::Unneeded,
};
use vstd::prelude::*;

verus! {

/// Why a question is not asked.
enum Why {
    /// The database ended for good, and its retention hold is past. It serves no reader any more, whatever a lease says.
    DatabaseEnded,
    /// The founder is disposed. That waited for each child, so no other member is left, and a spent id takes no new one.
    FounderSpent,
    /// The object's own removal asked the five questions before, or its writer ended without giving the object to anybody.
    GivenUp,
}

enum Answer { Of(Look), NotAsked(Why) }

struct Needs { root: Answer, fork: Answer, hold: Answer, lease: Answer, erase: Answer }

/// One object that a keyring names.
#[derive(Clone, Copy)]
struct Named { given_up: bool, stored: Look, opens: bool, needed: Look, closed: bool }

enum Request<'a> {
    /// One object's entry in its keyring.
    Ordinal {
        database: DatabaseId, object: ObjectKey, since: ReadSince,
        coverage_known: bool, unsettled: bool, reached: Option<u128>, unrooted_tail: bool, live_claim: bool,
    },
    Ring { claims: RingClaims, inventory: ReadSince, names: &'a [Named] },
    Series { database: DatabaseId, facts: DisposalFacts<i64, u128> },
    Family { last: DatabaseId, evidence: FamilyEvidence },
    /// The key of a log segment of a live database.
    Segment {
        id: u128, seen: Seen, below: Below, next_base: u64, limit: u64, covered: bool, accounted: bool,
        barrier_key: Key, keepers: Keepers, walked: &'a [Walked], held: &'a [u128],
    },
}

spec fn found_if(found: bool) -> Look { if found { Look::Found } else { Look::Absent } }

spec fn no_need(needs: Needs) -> bool {
    &&& says_no(needs.root)
    &&& says_no(needs.fork)
    &&& says_no(needs.hold)
    &&& says_no(needs.lease)
    &&& says_no(needs.erase)
}

/// An answer that is not known never says no.
spec fn says_no(answer: Answer) -> bool {
    match answer {
        Answer::Of(look) => look is Absent,
        Answer::NotAsked(_) => true,
    }
}

spec fn all_asked(needs: Needs) -> bool {
    needs.root is Of && needs.fork is Of && needs.hold is Of && needs.lease is Of && needs.erase is Of
}

/// One answer to root, fork, hold and lease. The walk starts at the roots of every member of the fork family. A hold, a pin and a
/// lease are no readers of their own: each keeps a root in that set.
spec fn one_walk(answer: Answer, erase: Look) -> Needs {
    Needs { root: answer, fork: answer, hold: answer, lease: answer, erase: Answer::Of(erase) }
}

/// What was answered for one object that the keyring names.
spec fn named_needs(claims: RingClaims, inventory: ReadSince, named: Named) -> Needs {
    let erase = if inventory.place() <= claims.answered_at() { Look::NotKnown } else { found_if(claims.others_stand()) };
    if named.given_up {
        one_walk(Answer::NotAsked(Why::GivenUp), erase)
    } else {
        one_walk(Answer::Of(if named.stored is Absent { named.needed } else { named.stored }), erase)
    }
}

spec fn walks_over(walked: Seq<Walked>, id: u128) -> bool {
    exists|j: int| 0 <= j < walked.len() && ((#[trigger] walked[j]).id == id || walked[j].names == Some(id))
}

spec fn needs(request: Request) -> Needs {
    match request {
        Request::Ordinal { coverage_known, unsettled, reached, unrooted_tail, live_claim, .. } => one_walk(
            Answer::Of(if !coverage_known { Look::NotKnown } else { found_if(unsettled || reached is Some) }),
            found_if(unrooted_tail || live_claim),
        ),
        // The needs of a keyring are those of each object ([`named_needs`]). This is the keyring without a name.
        Request::Ring { claims, inventory, .. } => named_needs(
            claims, inventory, Named { given_up: true, stored: Look::Absent, opens: false, needed: Look::Absent, closed: true },
        ),
        Request::Series { facts, .. } => Needs {
            root: Answer::Of(found_if(facts.has_root_objects || facts.has_root_register)),
            fork: Answer::Of(found_if(facts.has_fork_staging_writers || facts.lineage_holds)),
            hold: Answer::Of(found_if(facts.held is Some || facts.issued_instance)),
            lease: Answer::NotAsked(Why::DatabaseEnded),
            erase: Answer::Of(if !coverage_settled(facts) { Look::NotKnown } else { found_if(!facts.inventory_empty) }),
        },
        // Each other member has needs of its own, so the question is whether there is one.
        Request::Family { evidence, .. } => match evidence {
            FamilyEvidence::FoundedHere => {
                let none = Answer::NotAsked(Why::FounderSpent);
                Needs { root: none, fork: none, hold: none, lease: none, erase: none }
            },
            FamilyEvidence::Imported { window, lower, judged, others, .. } => {
                let member = if window.end() > lower.0 { Look::NotKnown } else {
                    match others {
                        OtherMember::Stands => Look::Found,
                        OtherMember::NotKnown => Look::NotKnown,
                        OtherMember::Nobody(list) => if list.place() <= judged.place() { Look::NotKnown } else { Look::Absent },
                    }
                };
                one_walk(Answer::Of(member), member)
            },
        },
        // `accounted` says that each record has a pack, which has a key of its own, or that nobody needs it any more. So one
        // answer covers a fork, a lease and an erase that still have to read the log.
        Request::Segment { id, seen, covered, accounted, walked, held, .. } => {
            let records = Answer::Of(if covered && accounted { Look::Absent } else { Look::NotKnown });
            Needs {
                root: Answer::Of(if walks_over(walked@, id) { Look::Found }
                    else if !seen.whole || !published(seen.root) { Look::NotKnown } else { Look::Absent }),
                fork: records,
                hold: Answer::Of(found_if(held@.contains(id))),
                lease: records,
                erase: records,
            }
        },
    }
}

/// What the shipped judgement of each name rests on.
spec fn judged(named: Named, evidence: NameEvidence) -> bool {
    needs_no_key(evidence) ==> (named.given_up || (named.stored is Absent && (!named.opens || (named.needed is Absent && named.closed))))
}

fn judge_all(names: &[Named]) -> (out: Vec<NameEvidence>)
    ensures
        out@.len() == names@.len(),
        forall|i: int| 0 <= i < names@.len() ==> judged(#[trigger] names@[i], out@[i]),
{
    let mut out: Vec<NameEvidence> = Vec::new();
    let mut at: usize = 0;
    while at < names.len()
        invariant
            at <= names@.len(),
            out@.len() == at,
            forall|i: int| 0 <= i < at ==> judged(#[trigger] names@[i], out@[i]),
        decreases names@.len() - at,
    {
        let named = names[at];
        let evidence = if named.given_up {
            NameEvidence::GivenUp
        } else {
            NameEvidence::judge(named.stored, named.opens, named.needed, named.closed)
        };
        out.push(evidence);
        at += 1;
    }
    out
}

fn among(ids: &Vec<u128>, id: u128) -> (out: bool)
    ensures out == ids@.contains(id),
{
    let mut at: usize = 0;
    while at < ids.len()
        invariant
            at <= ids@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] ids@[i] != id,
        decreases ids@.len() - at,
    {
        if ids[at] == id {
            assert(ids@[at as int] == id);
            return true;
        }
        at += 1;
    }
    false
}

/// KEY-NEEDS-1. The shipped decision of each kind lets the key go only if each of the five answers says no. For a keyring this
/// holds of every object that it still opens.
fn a_key_goes_only_when_nobody_needs_it(request: Request) -> (destroyed: bool)
    ensures
        destroyed ==> no_need(needs(request)),
        destroyed ==> (request matches Request::Ring { claims, inventory, names } ==> (forall|i: int| 0 <= i < names@.len()
            && (#[trigger] names@[i]).opens ==> no_need(named_needs(claims, inventory, names@[i])))),
{
    match request {
        Request::Ordinal { database, object, since, coverage_known, unsettled, reached, unrooted_tail, live_claim } =>
            Unneeded::decide(database, object, coverage_known, unsettled, reached, unrooted_tail, live_claim, since).is_ok(),
        Request::Ring { claims, inventory, names } => {
            let evidence = judge_all(names);
            let destroyed = RingEnded::decide(claims, inventory, evidence.as_slice()).is_ok();
            proof {
                if destroyed {
                    assert forall|i: int| 0 <= i < names@.len() && (#[trigger] names@[i]).opens
                        implies no_need(named_needs(claims, inventory, names@[i])) by {
                        assert(needs_no_key(evidence@[i]));
                        assert(judged(names@[i], evidence@[i]));
                    }
                }
            }
            destroyed
        },
        Request::Series { database, facts } => CondemnedSeries::decide(database, facts).is_ok(),
        Request::Family { last, evidence } => CondemnedFamily::decide(last, evidence).is_ok(),
        Request::Segment { id, seen, below, next_base, limit, covered, accounted, barrier_key, keepers, walked, held } => {
            if !stands(seen) { return false; }
            let found = match barrier(below, next_base) {
                Some(found) => found,
                None => return false,
            };
            if !opens(found, limit, covered, accounted) || !purged(barrier_key, keepers) { return false; }
            let kept = protected(walked, held);
            if among(&kept, id) { return false; }
            proof {
                if held@.contains(id) {
                    let j = choose|j: int| 0 <= j < held@.len() && held@[j] == id;
                    assert(kept@.contains(held@[j]));
                }
                if walks_over(walked@, id) {
                    let j = choose|j: int| 0 <= j < walked@.len() && ((#[trigger] walked@[j]).id == id || walked@[j].names == Some(id));
                    assert(kept@.contains(walked@[j].id));
                }
            }
            true
        },
    }
}

/// KEY-NEEDS-2. A question stays unasked for three kinds only: a reader's lease on a database that ended, the family of a spent
/// founder, and an object that was given up before its keyring goes.
proof fn an_unasked_question_has_its_reason(request: Request)
    ensures
        request is Ordinal || request is Segment ==> all_asked(needs(request)),
        request matches Request::Series { .. } ==> ({
            let n = needs(request);
            n.root is Of && n.fork is Of && n.hold is Of && n.erase is Of && n.lease == Answer::NotAsked(Why::DatabaseEnded)
        }),
        request matches Request::Family { evidence, .. } ==> (evidence is Imported ==> all_asked(needs(request))),
        request matches Request::Ring { claims, inventory, names } ==> (forall|i: int| 0 <= i < names@.len()
            && !(#[trigger] names@[i]).given_up ==> all_asked(named_needs(claims, inventory, names@[i]))),
{}

}
