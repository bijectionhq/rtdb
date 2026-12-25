//! What holds one position of an ended log, without the reads.
//!
//! The descent follows the chain from the checked end. A lost segment held the only link to the older ones, so below it each
//! segment on record is asked for itself. A position is given up only when no segment on record can still serve it.
//! `verification/verus/uncovered_extent` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::VecDeque;

use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {super::walk::{base_of, below_own, holder_true, lost}, rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

use super::{descent::{BesideLost, Descent, beside_lost, carries_on, descend}, walk::Extent};

/// A segment and the positions that the chain or its own last seal gives it. An empty one ends below its base.
#[derive(Clone, Copy)]
pub struct Place {
    pub id: u128,
    pub base: u64,
    pub end: u64,
}

/// A segment on record and the keepers that its genesis chose.
pub struct Kept<K> {
    pub id: u128,
    pub keepers: K,
}

pub enum Ask<S, K> {
    /// What does the head of the log lead to?
    End,
    /// What does the link of this segment lead to?
    Below { segment: S },
    /// Which segments are on record?
    Record,
    /// Does this segment open?
    Open { kept: Kept<K> },
    /// Prove that no keeper of this segment can serve a position from `from` on.
    Gone { kept: Kept<K>, from: u64 },
}

/// What one link of the chain leads to.
pub enum Link<S, K, E> {
    Segment { place: Place, segment: S },
    /// The key of the segment is gone for good.
    Retired { place: Place, evidence: E },
    /// Neither. Only the keepers themselves can prove that it is gone.
    Closed { place: Place, keepers: K },
    /// The log's own history starts after this position.
    BeforeOwn { through: u64 },
}

/// What the keepers on record for one segment say about it.
pub enum Opened<S, K, E> {
    Opens { segment: S, base: u64, end: u64 },
    Retired(E),
    Closed(K),
}

pub enum Told<S, K, E> {
    Leads(Link<S, K, E>),
    Record(VecDeque<Kept<K>>),
    Opened(Opened<S, K, E>),
    Gone(E),
}

#[derive(Clone, Copy)]
pub enum Refusal {
    /// The segments do not follow each other as those of one log do.
    Broken,
    /// An answer belongs to another request.
    Stray,
}

/// A segment proven unreadable, which held the only link to the older ones.
struct Lost<E> {
    base: u64,
    /// The last position below it.
    through: u64,
    evidence: E,
}

struct Held<S> {
    place: Place,
    segment: S,
}

/// A segment on record that doesn't open.
enum Unopened<K, E> {
    Gone(E),
    Closed(Kept<K>),
}

enum Stage<S, K, E> {
    /// Waits for what a link leads to. `above` is the base of the segment that led there.
    Link { above: Option<u64> },
    /// Waits for the keepers of a segment that the chain names.
    Named { above: Option<u64>, place: Place },
    Record { lost: Lost<E> },
    /// Waits for the segment `id`. `newest` is the newest one so far that opens below the lost one.
    Open { id: u128, rest: VecDeque<Kept<K>>, lost: Lost<E>, newest: Option<Held<S>>, unopened: VecDeque<Unopened<K, E>> },
    /// None that opens reaches the position. Waits for the keepers of one that doesn't.
    Prove { rest: VecDeque<Unopened<K, E>>, lost: Lost<E>, evidence: Vec<E> },
}

/// The way down to the position `at`. `walked` are the segments that lie above it.
pub struct ExtentRead<S, K, E> {
    at: u64,
    walked: Vec<u128>,
    stage: Stage<S, K, E>,
}

type Step<S, K, E> = Next<Ask<S, K>, ExtentRead<S, K, E>, Result<Extent<S, E>, Refusal>>;

enum Found<S, E> {
    Segment(S),
    Lost(E),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The segment holds the committed record at the position, and a keeper may still serve it. A segment that the collection
/// ledger took over to destroy doesn't count. It has no definition, so whatever is proved holds for every log.
pub uninterp spec fn serves(id: u128, position: int) -> bool;

/// The segment serves nothing outside its place, and holds what lies there.
pub open spec fn placed(place: Place) -> bool {
    &&& forall|p: int| #[trigger] serves(place.id, p) ==> place.base <= p <= place.end
    &&& forall|p: int| place.base <= p <= place.end ==> #[trigger] base_of(p) == place.base
}

/// No other segment serves what lies there.
pub open spec fn alone(place: Place) -> bool {
    forall|id: u128, p: int| place.base <= p <= place.end && #[trigger] serves(id, p) ==> id == place.id
}

pub open spec fn unserved(id: u128, from: u64) -> bool { forall|p: int| from <= p ==> !(#[trigger] serves(id, p)) }

pub open spec fn proves<E>(evidence: E, from: u64) -> bool { forall|p: int| from <= p ==> #[trigger] lost(evidence, p) }

pub open spec fn on_record<K>(record: Seq<Kept<K>>, id: u128) -> bool {
    exists|i: int| 0 <= i < record.len() && (#[trigger] record[i]).id == id
}

pub open spec fn link_true<S, K, E>(link: Link<S, K, E>) -> bool {
    match link {
        Link::Segment { place, .. } => placed(place) && alone(place),
        Link::Retired { place, evidence } => placed(place) && alone(place) && unserved(place.id, 0) && proves(evidence, 0),
        Link::Closed { place, .. } => placed(place) && alone(place),
        Link::BeforeOwn { through } => forall|p: int| p <= through ==> #[trigger] below_own(p),
    }
}

pub open spec fn opened_true<S, K, E>(id: u128, opened: Opened<S, K, E>) -> bool {
    match opened {
        Opened::Opens { base, end, .. } => placed(Place { id, base, end }),
        Opened::Retired(evidence) => unserved(id, 0) && proves(evidence, 0),
        Opened::Closed(_) => true,
    }
}

/// Nothing on record can serve a position that is given up.
pub open spec fn given_up_whole<S, E>(at: u64, extent: Extent<S, E>) -> bool {
    extent matches Extent::Unreadable { through, .. }
        ==> forall|id: u128, p: int| at <= p <= through ==> !(#[trigger] serves(id, p))
}

/// What the segments behind the descent serve lies at `above` or higher.
spec fn behind(walked: Seq<u128>, above: Option<u64>) -> bool {
    forall|i: int, p: int| 0 <= i < walked.len() && #[trigger] serves(walked[i], p)
        ==> (above matches Some(base) && base <= p)
}

spec fn still_closed<K, E>(unopened: Seq<Unopened<K, E>>, id: u128) -> bool {
    exists|i: int| 0 <= i < unopened.len() && ((#[trigger] unopened[i]) matches Unopened::Closed(kept) && kept.id == id)
}

spec fn gone_with_evidence<K, E>(unopened: Seq<Unopened<K, E>>, at: u64) -> bool {
    forall|i: int| 0 <= i < unopened.len() ==> ((#[trigger] unopened[i]) matches Unopened::Gone(evidence) ==> proves(evidence, at))
}

spec fn below_the_lost<E>(at: u64, walked: Seq<u128>, lost: Lost<E>) -> bool {
    &&& at < lost.base
    &&& lost.base == lost.through + 1
    &&& behind(walked, Some(lost.base))
    &&& proves(lost.evidence, at)
}

/// Each segment that can serve a position from `at` up to the lost segment is `pending`, still to be opened, closed, or
/// reaches no further than `newest`.
spec fn searching<S, K, E>(
    at: u64, walked: Seq<u128>, lost: Lost<E>, pending: Option<u128>, rest: Seq<Kept<K>>, newest: Option<Held<S>>,
    unopened: Seq<Unopened<K, E>>,
) -> bool {
    &&& below_the_lost(at, walked, lost)
    &&& gone_with_evidence(unopened, at)
    &&& newest matches Some(held) ==> placed(held.place) && held.place.end < lost.base
    &&& forall|id: u128, p: int| at <= p <= lost.through && #[trigger] serves(id, p) ==> {
        ||| pending == Some(id)
        ||| on_record(rest, id)
        ||| still_closed(unopened, id)
        ||| newest matches Some(held) && p <= held.place.end
    }
}

/// Each segment that can serve such a position is `pending` or still closed.
spec fn proving<K, E>(
    at: u64, walked: Seq<u128>, lost: Lost<E>, pending: Option<u128>, rest: Seq<Unopened<K, E>>, evidence: Seq<E>,
) -> bool {
    &&& below_the_lost(at, walked, lost)
    &&& gone_with_evidence(rest, at)
    &&& forall|i: int| 0 <= i < evidence.len() ==> proves(#[trigger] evidence[i], at)
    &&& forall|id: u128, p: int| at <= p <= lost.through && #[trigger] serves(id, p)
        ==> pending == Some(id) || still_closed(rest, id)
}

spec fn arrives<S, E>(at: u64, walked: Seq<u128>, above: Option<u64>, place: Place, found: Found<S, E>) -> bool {
    &&& behind(walked, above)
    &&& placed(place)
    &&& found matches Found::Lost(evidence) ==> alone(place) && unserved(place.id, at) && proves(evidence, at)
}

impl<S, K, E> ExtentRead<S, K, E> {
    /// A step down adds to `walked`, and a vector holds no more than `usize::MAX` items.
    spec fn rest(self) -> (nat, nat) {
        let down = 4 * (usize::MAX - self.walked@.len());
        match self.stage {
            Stage::Link { .. } => ((down + 3) as nat, 0),
            Stage::Named { .. } => ((down + 2) as nat, 0),
            Stage::Record { .. } => ((down + 1) as nat, 0),
            Stage::Open { rest, unopened, .. } => (down as nat, 2 * rest@.len() + unopened@.len() + 1),
            Stage::Prove { rest, .. } => (down as nat, rest@.len()),
        }
    }
}

impl<S, K, E> Law<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>> for ExtentRead<S, K, E> {
    /// The position asked about.
    type Goal = u64;

    closed spec fn goal(&self) -> u64 { self.at }

    closed spec fn awaits(&self, request: Ask<S, K>) -> bool {
        match self.stage {
            Stage::Link { above } => (request is End || request is Below) && behind(self.walked@, above),
            Stage::Named { above, place } => {
                &&& request matches Ask::Gone { kept, from } && kept.id == place.id && from == self.at
                &&& behind(self.walked@, above) && placed(place) && alone(place)
            }
            Stage::Record { lost } => request is Record && below_the_lost(self.at, self.walked@, lost),
            Stage::Open { id, rest, lost, newest, unopened } => (request matches Ask::Open { kept } && kept.id == id)
                && searching(self.at, self.walked@, lost, Some(id), rest@, newest, unopened@),
            Stage::Prove { rest, lost, evidence } => request matches Ask::Gone { kept, from } && from == self.at
                && proving(self.at, self.walked@, lost, Some(kept.id), rest@, evidence@),
        }
    }

    open spec fn answers(request: Ask<S, K>, answer: Told<S, K, E>) -> bool {
        match (request, answer) {
            (Ask::End, Told::Leads(link)) => link_true(link),
            (Ask::Below { .. }, Told::Leads(link)) => link_true(link),
            // The record names every segment that a head installed.
            (Ask::Record, Told::Record(record)) => forall|id: u128, p: int| #[trigger] serves(id, p) ==> on_record(record@, id),
            (Ask::Open { kept }, Told::Opened(opened)) => opened_true(kept.id, opened),
            (Ask::Gone { kept, from }, Told::Gone(evidence)) => unserved(kept.id, from) && proves(evidence, from),
            _ => false,
        }
    }

    open spec fn meets(goal: u64, end: Result<Extent<S, E>, Refusal>) -> bool {
        match end {
            Ok(extent) => holder_true(goal, extent) && given_up_whole(goal, extent),
            Err(refusal) => refusal is Broken,
        }
    }

    closed spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// Whoever is on record once the first is taken out is that one or among the others.
proof fn first_of_record<K>(record: Seq<Kept<K>>, id: u128)
    requires record.len() > 0, on_record(record, id),
    ensures record[0].id == id || on_record(record.subrange(1, record.len() as int), id),
{
    let i = choose|i: int| 0 <= i < record.len() && (#[trigger] record[i]).id == id;
    if i > 0 { assert(record.subrange(1, record.len() as int)[i - 1] == record[i]); }
}

proof fn first_of_closed<K, E>(unopened: Seq<Unopened<K, E>>, id: u128)
    requires unopened.len() > 0, still_closed(unopened, id),
    ensures
        (unopened[0] matches Unopened::Closed(kept) && kept.id == id)
            || still_closed(unopened.subrange(1, unopened.len() as int), id),
{
    let i = choose|i: int| 0 <= i < unopened.len() && ((#[trigger] unopened[i]) matches Unopened::Closed(kept) && kept.id == id);
    if i > 0 { assert(unopened.subrange(1, unopened.len() as int)[i - 1] == unopened[i]); }
}

/// One more leaves the others where they were.
proof fn one_more<K, E>(unopened: Seq<Unopened<K, E>>, more: Unopened<K, E>, at: u64)
    requires gone_with_evidence(unopened, at), more matches Unopened::Gone(evidence) ==> proves(evidence, at),
    ensures
        gone_with_evidence(unopened.push(more), at),
        forall|id: u128| #[trigger] still_closed(unopened, id) ==> still_closed(unopened.push(more), id),
        more matches Unopened::Closed(kept) ==> still_closed(unopened.push(more), kept.id),
{
    let longer = unopened.push(more);
    assert(longer[unopened.len() as int] == more);
    assert forall|i: int| 0 <= i < longer.len() implies
        ((#[trigger] longer[i]) matches Unopened::Gone(evidence) ==> proves(evidence, at)) by {
        if i < unopened.len() { assert(longer[i] == unopened[i]); }
    }
    assert forall|id: u128| #[trigger] still_closed(unopened, id) implies still_closed(longer, id) by {
        let i = choose|i: int| 0 <= i < unopened.len()
            && ((#[trigger] unopened[i]) matches Unopened::Closed(kept) && kept.id == id);
        assert(longer[i] == unopened[i]);
    }
}

proof fn one_more_behind(walked: Seq<u128>, above: Option<u64>, place: Place)
    requires behind(walked, above), placed(place), above matches Some(newer) ==> place.base <= newer,
    ensures behind(walked.push(place.id), Some(place.base)),
{
    let longer = walked.push(place.id);
    assert forall|i: int, p: int| 0 <= i < longer.len() && #[trigger] serves(longer[i], p) implies place.base <= p by {
        if i < walked.len() { assert(longer[i] == walked[i]); } else { assert(longer[i] == place.id); }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exists|i: int| 0 <= i < walked@.len() && #[trigger] walked@[i] == id,
))]
fn listed(walked: &[u128], id: u128) -> bool {
    let mut turn = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            turn <= walked@.len(),
            forall|i: int| 0 <= i < turn ==> #[trigger] walked@[i] != id,
        decreases walked@.len() - turn,
    ))]
    while turn < walked.len() {
        if walked[turn] == id { return true; }
        turn += 1;
    }
    false
}

/// Starts at the head of the log, on the way to `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>, ExtentRead<S, K, E>>(out, at),
))]
pub fn begin<S, K, E>(at: u64) -> Step<S, K, E> {
    Next::Ask(Ask::End, ExtentRead { at, walked: Vec::new(), stage: Stage::Link { above: None } })
}

/// Arrives at a segment below `above`: it holds the position, or the way goes on below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Next::Ask(_, plan) ==> plan.walked@.len() == walked@.len() + 1 && plan.walked@.len() <= usize::MAX
            && (plan.stage is Link || plan.stage is Record) && (found is Segment ==> plan.stage is Link),
        arrives(at, walked@, above, place, found)
            ==> leads::<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>, ExtentRead<S, K, E>>(out, at),
))]
fn arrive<S, K, E>(at: u64, walked: Vec<u128>, above: Option<u64>, place: Place, found: Found<S, E>) -> Step<S, K, E> {
    match descend(above, place.base, place.end, at) {
        Descent::Broken => Next::Done(Err(Refusal::Broken)),
        Descent::Holds => Next::Done(Ok(match found {
            Found::Segment(segment) => Extent::Segment { segment, base: place.base, end: place.end },
            Found::Lost(gone) => {
                let mut evidence = Vec::new();
                evidence.push(gone);
                Extent::Unreadable { through: place.end, evidence }
            }
        })),
        Descent::Older => {
            #[cfg(verus_keep_ghost)]
            proof! { if arrives(at, walked@, above, place, found) { one_more_behind(walked@, above, place); } }
            let mut walked = walked;
            walked.push(place.id);
            #[cfg(verus_keep_ghost)]
            proof! { assert(walked.len() <= usize::MAX); }
            match found {
                Found::Segment(segment) => Next::Ask(
                    Ask::Below { segment }, ExtentRead { at, walked, stage: Stage::Link { above: Some(place.base) } },
                ),
                Found::Lost(evidence) => {
                    let lost = Lost { base: place.base, through: place.base - 1, evidence };
                    Next::Ask(Ask::Record, ExtentRead { at, walked, stage: Stage::Record { lost } })
                }
            }
        }
    }
}

/// Opens the next segment on record that the descent hasn't passed. Behind the last one, the newest that opens carries the
/// way on if it reaches the position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Next::Ask(_, plan) ==> match plan.stage {
            Stage::Open { rest: later, unopened: others, .. } =>
                plan.walked@ == walked@ && others@ == unopened@ && later@.len() < rest@.len(),
            Stage::Prove { rest: later, .. } => plan.walked@ == walked@ && later@.len() < unopened@.len(),
            Stage::Link { .. } => plan.walked@.len() == walked@.len() + 1 && plan.walked@.len() <= usize::MAX,
            _ => false,
        },
        searching(at, walked@, lost, None, rest@, newest, unopened@)
            ==> leads::<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>, ExtentRead<S, K, E>>(out, at),
))]
fn open_next<S, K, E>(
    at: u64, walked: Vec<u128>, lost: Lost<E>, rest: VecDeque<Kept<K>>, newest: Option<Held<S>>,
    unopened: VecDeque<Unopened<K, E>>,
) -> Step<S, K, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost sound = searching(at, walked@, lost, None, rest@, newest, unopened@);
        let ghost all = rest@.len();
    }
    let mut left = rest;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == rest@.len(),
            sound == searching(at, walked@, lost, None, rest@, newest, unopened@),
            left@.len() <= all,
            sound ==> searching(at, walked@, lost, None, left@, newest, unopened@),
        ensures
            left@.len() == 0,
        decreases left@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = left@; }
        let Some(kept) = left.pop_front() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(left@ =~= before.subrange(1, before.len() as int));
            if sound {
                assert forall|id: u128| #[trigger] on_record(before, id) implies kept.id == id || on_record(left@, id) by {
                    first_of_record(before, id);
                }
                assert(searching(at, walked@, lost, Some(kept.id), left@, newest, unopened@));
            }
        }
        if !listed(walked.as_slice(), kept.id) {
            let id = kept.id;
            return Next::Ask(Ask::Open { kept }, ExtentRead { at, walked, stage: Stage::Open { id, rest: left, lost, newest, unopened } });
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if sound {
                let i = choose|i: int| 0 <= i < walked@.len() && #[trigger] walked@[i] == kept.id;
                assert forall|p: int| at <= p <= lost.through implies !(#[trigger] serves(kept.id, p)) by {
                    if serves(kept.id, p) { assert(serves(walked@[i], p)); }
                }
            }
        }
    }
    if let Some(held) = newest {
        if at <= held.place.end { return arrive(at, walked, Some(lost.base), held.place, Found::Segment(held.segment)); }
    }
    prove_next(at, walked, lost, unopened, Vec::new())
}

/// Asks the keepers of the next segment that doesn't open. Behind the last one, the positions below the lost segment are
/// given up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Next::Ask(_, plan) ==> plan.walked@ == walked@
            && (plan.stage matches Stage::Prove { rest: later, .. } && later@.len() < rest@.len()),
        proving(at, walked@, lost, None, rest@, evidence@)
            ==> leads::<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>, ExtentRead<S, K, E>>(out, at),
))]
fn prove_next<S, K, E>(
    at: u64, walked: Vec<u128>, lost: Lost<E>, rest: VecDeque<Unopened<K, E>>, evidence: Vec<E>,
) -> Step<S, K, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost sound = proving(at, walked@, lost, None, rest@, evidence@);
        let ghost all = rest@.len();
    }
    let (mut left, mut proofs) = (rest, evidence);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == rest@.len(),
            sound == proving(at, walked@, lost, None, rest@, evidence@),
            left@.len() <= all,
            sound ==> proving(at, walked@, lost, None, left@, proofs@),
        ensures
            left@.len() == 0,
        decreases left@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = left@; }
        let Some(unopened) = left.pop_front() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(left@ =~= before.subrange(1, before.len() as int));
            if sound {
                assert forall|id: u128| #[trigger] still_closed(before, id) implies
                    (unopened matches Unopened::Closed(kept) && kept.id == id) || still_closed(left@, id) by {
                    first_of_closed(before, id);
                }
                assert forall|i: int| 0 <= i < left@.len() implies
                    ((#[trigger] left@[i]) matches Unopened::Gone(evidence) ==> proves(evidence, at)) by {
                    assert(left@[i] == before[i + 1]);
                }
            }
        }
        match unopened {
            Unopened::Gone(gone) => proofs.push(gone),
            Unopened::Closed(kept) => return Next::Ask(
                Ask::Gone { kept, from: at }, ExtentRead { at, walked, stage: Stage::Prove { rest: left, lost, evidence: proofs } },
            ),
        }
    }
    let through = lost.through;
    // The ledger took over whatever else lay here, or it was never this log's own. The lost segment held the only link.
    if proofs.len() == 0 { proofs.push(lost.evidence); }
    Next::Done(Ok(Extent::Unreadable { through, evidence: proofs }))
}

/// Takes in what the segment `id` said, and goes on to the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Next::Ask(_, plan) ==> match plan.stage {
            Stage::Open { rest: later, unopened: others, .. } => plan.walked@ == walked@
                && later@.len() < rest@.len() && others@.len() <= unopened@.len() + 1,
            Stage::Prove { rest: later, .. } => plan.walked@ == walked@ && later@.len() <= unopened@.len(),
            Stage::Link { .. } => plan.walked@.len() == walked@.len() + 1 && plan.walked@.len() <= usize::MAX,
            _ => false,
        },
        searching(at, walked@, lost, Some(id), rest@, newest, unopened@) && opened_true(id, opened)
            ==> leads::<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>, ExtentRead<S, K, E>>(out, at),
))]
#[allow(clippy::too_many_arguments, reason = "They are the whole state of the search and the answer.")]
fn take_in<S, K, E>(
    at: u64, walked: Vec<u128>, id: u128, lost: Lost<E>, rest: VecDeque<Kept<K>>, newest: Option<Held<S>>,
    unopened: VecDeque<Unopened<K, E>>, opened: Opened<S, K, E>,
) -> Step<S, K, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost sound = searching(at, walked@, lost, Some(id), rest@, newest, unopened@) && opened_true(id, opened);
        let ghost before = unopened@;
    }
    let (mut furthest, mut others) = (newest, unopened);
    match opened {
        Opened::Opens { segment, base, end } => match beside_lost(base, end, lost.base) {
            BesideLost::Newer => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if sound {
                        let place = Place { id, base, end };
                        assert forall|p: int| at <= p <= lost.through && #[trigger] serves(id, p) implies false by {
                            assert(placed(place));
                            assert(serves(place.id, p));
                            assert(base <= p <= end);
                        }
                    }
                }
            }
            BesideLost::Overlaps => return Next::Done(Err(Refusal::Broken)),
            BesideLost::Older => {
                let further = match &furthest { Some(held) => carries_on(Some(held.place.end), end), None => true };
                if further { furthest = Some(Held { place: Place { id, base, end }, segment }); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    if sound {
                        let place = Place { id, base, end };
                        assert forall|p: int| at <= p <= lost.through && #[trigger] serves(id, p) implies
                            furthest matches Some(held) && p <= held.place.end by {
                            assert(placed(place));
                            assert(serves(place.id, p));
                            assert(base <= p <= end);
                        }
                    }
                }
            }
        },
        Opened::Retired(evidence) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                if sound {
                    assert(proves(evidence, at));
                    one_more(before, Unopened::Gone(evidence), at);
                }
            }
            others.push_back(Unopened::Gone(evidence));
        }
        Opened::Closed(keepers) => {
            #[cfg(verus_keep_ghost)]
            proof! { if sound { one_more(before, Unopened::Closed(Kept { id, keepers }), at); } }
            others.push_back(Unopened::Closed(Kept { id, keepers }));
        }
    }
    open_next(at, walked, lost, rest, furthest, others)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, K, E> Plan<Ask<S, K>, Told<S, K, E>, Result<Extent<S, E>, Refusal>> for ExtentRead<S, K, E> {
    fn step(self, answer: Told<S, K, E>) -> Step<S, K, E> {
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.walked.len() <= usize::MAX); }
        let ExtentRead { at, walked, stage } = self;
        match (stage, answer) {
            (Stage::Link { above }, Told::Leads(link)) => match link {
                Link::Segment { place, segment } => arrive(at, walked, above, place, Found::Segment(segment)),
                Link::Retired { place, evidence } => arrive(at, walked, above, place, Found::Lost(evidence)),
                Link::Closed { place, keepers } => Next::Ask(
                    Ask::Gone { kept: Kept { id: place.id, keepers }, from: at },
                    ExtentRead { at, walked, stage: Stage::Named { above, place } },
                ),
                Link::BeforeOwn { through } => Next::Done(if at <= through {
                    Ok(Extent::BeforeOwn { through })
                } else {
                    Err(Refusal::Broken)
                }),
            },
            (Stage::Named { above, place }, Told::Gone(evidence)) => arrive(at, walked, above, place, Found::Lost(evidence)),
            (Stage::Record { lost }, Told::Record(record)) => open_next(at, walked, lost, record, None, VecDeque::new()),
            (Stage::Open { id, rest, lost, newest, unopened }, Told::Opened(opened)) =>
                take_in(at, walked, id, lost, rest, newest, unopened, opened),
            (Stage::Prove { rest, lost, evidence }, Told::Gone(gone)) => {
                let mut evidence = evidence;
                evidence.push(gone);
                prove_next(at, walked, lost, rest, evidence)
            }
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}
