//! The walk over the positions that a caller asks about, without its reads.
//!
//! The walk asks what holds a position and, when a segment does, asks for an account of that segment. Every asked position
//! ends in one of three ways: it was opened, it lies below the log's own first segment, or it is listed with the evidence
//! that it can never be read again. `verification/verus/uncovered_walk` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {super::{accounting::within, asked::{covers, needs}}, rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

use super::{accounting, asked::{Asked, split_asked}};
use crate::ended::EndKind;

/// The inclusive range `[from, through]`, which the segment that `evidence` names held, or could have held where no opened
/// segment says which one did.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
pub struct UnreadableRange<E> {
    pub from: u64,
    pub through: u64,
    pub evidence: E,
}

/// Every position that was asked for, once each. Only a finished [`Walk`] makes one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
pub struct UncoveredHistory<E> {
    unreadable: Vec<UnreadableRange<E>>,
    not_asked: Vec<(u64, u64)>,
    owes_erase: bool,
    last_segment_opens: bool,
}

/// What holds one position of the log.
pub enum Extent<S, E> {
    /// The positions `[base, end]`.
    Segment { segment: S, base: u64, end: u64 },
    /// Every segment that could hold the position is proven unreadable, one by one.
    Unreadable { through: u64, evidence: Vec<E> },
    /// The log's own history starts after `through`. An ancestor or an import holds what is below.
    BeforeOwn { through: u64 },
}

/// What opening one segment gave.
pub struct SegmentAccount<E> {
    /// The last position accounted for: the last one asked, or the segment's end where that comes first.
    pub through: u64,
    /// The first position that did not open, and why nothing from it on can. `None` when all opened.
    pub unread: Option<(u64, E)>,
    /// An opened position can hold an erase that was never published.
    pub owes_erase: bool,
}

pub enum Ask<S> {
    /// What holds the position `at`?
    Holder { at: u64 },
    /// Open `[from, last]` of the segment, which ends at `end`.
    Account { segment: S, end: u64, from: u64, last: u64 },
}

pub enum Told<S, E> {
    Holder(Extent<S, E>),
    Account(SegmentAccount<E>),
}

#[derive(Clone, Copy)]
pub enum Refusal {
    /// The given end is not a drop's, or not the one that the head of this log names.
    OtherEnd,
    /// A range holds no position of the log.
    BadRange,
    /// An answer does not pass the position it was asked for.
    Stuck,
    /// An answer belongs to another request.
    Stray,
}

/// The end that a caller holds.
#[derive(Clone, Copy)]
pub struct GivenEnd {
    pub database: u128,
    pub kind: EndKind,
    pub end: u64,
}

/// The end that the log's own head names.
#[derive(Clone, Copy)]
pub struct HeadEnd {
    pub end: u64,
    /// The first position of the last segment, when the head names one.
    pub last_from: Option<u64>,
}

/// The segment whose account the walk waits for.
#[derive(Clone, Copy)]
struct Held {
    base: u64,
    end: u64,
}

/// A walk that waits for an answer about `at`, in the range `ranges[turn]`, which ends at `last`.
pub struct Walk<E> {
    ranges: Vec<(u64, u64)>,
    turn: usize,
    at: u64,
    last: u64,
    ended: u64,
    last_from: Option<u64>,
    held: Option<Held>,
    history: UncoveredHistory<E>,
}

type Step<S, E> = Next<Ask<S>, Walk<E>, Result<UncoveredHistory<E>, Refusal>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// What a walk is for.
pub ghost struct Goal {
    /// The ranges asked about.
    pub needed: Seq<(u64, u64)>,
    /// The ranges left out.
    pub not_asked: Seq<(u64, u64)>,
    pub last_from: Option<u64>,
    pub end: u64,
}

// The facts about the log at hand. They have no definition, so whatever is proved holds for every log.

/// The position was opened and checked in this walk.
pub uninterp spec fn opened(position: int) -> bool;
/// The record at the position can be an erase that was never published.
pub uninterp spec fn may_owe(position: int) -> bool;
/// The position lies below the log's own first segment.
pub uninterp spec fn below_own(position: int) -> bool;
/// The first position of the segment that holds the position.
pub uninterp spec fn base_of(position: int) -> int;
/// The evidence proves that the segment it names can never serve the position again.
pub uninterp spec fn lost<E>(evidence: E, position: int) -> bool;

pub open spec fn holder_true<S, E>(at: u64, extent: Extent<S, E>) -> bool {
    match extent {
        Extent::Segment { base, end, .. } => base <= at <= end
            && forall|p: int| base <= p <= end ==> #[trigger] base_of(p) == base,
        Extent::Unreadable { through, evidence } => at <= through && evidence@.len() > 0
            && forall|i: int, p: int| 0 <= i < evidence@.len() && at <= p <= through ==> #[trigger] lost(evidence@[i], p),
        Extent::BeforeOwn { through } => at <= through && forall|p: int| at <= p <= through ==> #[trigger] below_own(p),
    }
}

/// Where the opened part of an account stops.
pub open spec fn opens_below<E>(account: SegmentAccount<E>) -> int {
    match account.unread { Some((from, _)) => from as int, None => account.through + 1 }
}

pub open spec fn account_true<E>(end: u64, from: u64, last: u64, account: SegmentAccount<E>) -> bool {
    &&& account.through == if last < end { last } else { end }
    &&& forall|p: int| from <= p < opens_below(account) ==> #[trigger] opened(p)
    &&& account.unread matches Some((rest, evidence)) ==> from <= rest <= account.through
        && forall|p: int| rest <= p <= account.through ==> #[trigger] lost(evidence, p)
    &&& forall|p: int| from <= p < opens_below(account) && #[trigger] may_owe(p) ==> account.owes_erase
    &&& account.owes_erase ==> exists|p: int| from <= p < opens_below(account) && #[trigger] opened(p) && may_owe(p)
}

pub open spec fn in_last(goal: Goal, position: int) -> bool {
    goal.last_from matches Some(from) && base_of(position) == from
}

pub closed spec fn listed<E>(history: UncoveredHistory<E>, position: int) -> bool {
    exists|i: int| 0 <= i < history.unreadable@.len()
        && (#[trigger] history.unreadable@[i]).from <= position <= history.unreadable@[i].through
}

/// The history says how the position ended.
pub closed spec fn said<E>(goal: Goal, history: UncoveredHistory<E>, position: int) -> bool {
    ||| opened(position) && (may_owe(position) ==> history.owes_erase)
        && (in_last(goal, position) ==> history.last_segment_opens)
    ||| below_own(position)
    ||| listed(history, position)
}

/// The history claims nothing that is not so.
pub closed spec fn honest<E>(goal: Goal, history: UncoveredHistory<E>) -> bool {
    &&& history.not_asked@ == goal.not_asked
    &&& forall|i: int, p: int| 0 <= i < history.unreadable@.len()
        && history.unreadable@[i].from <= p <= history.unreadable@[i].through
        ==> #[trigger] lost(history.unreadable@[i].evidence, p) && covers(goal.needed, p)
    &&& history.owes_erase ==> exists|p: int| #[trigger] opened(p) && may_owe(p) && covers(goal.needed, p)
    &&& history.last_segment_opens ==> exists|p: int| #[trigger] opened(p) && in_last(goal, p) && covers(goal.needed, p)
}

/// The walk has passed the position when it stands at `at` of the range `turn`.
spec fn passed(ranges: Seq<(u64, u64)>, turn: int, at: int, position: int) -> bool {
    covers(ranges.take(turn), position) || (turn < ranges.len() && ranges[turn].0 <= position < at)
}

spec fn stands<E>(goal: Goal, history: UncoveredHistory<E>, turn: int, at: int) -> bool {
    &&& honest(goal, history)
    &&& forall|p: int| #[trigger] passed(goal.needed, turn, at, p) ==> said(goal, history, p)
    &&& forall|i: int| 0 <= i < turn && i < goal.needed.len() ==> !holds_none(#[trigger] goal.needed[i], goal.end)
}

pub open spec fn holds_none(range: (u64, u64), end: u64) -> bool {
    range.0 == 0 || range.0 > range.1 || range.1 > end
}

/// The caller's end is the drop that this log's head names.
pub open spec fn same_end(database: u128, given: GivenEnd, head: Option<HeadEnd>) -> bool {
    given.kind is Dropped && given.database == database && (head matches Some(named) && named.end == given.end)
}

/// The goal asks about the positions of `ranges` that `asked` needs, and names the others as left out.
pub open spec fn divides(goal: Goal, ranges: Seq<(u64, u64)>, asked: Asked) -> bool {
    &&& forall|p: int| #[trigger] covers(goal.needed, p) == (covers(ranges, p) && needs(asked, goal.last_from, p))
    &&& forall|p: int| #[trigger] covers(goal.not_asked, p) == (covers(ranges, p) && !needs(asked, goal.last_from, p))
}

impl<E> Walk<E> {
    #[verifier::type_invariant]
    closed spec fn in_a_range(self) -> bool { self.turn < self.ranges.len() && self.at <= self.last }

    spec fn aim(self) -> Goal {
        Goal { needed: self.ranges@, not_asked: self.history.not_asked@, last_from: self.last_from, end: self.ended }
    }

    /// The part of the walk behind `at` is accounted for.
    spec fn sound(self) -> bool {
        &&& self.turn < self.ranges@.len()
        &&& self.ranges@[self.turn as int].0 <= self.at <= self.last
        &&& self.last == self.ranges@[self.turn as int].1
        &&& !holds_none(self.ranges@[self.turn as int], self.ended)
        &&& stands(self.aim(), self.history, self.turn as int, self.at as int)
        &&& self.held matches Some(held) ==> held.base <= self.at <= held.end
            && forall|p: int| held.base <= p <= held.end ==> #[trigger] base_of(p) == held.base
    }

    spec fn told_true<S>(self, told: Told<S, E>) -> bool {
        match (self.held, told) {
            (None, Told::Holder(extent)) => holder_true(self.at, extent),
            (Some(held), Told::Account(account)) => account_true(held.end, self.at, self.last, account),
            _ => false,
        }
    }

    spec fn rest(self) -> (nat, nat) {
        ((self.ranges@.len() - self.turn) as nat, (2 * (self.last - self.at) + if self.held is None { 1int } else { 0 }) as nat)
    }
}

impl<S, E> Law<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>> for Walk<E> {
    type Goal = Goal;

    closed spec fn goal(&self) -> Goal { self.aim() }

    closed spec fn awaits(&self, request: Ask<S>) -> bool {
        self.sound() && match request {
            Ask::Holder { at } => self.held is None && at == self.at,
            Ask::Account { end, from, last, .. } =>
                self.held matches Some(held) && end == held.end && from == self.at && last == self.last,
        }
    }

    open spec fn answers(request: Ask<S>, answer: Told<S, E>) -> bool {
        match (request, answer) {
            (Ask::Holder { at }, Told::Holder(extent)) => holder_true(at, extent),
            (Ask::Account { end, from, last, .. }, Told::Account(account)) => account_true(end, from, last, account),
            _ => false,
        }
    }

    /// With true answers a walk is refused only for a range that holds no position of the log.
    open spec fn meets(goal: Goal, end: Result<UncoveredHistory<E>, Refusal>) -> bool {
        match end {
            Ok(history) => honest(goal, history)
                && (forall|p: int| #[trigger] covers(goal.needed, p) ==> said(goal, history, p))
                && forall|i: int| 0 <= i < goal.needed.len() ==> !holds_none(#[trigger] goal.needed[i], goal.end),
            Err(refusal) => refusal is BadRange
                && exists|i: int| 0 <= i < goal.needed.len() && holds_none(#[trigger] goal.needed[i], goal.end),
        }
    }

    closed spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// What a history said stays said when it grows.
proof fn stays_said<E>(goal: Goal, before: UncoveredHistory<E>, after: UncoveredHistory<E>, position: int)
    requires
        said(goal, before, position),
        before.owes_erase ==> after.owes_erase,
        before.last_segment_opens ==> after.last_segment_opens,
        before.unreadable@.len() <= after.unreadable@.len(),
        forall|i: int| 0 <= i < before.unreadable@.len() ==> #[trigger] after.unreadable@[i] == before.unreadable@[i],
    ensures said(goal, after, position),
{
    if listed(before, position) {
        let i = choose|i: int| 0 <= i < before.unreadable@.len()
            && (#[trigger] before.unreadable@[i]).from <= position <= before.unreadable@[i].through;
        assert(after.unreadable@[i] == before.unreadable@[i]);
    }
}

/// A walk that finished one range has passed all of it.
proof fn whole_range(ranges: Seq<(u64, u64)>, turn: int, position: int)
    requires 0 <= turn < ranges.len(), passed(ranges, turn + 1, 0, position),
    ensures passed(ranges, turn, ranges[turn].1 + 1, position),
{
    let done = ranges.take(turn + 1);
    let i = choose|i: int| 0 <= i < done.len() && within(Some(#[trigger] done[i]), position);
    if i < turn { assert(ranges.take(turn)[i] == done[i]); } else { assert(done[i] == ranges[turn]); }
}

}

impl<E> UncoveredHistory<E> {
    pub fn unreadable(&self) -> &[UnreadableRange<E>] { &self.unreadable }

    /// The parts of the given ranges that [`Asked`] left out. Nothing is known about them.
    pub fn not_asked(&self) -> &[(u64, u64)] { &self.not_asked }

    /// Whether an opened generation may hold an erase that was never published. It lies after the last published one, and
    /// the log has a masking record at or after it. An opening does not say which records erase, so a later record that
    /// masks for another reason also counts.
    pub fn owes_erase(&self) -> bool { self.owes_erase }

    /// Whether an asked position of the last segment opened now. Then it was only out of reach when the disposal tried to
    /// certify it, and the next pass can.
    pub fn last_segment_opens(&self) -> bool { self.last_segment_opens }
}

/// Starts the walk over the parts of `ranges` that `asked` needs, in the log of `database`, whose head names `head`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        !same_end(database, given, head) ==> (out matches Next::Done(Err(refusal)) && refusal is OtherEnd),
        same_end(database, given, head) ==> exists|goal: Goal| {
            &&& #[trigger] leads::<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>, Walk<E>>(out, goal)
            &&& divides(goal, ranges@, asked)
            &&& goal.end == given.end
            &&& (head matches Some(named) && goal.last_from == named.last_from)
        },
))]
pub fn begin<S, E>(database: u128, given: GivenEnd, head: Option<HeadEnd>, ranges: &[(u64, u64)], asked: Asked) -> Step<S, E> {
    let Some(head) = head else { return Next::Done(Err(Refusal::OtherEnd)) };
    let dropped = match given.kind {
        EndKind::Dropped => true,
        EndKind::Unborn | EndKind::UnsealedFork => false,
    };
    if !dropped || given.database != database || head.end != given.end { return Next::Done(Err(Refusal::OtherEnd)); }
    let (needed, not_asked) = split_asked(asked, ranges, head.last_from);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost goal = Goal { needed: needed@, not_asked: not_asked@, last_from: head.last_from, end: given.end };
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|p: int| !(#[trigger] passed(goal.needed, 0, 0, p)) by { assert(goal.needed.take(0).len() == 0); }
        assert(divides(goal, ranges@, asked));
    }
    let history = UncoveredHistory { unreadable: Vec::new(), not_asked, owes_erase: false, last_segment_opens: false };
    enter(needed, 0, given.end, head.last_from, history)
}

/// Goes to the range `turn`, or ends behind the last one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires turn <= ranges@.len(),
    ensures
        out matches Next::Ask(_, walk) ==> walk.rest().0 == ranges@.len() - turn,
        ({
            let goal = Goal { needed: ranges@, not_asked: history.not_asked@, last_from, end: ended };
            stands(goal, history, turn as int, 0)
                ==> leads::<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>, Walk<E>>(out, goal)
        }),
))]
fn enter<S, E>(
    ranges: Vec<(u64, u64)>, turn: usize, ended: u64, last_from: Option<u64>, history: UncoveredHistory<E>,
) -> Step<S, E> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost goal = Goal { needed: ranges@, not_asked: history.not_asked@, last_from, end: ended }; }
    if turn >= ranges.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(ranges@.take(turn as int) =~= ranges@);
            assert forall|p: int| stands(goal, history, turn as int, 0) && #[trigger] covers(goal.needed, p)
                implies said(goal, history, p) by { assert(passed(goal.needed, turn as int, 0, p)); }
        }
        return Next::Done(Ok(history));
    }
    let (from, last) = ranges[turn];
    if from == 0 || from > last || last > ended {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(holds_none(goal.needed[turn as int], goal.end)); }
        return Next::Done(Err(Refusal::BadRange));
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|p: int| stands(goal, history, turn as int, 0) && #[trigger] passed(goal.needed, turn as int, from as int, p)
            implies said(goal, history, p) by { assert(passed(goal.needed, turn as int, 0, p)); }
    }
    Next::Ask(Ask::Holder { at: from }, Walk { ranges, turn, at: from, last, ended, last_from, held: None, history })
}

/// `listed`, and behind it each of `evidence` for `[from, through]`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out@.len() == listed@.len() + evidence@.len(),
        forall|i: int| 0 <= i < listed@.len() ==> #[trigger] out@[i] == listed@[i],
        forall|i: int| listed@.len() <= i < out@.len()
            ==> #[trigger] out@[i] == (UnreadableRange { from, through, evidence: evidence@[i - listed@.len()] }),
))]
fn with_lost<E>(listed: Vec<UnreadableRange<E>>, from: u64, through: u64, evidence: Vec<E>) -> Vec<UnreadableRange<E>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! {
        let ghost all = evidence@;
        let ghost before = listed@;
    }
    let mut longer = listed;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == all,
            longer@.len() == before.len() + iter.index@,
            forall|i: int| 0 <= i < before.len() ==> #[trigger] longer@[i] == before[i],
            forall|i: int| before.len() <= i < longer@.len()
                ==> #[trigger] longer@[i] == (UnreadableRange { from, through, evidence: all[i - before.len()] }),
    ))]
    for proof in evidence {
        longer.push(UnreadableRange { from, through, evidence: proof });
    }
    longer
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<E> Walk<E> {
    /// Goes on behind `through`, the last position that the history now speaks for.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out matches Next::Ask(_, walk) ==> walk.rest().0 < self.rest().0
                || (walk.rest().0 == self.rest().0 && walk.rest().1 < 2 * (self.last - self.at)),
            self.sound() && self.at <= through
                && (forall|p: int| self.at <= p <= through && p <= self.last ==> #[trigger] said(self.aim(), self.history, p))
                ==> leads::<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>, Walk<E>>(out, self.aim()),
    ))]
    fn advance<S>(self, through: u64) -> Step<S, E> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost goal = self.aim();
            let ghost turn = self.turn as int;
            let ghost told = self.sound() && self.at <= through
                && forall|p: int| self.at <= p <= through && p <= self.last ==> #[trigger] said(goal, self.history, p);
        }
        match accounting::walked(self.at, through, self.last) {
            accounting::Walked::Stuck => Next::Done(Err(Refusal::Stuck)),
            accounting::Walked::Whole => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|p: int| told && #[trigger] passed(goal.needed, turn + 1, 0, p)
                        implies said(goal, self.history, p) by {
                        whole_range(goal.needed, turn, p);
                        if p < self.at || covers(goal.needed.take(turn), p) {
                            assert(passed(goal.needed, turn, self.at as int, p));
                        }
                    }
                }
                enter(self.ranges, self.turn + 1, self.ended, self.last_from, self.history)
            }
            accounting::Walked::Next(next) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|p: int| told && #[trigger] passed(goal.needed, turn, next as int, p)
                        implies said(goal, self.history, p) by {
                        if p < self.at || covers(goal.needed.take(turn), p) {
                            assert(passed(goal.needed, turn, self.at as int, p));
                        }
                    }
                }
                Next::Ask(Ask::Holder { at: next }, Walk { at: next, held: None, ..self })
            }
        }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out matches Next::Ask(_, walk) ==> fewer(walk.rest(), self.rest()),
            self.sound() && self.told_true(told)
                ==> leads::<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>, Walk<E>>(out, self.aim()),
    ))]
    fn take<S>(self, told: Told<S, E>) -> Step<S, E> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { use_type_invariant(&self); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost goal = self.aim();
            let ghost before = self.history;
            let ghost turn = self.turn as int;
            let ghost at = self.at as int;
            let ghost told_so = self.sound() && self.told_true(told);
        }
        match (self.held, told) {
            (None, Told::Holder(Extent::Segment { segment, base, end })) => {
                let request = Ask::Account { segment, end, from: self.at, last: self.last };
                Next::Ask(request, Walk { held: Some(Held { base, end }), ..self })
            }
            (None, Told::Holder(Extent::BeforeOwn { through })) => self.advance(through),
            (None, Told::Holder(Extent::Unreadable { through, evidence })) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost proofs = evidence@; }
                let through = if through < self.last { through } else { self.last };
                let UncoveredHistory { unreadable, not_asked, owes_erase, last_segment_opens } = self.history;
                let unreadable = with_lost(unreadable, self.at, through, evidence);
                let history = UncoveredHistory { unreadable, not_asked, owes_erase, last_segment_opens };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if told_so {
                        let old_len = before.unreadable@.len() as int;
                        assert forall|p: int| at <= p <= through implies #[trigger] covers(goal.needed, p) by {
                            assert(within(Some(goal.needed[turn]), p));
                        }
                        assert forall|i: int, p: int| 0 <= i < history.unreadable@.len()
                            && history.unreadable@[i].from <= p <= history.unreadable@[i].through
                            implies #[trigger] lost(history.unreadable@[i].evidence, p) && covers(goal.needed, p) by {
                            if i < old_len {
                                assert(history.unreadable@[i] == before.unreadable@[i]);
                                assert(lost(before.unreadable@[i].evidence, p));
                            } else {
                                assert(lost(proofs[i - old_len], p));
                            }
                        }
                        assert forall|p: int| #[trigger] passed(goal.needed, turn, at, p) implies said(goal, history, p) by {
                            stays_said(goal, before, history, p);
                        }
                        assert forall|p: int| at <= p <= through implies #[trigger] said(goal, history, p) by {
                            assert(history.unreadable@[old_len].from <= p <= history.unreadable@[old_len].through);
                            assert(listed(history, p));
                        }
                    }
                }
                Walk { history, ..self }.advance(through)
            }
            (Some(held), Told::Account(account)) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof_decl! { let ghost given = account; }
                let SegmentAccount { through, unread, owes_erase: owes } = account;
                let of_last = match self.last_from {
                    Some(from) => from == held.base,
                    None => false,
                };
                let UncoveredHistory { mut unreadable, not_asked, owes_erase, last_segment_opens } = self.history;
                // An unreadable rest that starts at `at` means that nothing of the segment opened.
                let opens = match unread {
                    None => true,
                    Some((from, evidence)) => {
                        unreadable.push(UnreadableRange { from, through, evidence });
                        from > self.at
                    }
                };
                let history = UncoveredHistory {
                    unreadable, not_asked, owes_erase: owes_erase || owes,
                    last_segment_opens: last_segment_opens || (of_last && opens),
                };
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    if told_so {
                        let old_len = before.unreadable@.len() as int;
                        assert forall|p: int| at <= p <= through implies #[trigger] covers(goal.needed, p) by {
                            assert(within(Some(goal.needed[turn]), p));
                        }
                        assert forall|i: int, p: int| 0 <= i < history.unreadable@.len()
                            && history.unreadable@[i].from <= p <= history.unreadable@[i].through
                            implies #[trigger] lost(history.unreadable@[i].evidence, p) && covers(goal.needed, p) by {
                            if i < old_len {
                                assert(history.unreadable@[i] == before.unreadable@[i]);
                                assert(lost(before.unreadable@[i].evidence, p));
                            }
                        }
                        if history.owes_erase && !before.owes_erase {
                            let p = choose|p: int| at <= p < opens_below(given) && #[trigger] opened(p) && may_owe(p);
                            assert(opened(p) && may_owe(p) && covers(goal.needed, p));
                        }
                        if history.last_segment_opens && !before.last_segment_opens {
                            assert(opened(at) && base_of(at) == held.base);
                            assert(in_last(goal, at) && covers(goal.needed, at));
                        }
                        assert forall|p: int| #[trigger] passed(goal.needed, turn, at, p) implies said(goal, history, p) by {
                            stays_said(goal, before, history, p);
                        }
                        assert forall|p: int| at <= p <= through implies #[trigger] said(goal, history, p) by {
                            if p < opens_below(given) {
                                assert(opened(p) && opened(at) && base_of(p) == held.base);
                                assert(may_owe(p) ==> history.owes_erase);
                            } else {
                                assert(history.unreadable@[old_len].from <= p <= history.unreadable@[old_len].through);
                                assert(listed(history, p));
                            }
                        }
                    }
                }
                Walk { history, ..self }.advance(through)
            }
            (None, Told::Account(_)) | (Some(_), Told::Holder(_)) => Next::Done(Err(Refusal::Stray)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<S, E> Plan<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>> for Walk<E> {
    fn step(self, answer: Told<S, E>) -> Step<S, E> { self.take(answer) }
}
