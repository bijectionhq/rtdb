//! Whether a segment is stored nowhere any more, from what its members and the operator say.
//!
//! A member settles its own part by a signed absence. The operator's statement about its store counts only while the member
//! is silent: one that answers has a store. `verification/verus/stored_nowhere` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// A member that did not say itself that it stores nothing of the segment.
pub struct Owes<M> {
    pub member: M,
    /// It gave another answer, so its store exists and may hold the segment.
    pub answered: bool,
}

pub enum Ask<'a, M> {
    /// Ask every one of these members now.
    Members(&'a [M]),
    /// What did the operator state about the store of this silent member?
    Statement { member: M },
    /// This member answered. Report it if a statement says that its store no longer exists.
    Answering { member: M },
}

/// An answer hands the member back, so that nobody has to copy it.
pub enum Told<M, T> {
    Owing(Vec<Owes<M>>),
    /// The members belong to a pool that this node cannot ask.
    OtherPool,
    Stated { member: M, statement: Option<T> },
    Reported { member: M },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Refusal<M> {
    /// The segment names no member.
    NoMembers,
    OtherPool,
    Members { silent: Vec<M>, answering: Vec<M> },
    /// An answer belongs to another request.
    Stray,
}

#[derive(Clone, Copy)]
enum Waits {
    Members,
    Statement,
    Report,
}

/// The members left to judge, and what the others showed.
pub struct NowhereRead<'a, M, T> {
    members: &'a [M],
    waits: Waits,
    owing: Vec<Owes<M>>,
    destroyed: Vec<(M, T)>,
    silent: Vec<M>,
    answering: Vec<M>,
}

type Step<'a, M, T> = Next<Ask<'a, M>, NowhereRead<'a, M, T>, Result<Vec<(M, T)>, Refusal<M>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the segment at hand. They have no definition, so whatever is proved holds for every segment.

/// The member said itself that it stores nothing of the segment.
pub uninterp spec fn absent<M>(member: M) -> bool;
/// The member gave another answer.
pub uninterp spec fn answers_else<M>(member: M) -> bool;
/// The operator stated `statement` about the exact store of the member.
pub uninterp spec fn stated<M, T>(member: M, statement: T) -> bool;
/// This node cannot ask the members.
pub uninterp spec fn out_of_scope<M>(members: Seq<M>) -> bool;

pub open spec fn owed_by<M>(owing: Seq<Owes<M>>, member: M) -> bool {
    exists|i: int| 0 <= i < owing.len() && (#[trigger] owing[i]).member == member
}

pub open spec fn excused<M, T>(destroyed: Seq<(M, T)>, member: M) -> bool {
    exists|i: int| 0 <= i < destroyed.len() && (#[trigger] destroyed[i]).0 == member
}

/// Each entry is a silent member with the statement about its store.
pub open spec fn silent_and_stated<M, T>(destroyed: Seq<(M, T)>) -> bool {
    forall|i: int| 0 <= i < destroyed.len() ==> {
        &&& !answers_else((#[trigger] destroyed[i]).0)
        &&& stated(destroyed[i].0, destroyed[i].1)
    }
}

pub open spec fn split_by_answer<M>(silent: Seq<M>, answering: Seq<M>) -> bool {
    &&& forall|i: int| 0 <= i < silent.len() ==> !answers_else(#[trigger] silent[i])
    &&& forall|i: int| 0 <= i < answering.len() ==> answers_else(#[trigger] answering[i])
}

impl<'a, M, T> NowhereRead<'a, M, T> {
    /// Nothing was forgotten: each member is absent, still owed, excused, `pending`, or keeps the segment undecided.
    spec fn sound(self, pending: Option<M>) -> bool {
        &&& silent_and_stated(self.destroyed@)
        &&& split_by_answer(self.silent@, self.answering@)
        &&& forall|i: int| 0 <= i < self.owing@.len() ==>
            (#[trigger] self.owing@[i]).answered == answers_else(self.owing@[i].member)
        &&& forall|i: int| 0 <= i < self.members@.len() ==> {
            ||| absent(#[trigger] self.members@[i])
            ||| owed_by(self.owing@, self.members@[i])
            ||| excused(self.destroyed@, self.members@[i])
            ||| pending == Some(self.members@[i])
            ||| self.silent@.len() > 0 || self.answering@.len() > 0
        }
    }

    spec fn rest(self) -> (nat, nat) { (if self.waits is Members { 1 } else { 0 }, self.owing@.len()) }
}

impl<'a, M, T> Law<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>> for NowhereRead<'a, M, T> {
    type Goal = Seq<M>;

    closed spec fn goal(&self) -> Seq<M> { self.members@ }

    closed spec fn awaits(&self, request: Ask<'a, M>) -> bool {
        match request {
            Ask::Members(members) => self.waits is Members && members == self.members && self.owing@.len() == 0
                && self.destroyed@.len() == 0 && self.silent@.len() == 0 && self.answering@.len() == 0,
            Ask::Statement { member } => self.waits is Statement && !answers_else(member) && self.sound(Some(member)),
            Ask::Answering { member } => self.waits is Report && answers_else(member) && self.sound(Some(member)),
        }
    }

    /// A true list of the members that owe an answer leaves out only those that said that they store nothing.
    open spec fn answers(request: Ask<'a, M>, answer: Told<M, T>) -> bool {
        match (request, answer) {
            (Ask::Members(members), Told::Owing(owing)) => {
                &&& forall|i: int| 0 <= i < members@.len() ==> absent(#[trigger] members@[i]) || owed_by(owing@, members@[i])
                &&& forall|i: int| 0 <= i < owing@.len() ==> (#[trigger] owing@[i]).answered == answers_else(owing@[i].member)
            }
            (Ask::Members(members), Told::OtherPool) => out_of_scope(members@),
            (Ask::Statement { member }, Told::Stated { member: back, statement }) => back == member
                && (statement matches Some(statement) ==> stated(member, statement)),
            (Ask::Answering { member }, Told::Reported { member: back }) => back == member,
            _ => false,
        }
    }

    open spec fn meets(goal: Seq<M>, end: Result<Vec<(M, T)>, Refusal<M>>) -> bool {
        match end {
            Ok(destroyed) => silent_and_stated(destroyed@)
                && forall|i: int| 0 <= i < goal.len() ==> absent(#[trigger] goal[i]) || excused(destroyed@, goal[i]),
            Err(Refusal::NoMembers) => goal.len() == 0,
            Err(Refusal::OtherPool) => out_of_scope(goal),
            Err(Refusal::Members { silent, answering }) => silent@.len() + answering@.len() > 0
                && split_by_answer(silent@, answering@),
            Err(Refusal::Stray) => false,
        }
    }

    closed spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// One more excuse takes none away.
proof fn still_excused<M, T>(destroyed: Seq<(M, T)>, more: (M, T), member: M)
    requires excused(destroyed, member) || more.0 == member,
    ensures excused(destroyed.push(more), member),
{
    let longer = destroyed.push(more);
    if excused(destroyed, member) {
        let i = choose|i: int| 0 <= i < destroyed.len() && (#[trigger] destroyed[i]).0 == member;
        assert(longer[i] == destroyed[i]);
    } else {
        assert(longer[destroyed.len() as int] == more);
    }
}

/// Who no longer owes once the first member is taken out is that member.
proof fn first_taken<M>(owing: Seq<Owes<M>>, member: M)
    requires owing.len() > 0, owed_by(owing, member),
    ensures owed_by(owing.remove(0), member) || owing[0].member == member,
{
    let i = choose|i: int| 0 <= i < owing.len() && (#[trigger] owing[i]).member == member;
    if i > 0 { assert(owing.remove(0)[i - 1] == owing[i]); }
}

}

/// Starts with all the members that the segment's genesis names.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures leads::<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>, NowhereRead<'a, M, T>>(out, members@),
))]
pub fn begin<'a, M, T>(members: &'a [M]) -> Step<'a, M, T> {
    if members.len() == 0 { return Next::Done(Err(Refusal::NoMembers)); }
    Next::Ask(Ask::Members(members), NowhereRead {
        members, waits: Waits::Members, owing: Vec::new(), destroyed: Vec::new(), silent: Vec::new(), answering: Vec::new(),
    })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a, M, T> NowhereRead<'a, M, T> {
    /// Goes to the next member that owes an answer, or judges them all.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            out matches Next::Ask(_, read) ==> read.rest().0 == 0 && read.rest().1 < self.owing@.len(),
            self.sound(None) ==> leads::<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>, Self>(out, self.members@),
    ))]
    fn next(self) -> Step<'a, M, T> {
        let NowhereRead { members, waits: _, mut owing, destroyed, silent, answering } = self;
        if owing.len() == 0 {
            return Next::Done(if silent.len() == 0 && answering.len() == 0 {
                Ok(destroyed)
            } else {
                Err(Refusal::Members { silent, answering })
            });
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost all = owing@; }
        // A segment has a handful of members.
        let Owes { member, answered } = owing.remove(0);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| 0 <= i < members@.len() && owed_by(all, #[trigger] members@[i])
                implies owed_by(owing@, members@[i]) || member == members@[i] by { first_taken(all, members@[i]); }
            assert forall|i: int| 0 <= i < owing@.len() implies #[trigger] owing@[i] == all[i + 1] by {}
        }
        let (request, waits) = if answered {
            (Ask::Answering { member }, Waits::Report)
        } else {
            (Ask::Statement { member }, Waits::Statement)
        };
        Next::Ask(request, NowhereRead { members, waits, owing, destroyed, silent, answering })
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a, M, T> Plan<Ask<'a, M>, Told<M, T>, Result<Vec<(M, T)>, Refusal<M>>> for NowhereRead<'a, M, T> {
    fn step(self, answer: Told<M, T>) -> Step<'a, M, T> {
        let NowhereRead { members, waits, owing, mut destroyed, mut silent, mut answering } = self;
        let owing = match (waits, answer) {
            (Waits::Members, Told::Owing(owing)) => owing,
            (Waits::Members, Told::OtherPool) => return Next::Done(Err(Refusal::OtherPool)),
            (Waits::Statement, Told::Stated { member, statement: Some(statement) }) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|i: int| 0 <= i < members@.len()
                        && (excused(destroyed@, #[trigger] members@[i]) || member == members@[i])
                        implies excused(destroyed@.push((member, statement)), members@[i]) by {
                        still_excused(destroyed@, (member, statement), members@[i]);
                    }
                }
                destroyed.push((member, statement));
                owing
            }
            (Waits::Statement, Told::Stated { member, statement: None }) => {
                silent.push(member);
                owing
            }
            (Waits::Report, Told::Reported { member }) => {
                answering.push(member);
                owing
            }
            (Waits::Members, Told::Stated { .. } | Told::Reported { .. })
            | (Waits::Statement, Told::Owing(_) | Told::OtherPool | Told::Reported { .. })
            | (Waits::Report, Told::Owing(_) | Told::OtherPool | Told::Stated { .. }) => return Next::Done(Err(Refusal::Stray)),
        };
        NowhereRead { members, waits, owing, destroyed, silent, answering }.next()
    }
}
