//! Whether a publication may join the catalog of its table, and from which version its files count.
//!
//! The writer asks before it appends a record, and every fold of the record asks again, so both must answer from the table
//! and the record alone. [`admissible`], [`extends`] and [`succeeds`] say what an answer of [`Verdict::Applied`] means for a
//! publication of files, one of derived files and a change of a cold manifest. A caller gathers what its catalog knows of
//! each file that the record names. `verification/verus/publication_rule` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Version;

use crate::publish_step::{EraseStanding, attaches_tail, can_close_below, covers_cut, erase_standing, input_available};
#[cfg(verus_keep_ghost)]
use crate::publish_step::{
    erase_covers_input, erase_follows_plan, life_contains, lower_set_can_close, named, tail_is_adjacent,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a table's catalog holds beside its files.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Table {
    pub retired: bool,
    pub flushed: Version,
    pub last_erase: Option<Version>,
    pub floor: Version,
    /// Each file that the catalog forgot was taken at or below this version.
    pub forgotten: Version,
}

/// Where a record stands, the cut it was planned at, and the erase whose mask its files carry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Plan {
    pub at: Version,
    pub base: Version,
    pub witness: Option<Version>,
}

/// When a file was admitted, as this catalog's own versions count it, and when a publication took it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Lifetime {
    pub admitted: Version,
    pub removed: Option<Version>,
}

/// A file that a record names, with what the catalog knows of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Named<T> {
    pub name: T,
    pub live: bool,
    pub life: Option<Lifetime>,
    /// The record named the file already.
    pub again: bool,
    /// The cold manifest of the record describes the file as the catalog holds it.
    pub held: bool,
}

/// What else a publication of files asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Claim<T> {
    /// The versions `(lower, upper]` of the live rows that a flush writes.
    pub tail: Option<(Version, Version)>,
    /// The version below which the publication closes the markers of its table.
    pub closes: Option<Version>,
    /// A live file that the record leaves and that may hold a row at or below `closes`.
    pub open_below: Option<T>,
    /// The record drops versions by a horizon, so it has to name every file that was live at its base.
    pub complete: bool,
    /// The version that the root of an offload covers.
    pub cold: Option<Version>,
    /// The record leaves out what no read from its horizon on finds, for which it has to read every live file.
    pub prunes: bool,
    /// A live file that the record leaves.
    pub left: Option<T>,
}

/// A live file that a publication extends by derived files.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Extended<T> {
    pub name: T,
    pub live: bool,
    pub admitted: Version,
    /// The record adds a file that the catalog does not hold on it yet.
    pub adds: bool,
}

/// The answer to a publication. Each but `Applied` leaves the catalog as it is, and each that names a file names one that
/// is at fault.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verdict<T> {
    Applied,
    AlreadyApplied,
    Retired,
    Empty,
    NotAfterPlan,
    InputNotLive(T),
    OutputNotFresh(T),
    TailMismatch,
    FalseWitness,
    ErasedSincePlan,
    Tainted(T),
    WrongHeldEvidence(T),
    PlanForgotten,
    MarkerAboveFloor,
    OpenBelow(T),
    Unread(T),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn number(version: Option<Version>) -> Option<nat> {
    match version { Some(at) => Some(at.0 as nat), None => None }
}

pub open spec fn holds_at(life: Lifetime, cut: Version) -> bool {
    life_contains(life.admitted.0 as nat, number(life.removed), cut.0 as nat)
}

/// The record may take the file: it is live, it was at the plan, and the record takes it once.
pub open spec fn usable<T>(input: Named<T>, plan: Plan) -> bool {
    &&& input.live && !input.again
    &&& input.life is Some
    &&& holds_at(input.life->0, plan.base) && holds_at(input.life->0, plan.at)
}

/// No file of this name was ever in the catalog's sight, and the record writes it once.
pub open spec fn fresh<T>(output: Named<T>) -> bool { output.life is None && !output.again }

pub open spec fn admitted_of<T>(file: Named<T>) -> nat {
    match file.life { Some(life) => life.admitted.0 as nat, None => 0 }
}

pub open spec fn taken<T>(input: Named<T>) -> bool { input.life is Some && input.life->0.removed is Some }

/// The catalog holds the outcome of the record: its files were admitted and what it read was taken.
pub open spec fn folded<T>(inputs: Seq<Named<T>>, outputs: Seq<Named<T>>) -> bool {
    &&& outputs.len() > 0
    &&& forall|i: int| 0 <= i < outputs.len() ==> (#[trigger] outputs[i]).life is Some
    &&& forall|i: int| 0 <= i < inputs.len() ==> taken(#[trigger] inputs[i])
}

/// The record names no erase as masked but one that stands before it and that the table knows of.
pub open spec fn true_witness(table: Table, plan: Plan) -> bool {
    plan.witness is Some ==> (plan.witness->0).0 < plan.at.0 && table.last_erase is Some
        && (plan.witness->0).0 <= (table.last_erase->0).0
}

/// The plan follows the table's latest erase, or masked it.
pub open spec fn follows_erases(table: Table, plan: Plan) -> bool {
    table.last_erase is Some ==> !erase_follows_plan(
        plan.base.0 as nat, (table.last_erase->0).0 as nat, plan.at.0 as nat, number(plan.witness))
}

/// A file admitted at `admitted` holds no row that the table's latest erase took, or the record masked them.
pub open spec fn clean(table: Table, plan: Plan, admitted: nat) -> bool {
    table.last_erase is Some ==> erase_covers_input(admitted, (table.last_erase->0).0 as nat, number(plan.witness))
}

/// What a publication of files has to be for the catalog to take it.
pub open spec fn admissible<T>(table: Table, plan: Plan, claim: Claim<T>, inputs: Seq<Named<T>>, outputs: Seq<Named<T>>) -> bool {
    &&& !table.retired
    &&& inputs.len() > 0 || claim.tail is Some
    &&& plan.base.0 < plan.at.0
    &&& forall|i: int| 0 <= i < inputs.len() ==> usable(#[trigger] inputs[i], plan)
    &&& forall|i: int| 0 <= i < outputs.len() ==> fresh(#[trigger] outputs[i])
    &&& claim.tail is Some ==> tail_is_adjacent(
            table.flushed.0 as nat, (claim.tail->0).0.0 as nat, (claim.tail->0).1.0 as nat, plan.at.0 as nat)
    &&& true_witness(table, plan) && follows_erases(table, plan)
    &&& forall|i: int| 0 <= i < inputs.len() ==> clean(table, plan, admitted_of(#[trigger] inputs[i]))
    &&& claim.cold is Some ==> (claim.cold->0).0 < plan.at.0
            && forall|i: int| 0 <= i < inputs.len() ==> (#[trigger] inputs[i]).held
    &&& claim.closes is Some ==> claim.open_below is None
            && lower_set_can_close((claim.closes->0).0 as nat, table.floor.0 as nat, table.flushed.0 as nat)
    &&& claim.complete ==> table.forgotten.0 <= plan.base.0
    &&& claim.prunes ==> claim.left is None
}

/// A refusal that names a file names one that the record cannot have.
pub open spec fn at_fault<T>(table: Table, plan: Plan, inputs: Seq<Named<T>>, outputs: Seq<Named<T>>, verdict: Verdict<T>) -> bool {
    match verdict {
        Verdict::InputNotLive(name) =>
            exists|i: int| 0 <= i < inputs.len() && (#[trigger] inputs[i]).name == name && !usable(inputs[i], plan),
        Verdict::OutputNotFresh(name) =>
            exists|i: int| 0 <= i < outputs.len() && (#[trigger] outputs[i]).name == name && !fresh(outputs[i]),
        Verdict::Tainted(name) => exists|i: int| 0 <= i < inputs.len() && (#[trigger] inputs[i]).name == name
            && !clean(table, plan, admitted_of(inputs[i])),
        Verdict::WrongHeldEvidence(name) =>
            exists|i: int| 0 <= i < inputs.len() && (#[trigger] inputs[i]).name == name && !inputs[i].held,
        _ => true,
    }
}

pub open spec fn all_live<T>(tries: Seq<Extended<T>>) -> bool {
    forall|i: int| 0 <= i < tries.len() ==> (#[trigger] tries[i]).live
}

pub open spec fn adds<T>(tries: Seq<Extended<T>>) -> bool {
    exists|i: int| 0 <= i < tries.len() && (#[trigger] tries[i]).adds
}

/// What a publication of derived files has to be. One that only drops files reads no row, so no erase stands against it.
pub open spec fn extends<T>(table: Table, plan: Plan, tries: Seq<Extended<T>>, drops: bool, reused: Option<T>) -> bool {
    &&& !table.retired && all_live(tries)
    &&& adds(tries) || drops
    &&& plan.base.0 < plan.at.0
    &&& true_witness(table, plan)
    &&& adds(tries) ==> follows_erases(table, plan)
    &&& forall|i: int| 0 <= i < tries.len() && (#[trigger] tries[i]).adds ==> clean(table, plan, tries[i].admitted.0 as nat)
    &&& reused is None
}

/// What the successor of a cold manifest has to be. `settled` is the erase that the runs of the manifest are settled
/// through, and `settles` the one that the record settles them through, `None` for a record that adds sections. Sections
/// are made from rows that every erase left, and a settlement is one of the latest erase.
pub open spec fn succeeds(table: Table, plan: Plan, frontier: Version, settled: Version, settles: Option<Version>) -> bool {
    &&& !table.retired
    &&& plan.base.0 < plan.at.0 && frontier.0 < plan.at.0
    &&& match table.last_erase {
        Some(erase) => {
            &&& !erase_follows_plan(plan.base.0 as nat, erase.0 as nat, plan.at.0 as nat, None)
            &&& match settles {
                Some(through) => through.0 == erase.0 && settled.0 < erase.0,
                None => erase.0 <= settled.0,
            }
        }
        None => settles is None,
    }
}

} // verus!

/// The first file that the record may not take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => at < inputs@.len() && !usable(inputs@[at as int], *plan),
    None => forall|i: int| 0 <= i < inputs@.len() ==> usable(#[trigger] inputs@[i], *plan),
}))]
fn first_unusable<T>(inputs: &[Named<T>], plan: &Plan) -> Option<usize> {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= inputs@.len(),
            forall|i: int| 0 <= i < at ==> usable(#[trigger] inputs@[i], *plan),
        decreases inputs@.len() - at,
    ))]
    while at < inputs.len() {
        let input = &inputs[at];
        let stands = match &input.life {
            Some(life) => {
                let removed = match &life.removed { Some(removed) => Some(removed.0), None => None };
                covers_cut(life.admitted.0, removed, plan.base.0) && covers_cut(life.admitted.0, removed, plan.at.0)
            }
            None => false,
        };
        if input.again || !input_available(input.live, stands) { return Some(at); }
        at += 1;
    }
    None
}

/// The first file that is no new one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => at < outputs@.len() && !fresh(outputs@[at as int]),
    None => forall|i: int| 0 <= i < outputs@.len() ==> fresh(#[trigger] outputs@[i]),
}))]
fn first_known<T>(outputs: &[Named<T>]) -> Option<usize> {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= outputs@.len(), forall|i: int| 0 <= i < at ==> fresh(#[trigger] outputs@[i]),
        decreases outputs@.len() - at,
    ))]
    while at < outputs.len() {
        if outputs[at].life.is_some() || outputs[at].again { return Some(at); }
        at += 1;
    }
    None
}

/// The first file that the cold manifest of the record does not describe as it is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => at < inputs@.len() && !inputs@[at as int].held,
    None => forall|i: int| 0 <= i < inputs@.len() ==> (#[trigger] inputs@[i]).held,
}))]
fn first_unheld<T>(inputs: &[Named<T>]) -> Option<usize> {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= inputs@.len(), forall|i: int| 0 <= i < at ==> (#[trigger] inputs@[i]).held,
        decreases inputs@.len() - at,
    ))]
    while at < inputs.len() {
        if !inputs[at].held { return Some(at); }
        at += 1;
    }
    None
}

/// Whether the catalog holds the outcome of the record already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == folded(inputs@, outputs@)))]
fn is_folded<T>(inputs: &[Named<T>], outputs: &[Named<T>]) -> bool {
    if outputs.len() == 0 { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= outputs@.len(), forall|i: int| 0 <= i < at ==> (#[trigger] outputs@[i]).life is Some,
        decreases outputs@.len() - at,
    ))]
    while at < outputs.len() {
        if outputs[at].life.is_none() { return false; }
        at += 1;
    }
    let mut read: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= inputs@.len(), outputs@.len() > 0,
            forall|i: int| 0 <= i < outputs@.len() ==> (#[trigger] outputs@[i]).life is Some,
            forall|i: int| 0 <= i < read ==> taken(#[trigger] inputs@[i]),
        decreases inputs@.len() - read,
    ))]
    while read < inputs.len() {
        let gone = match &inputs[read].life { Some(life) => life.removed.is_some(), None => false };
        if !gone { return false; }
        read += 1;
    }
    true
}

/// Whether the erase that the record says it masked is one that it can have masked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == true_witness(*table, *plan)))]
fn is_true_witness(table: &Table, plan: &Plan) -> bool {
    match (plan.witness, table.last_erase) {
        (None, _) => true,
        (Some(witness), Some(erase)) => witness.0 < plan.at.0 && witness.0 <= erase.0,
        (Some(_), None) => false,
    }
}

/// How the table's latest erase stands to a record that read files admitted at `admitted`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is FollowsPlan <==> !follows_erases(*table, *plan),
    out is Masked ==> forall|i: int| 0 <= i < admitted@.len() ==> clean(*table, *plan, #[trigger] admitted@[i] as nat),
    out matches EraseStanding::Taints(at) ==> at < admitted@.len() && !clean(*table, *plan, admitted@[at as int] as nat),
))]
fn standing(table: &Table, plan: &Plan, admitted: &[u64]) -> EraseStanding {
    match &table.last_erase {
        Some(erase) => {
            let witness = match &plan.witness { Some(witness) => Some(witness.0), None => None };
            #[cfg(verus_keep_ghost)]
            proof! { assert(named(witness) == number(plan.witness)); }
            erase_standing(plan.base.0, erase.0, plan.at.0, witness, admitted)
        }
        None => EraseStanding::Masked,
    }
}

/// When each file was admitted. One without a lifetime counts as admitted before every erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == inputs@.len(),
    forall|i: int| #![trigger inputs@[i]] #![trigger out@[i]] 0 <= i < inputs@.len() ==> out@[i] == admitted_of(inputs@[i]),
))]
fn admissions<T>(inputs: &[Named<T>]) -> Vec<u64> {
    let mut out: Vec<u64> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= inputs@.len(), out@.len() == at,
            forall|i: int| #![trigger inputs@[i]] #![trigger out@[i]] 0 <= i < at ==> out@[i] == admitted_of(inputs@[i]),
        decreases inputs@.len() - at,
    ))]
    while at < inputs.len() {
        let admitted = match &inputs[at].life { Some(life) => life.admitted.0, None => 0 };
        out.push(admitted);
        at += 1;
    }
    out
}

/// The answer to a publication that takes files, writes files, or both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Applied <==> admissible(*table, *plan, *claim, inputs@, outputs@),
    out is AlreadyApplied <==> !table.retired && folded(inputs@, outputs@),
    at_fault(*table, *plan, inputs@, outputs@, out),
))]
pub fn judge_files<T: Copy>(table: &Table, plan: &Plan, claim: &Claim<T>, inputs: &[Named<T>], outputs: &[Named<T>]) -> Verdict<T> {
    if table.retired { return Verdict::Retired; }
    if is_folded(inputs, outputs) {
        #[cfg(verus_keep_ghost)]
        proof! { assert(!fresh(outputs@[0])); }
        return Verdict::AlreadyApplied;
    }
    if inputs.len() == 0 && claim.tail.is_none() { return Verdict::Empty; }
    if plan.at.0 <= plan.base.0 { return Verdict::NotAfterPlan; }
    if let Some(at) = first_unusable(inputs, plan) { return Verdict::InputNotLive(inputs[at].name); }
    if let Some(at) = first_known(outputs) { return Verdict::OutputNotFresh(outputs[at].name); }
    if let Some(tail) = &claim.tail {
        if !attaches_tail(table.flushed.0, tail.0.0, tail.1.0, plan.at.0) { return Verdict::TailMismatch; }
    }
    if !is_true_witness(table, plan) { return Verdict::FalseWitness; }
    let admitted = admissions(inputs);
    match standing(table, plan, admitted.as_slice()) {
        EraseStanding::Masked => {}
        EraseStanding::FollowsPlan => return Verdict::ErasedSincePlan,
        EraseStanding::Taints(at) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(admitted@[at as int] == admitted_of(inputs@[at as int])); }
            return Verdict::Tainted(inputs[at].name);
        }
    }
    if let Some(frontier) = &claim.cold {
        if frontier.0 >= plan.at.0 { return Verdict::NotAfterPlan; }
        if let Some(at) = first_unheld(inputs) { return Verdict::WrongHeldEvidence(inputs[at].name); }
    }
    if let Some(bound) = &claim.closes {
        if !can_close_below(bound.0, table.floor.0, table.flushed.0) { return Verdict::MarkerAboveFloor; }
        if let Some(name) = &claim.open_below { return Verdict::OpenBelow(*name); }
    }
    if claim.complete && table.forgotten.0 > plan.base.0 { return Verdict::PlanForgotten; }
    if claim.prunes {
        if let Some(name) = &claim.left { return Verdict::Unread(*name); }
    }
    Verdict::Applied
}

/// The answer to a publication that adds derived files to live files, drops some (`drops`), or both. `reused` is a new
/// file whose name the catalog knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Applied <==> extends(*table, *plan, tries@, drops, reused),
    out is AlreadyApplied <==> !table.retired && all_live(tries@) && !adds(tries@) && !drops,
    out matches Verdict::InputNotLive(name) ==>
        exists|i: int| 0 <= i < tries@.len() && (#[trigger] tries@[i]).name == name && !tries@[i].live,
    out matches Verdict::Tainted(name) ==> exists|i: int| 0 <= i < tries@.len() && (#[trigger] tries@[i]).name == name
        && tries@[i].adds && !clean(*table, *plan, tries@[i].admitted.0 as nat),
))]
pub fn judge_derived<T: Copy>(table: &Table, plan: &Plan, tries: &[Extended<T>], drops: bool, reused: Option<T>) -> Verdict<T> {
    if table.retired { return Verdict::Retired; }
    let mut admitted: Vec<u64> = Vec::new();
    let mut new = false;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= tries@.len(), admitted@.len() == at, !table.retired,
            forall|i: int| 0 <= i < at ==> (#[trigger] tries@[i]).live,
            new ==> adds(tries@),
            !new ==> forall|i: int| 0 <= i < at ==> !(#[trigger] tries@[i]).adds,
            forall|i: int| #![trigger tries@[i]] #![trigger admitted@[i]] 0 <= i < at
                ==> admitted@[i] == if tries@[i].adds { tries@[i].admitted.0 } else { u64::MAX },
        decreases tries@.len() - at,
    ))]
    while at < tries.len() {
        let trie = &tries[at];
        if !trie.live { return Verdict::InputNotLive(trie.name); }
        // No erase stands against a file to which the record adds nothing.
        if trie.adds { new = true; }
        admitted.push(if trie.adds { trie.admitted.0 } else { u64::MAX });
        at += 1;
    }
    if !new && !drops { return Verdict::AlreadyApplied; }
    if plan.at.0 <= plan.base.0 { return Verdict::NotAfterPlan; }
    if !is_true_witness(table, plan) { return Verdict::FalseWitness; }
    if new {
        match standing(table, plan, admitted.as_slice()) {
            EraseStanding::Masked => {}
            EraseStanding::FollowsPlan => return Verdict::ErasedSincePlan,
            EraseStanding::Taints(at) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(tries@[at as int].adds); }
                return Verdict::Tainted(tries[at].name);
            }
        }
    }
    match reused {
        Some(name) => Verdict::OutputNotFresh(name),
        None => Verdict::Applied,
    }
}

/// The answer to a publication that replaces a cold manifest by its successor, planned at a root that covers `frontier`.
/// Whether the archive holds the manifest is the ordering head's to say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Applied <==> succeeds(*table, *plan, frontier, settled, settles),
    out is Applied || out is Retired || out is NotAfterPlan || out is ErasedSincePlan,
))]
pub fn judge_successor<T>(table: &Table, plan: &Plan, frontier: Version, settled: Version, settles: Option<Version>) -> Verdict<T> {
    if table.retired { return Verdict::Retired; }
    if plan.at.0 <= plan.base.0 || frontier.0 >= plan.at.0 { return Verdict::NotAfterPlan; }
    match (table.last_erase, settles) {
        (None, None) => Verdict::Applied,
        (None, Some(_)) => Verdict::NotAfterPlan,
        (Some(erase), settles) => {
            let none: Vec<u64> = Vec::new();
            let follows = match erase_standing(plan.base.0, erase.0, plan.at.0, None, none.as_slice()) {
                EraseStanding::FollowsPlan => true,
                EraseStanding::Masked | EraseStanding::Taints(_) => false,
            };
            let reaches = match settles {
                Some(through) => through.0 == erase.0 && settled.0 < erase.0,
                None => erase.0 <= settled.0,
            };
            if follows || !reaches { Verdict::ErasedSincePlan } else { Verdict::Applied }
        }
    }
}

/// The lowest version of a row that the outputs of a record at `at` may hold: the lowest of the files it read, which start at
/// `firsts`, and of the versions above `tail` that it flushed, but none below `dropped`, where every row was left out. A
/// file that still claimed the versions below it would be rewritten for ever.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|i: int| 0 <= i < firsts@.len() ==> out.0 <= (#[trigger] firsts@[i]).0 || dropped == Some(out),
    tail is Some ==> out.0 <= (tail->0).0 + 1 || dropped == Some(out),
    dropped is Some ==> (dropped->0).0 <= out.0,
    dropped == Some(out) || (tail is Some && out.0 >= (tail->0).0) || (exists|i: int| 0 <= i < firsts@.len() && #[trigger] firsts@[i] == out)
        || (tail is None && firsts@.len() == 0 && out == at),
))]
pub fn first_version(firsts: &[Version], tail: Option<Version>, at: Version, dropped: Option<Version>) -> Version {
    let mut first: Option<Version> = match tail { Some(lower) => Some(lower.next_or_last()), None => None };
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= firsts@.len(),
            first is None <==> tail is None && next == 0,
            forall|i: int| 0 <= i < next ==> first is Some && (first->0).0 <= (#[trigger] firsts@[i]).0,
            tail is Some ==> (first->0).0 <= (tail->0).0 + 1,
            first is Some ==> (tail is Some && (first->0).0 >= (tail->0).0)
                || (exists|i: int| 0 <= i < next && #[trigger] firsts@[i] == first->0),
        decreases firsts@.len() - next,
    ))]
    while next < firsts.len() {
        let own = firsts[next];
        let lower = match &first { Some(least) => own.0 < least.0, None => true };
        if lower { first = Some(own); }
        next += 1;
    }
    let first = match first { Some(least) => least, None => at };
    match dropped {
        Some(below) => if below.0 > first.0 { below } else { first },
        None => first,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn table(last_erase: Option<u64>) -> Table {
        Table { retired: false, flushed: Version(5), last_erase: last_erase.map(Version), floor: Version(0), forgotten: Version(0) }
    }

    fn plan(at: u64, base: u64) -> Plan { Plan { at: Version(at), base: Version(base), witness: None } }

    #[test]
    fn a_file_is_taken_once_by_one_record() {
        let claim = Claim { tail: None, closes: None, open_below: None, complete: false, cold: None, prunes: false, left: None };
        let file = Named {
            name: 1, live: true, life: Some(Lifetime { admitted: Version(3), removed: None }), again: false, held: false,
        };
        let new = Named { name: 2, live: false, life: None, ..file };
        assert_eq!(judge_files(&table(None), &plan(9, 6), &claim, &[file], &[new]), Verdict::Applied);
        assert_eq!(judge_files(&table(None), &plan(9, 6), &claim, &[file, Named { again: true, ..file }], &[new]), Verdict::InputNotLive(1));
    }

    #[test]
    fn a_cold_erase_settlement_applies_only_through_the_latest_erase_over_a_lagging_manifest() {
        let settles = |last: Option<u64>, settled, through| {
            judge_successor::<u8>(&table(last), &plan(12, 10), Version(10), Version(settled), Some(Version(through)))
        };
        assert_eq!(settles(Some(9), 4, 9), Verdict::Applied);
        assert_eq!(settles(Some(9), 4, 6), Verdict::ErasedSincePlan);
        assert_eq!(settles(Some(9), 9, 9), Verdict::ErasedSincePlan);
        assert_eq!(settles(None, 0, 9), Verdict::NotAfterPlan);
    }

    #[test]
    fn a_cold_sections_successor_applies_only_over_a_settled_manifest() {
        let adds = |last: Option<u64>, settled| {
            judge_successor::<u8>(&table(last), &plan(12, 10), Version(10), Version(settled), None)
        };
        assert_eq!(adds(Some(9), 4), Verdict::ErasedSincePlan);
        assert_eq!(adds(Some(9), 9), Verdict::Applied);
        assert_eq!(adds(None, 0), Verdict::Applied);
    }
}
