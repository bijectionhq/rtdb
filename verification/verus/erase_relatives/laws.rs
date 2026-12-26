//! Two answers on which the disposal of an issuer ends its erases, and why neither is ever taken back.
//!
//! **A retired erase stays retired.** The head of the journal is the only record that says so. It moves by a swap of what was read, and
//! only up ([`advances`]). This needs none of the four conditions behind which retirement is switched off (`OPEN_CONDITIONS`). What a
//! retired erase means needs the first of them: its receipt is settled, so no file of a relative holds its rows any more.
//! The other three are about readers of old evidence and about images, and nothing here rests on them.
//!
//! **No relative joins once none is left.** [`Door`] is the register of a database from which relatives are born, and what became of each
//! attempt to bear one: the issuer itself, whose disposal closed the register, or a lost database that the issuer continues, whose
//! head has ended. An attempt opens its edge, then judges the parent again, and only then links. An edge goes only once the birth
//! is settled. So a look that finds no child and no edge has missed nobody, and nobody passes the judgement after it.
//! A child leaves only once nothing is linked to it (area `lineage_membership`), so no descendant of one is left either.
//!
//! Read and not proved: that these steps run in this order in `prepare_fork` and `Seats::birth` (shell `suspension`,
//! `RTDB.Cell.ForkList`), that a birth in one step refuses an ended parent as [`parent_answer`] does (`fork_root` judges it by a test of
//! its own, shell `suspension`), that an end is for good, and that the successor of a loss writes nothing before the end of the lost
//! database stands: the end is sealed only while the successor's head is still that of its birth (`Seats::judge_loss`).

use crate::beside_loss::has_other_reader;
use crate::fork_admission::{ParentAnswer, ParentHead, parent_answer};
use crate::head_step::{Lookup, advances, is_retired, locate, reached, router_evidence_matches, settled_mask_admitted};
use crate::membership::{Bearing, Fate, Membership, refused};
use crate::record::Retirement;
use crate::window::following;
use vstd::prelude::*;

verus! {

// A retired erase.

/// Admission cannot discard a required router line, accept a spurious one or substitute another receipt.
fn retirement_preserves_router_evidence(
    issuer: bool, position: bool, settled: bool, covers: bool, models: bool, line: bool, exact: bool, digest: bool,
) {
    let routers = router_evidence_matches(models, line, exact);
    if settled_mask_admitted(issuer, position, settled, covers, routers, digest) {
        assert(models == line);
        assert(models ==> exact);
        assert(issuer && position && settled && covers && digest);
    }
}

/// A retired basis stays refused when its exact evidence moves off the head.
fn a_new_head_cannot_answer_for_an_older_record(old: Retirement, next: Retirement) {
    let first = locate(Some(old), old.through);
    assert(first == Lookup::Head(old));
    if advances(Some(old), next) {
        let blocked = reached(Some(next), old.through);
        let source = locate(Some(next), old.through);
        assert(blocked && source == Lookup::Earlier(old.through));
    }
}

/// Whatever is published after it, a retired erase stays so.
fn a_retired_erase_stays_retired(head: Option<Retirement>, next: Retirement, position: u64)
    requires is_retired(head, position),
{
    if advances(head, next) {
        let still = reached(Some(next), position);
        assert(still);
    }
}

/// The next entry in order always moves the head, and is retired by that.
fn the_next_entry_retires(head: Option<Retirement>, position: u64, number: u64, digest: [u8; 32]) {
    let last = match head {
        Some(record) => Some((record.through, record.entries)),
        None => None,
    };
    if let Some((floor, entries)) = following(last, position, number) {
        let next = Retirement { through: position, floor, digest, entries };
        let moves = advances(head, next);
        let retired = reached(Some(next), position);
        assert(moves && retired);
    }
}

// The relatives.

/// A database from which relatives are born. A number stands for one child id. The successor that the end of a lost database names is none
/// of them. A second declaration of the loss can link a rival to it before that end. The rival counts as a child, or its edge does, and
/// after the end its birth is refused (`loss_successor_root`, shell `suspension`).
pub ghost struct Door {
    /// Its head ended for good, and it keeps no cut for a fork.
    pub ended: bool,
    /// Its register takes no new edge.
    pub closed: bool,
    /// An attempt opened an edge for the child at some time.
    pub began: spec_fn(nat) -> bool,
    pub edge: spec_fn(nat) -> bool,
    /// An attempt judged the parent after its edge stood, and was let through.
    pub passed: spec_fn(nat) -> bool,
    /// The child is linked and has not ended.
    pub child: spec_fn(nat) -> bool,
    /// No attempt bears the child of this parent any more.
    pub over: spec_fn(nat) -> bool,
}

pub open spec fn put(all: spec_fn(nat) -> bool, n: nat, one: bool) -> spec_fn(nat) -> bool {
    |m: nat| if m == n { one } else { all(m) }
}

pub open spec fn edge_opened(w: Door, n: nat) -> Door { Door { began: put(w.began, n, true), edge: put(w.edge, n, true), ..w } }

pub open spec fn edge_dropped(w: Door, n: nat) -> Door { Door { edge: put(w.edge, n, false), ..w } }

pub open spec fn let_through(w: Door, n: nat) -> Door { Door { passed: put(w.passed, n, true), ..w } }

pub open spec fn linked(w: Door, n: nat) -> Door { Door { child: put(w.child, n, true), ..w } }

pub open spec fn birth_refused(w: Door, n: nat) -> Door { Door { over: put(w.over, n, true), ..w } }

pub open spec fn child_left(w: Door, n: nat) -> Door {
    Door { child: put(w.child, n, false), over: put(w.over, n, true), ..w }
}

/// Every attempt that began is still seen in the register, unless nothing comes of it any more.
pub open spec fn sound(w: Door) -> bool {
    &&& forall|n: nat| #[trigger] (w.began)(n) ==> (w.edge)(n) || (w.child)(n) || (w.over)(n)
    &&& forall|n: nat| #[trigger] (w.passed)(n) ==> (w.began)(n)
    &&& forall|n: nat| #[trigger] (w.child)(n) ==> (w.began)(n)
}

/// No relative is left, and no attempt can still make one.
pub open spec fn nobody(w: Door) -> bool {
    &&& w.ended || w.closed
    &&& forall|n: nat| !(#[trigger] (w.child)(n))
    &&& forall|n: nat| #[trigger] (w.passed)(n) ==> (w.over)(n)
    &&& w.ended || forall|n: nat| #[trigger] (w.began)(n) ==> (w.over)(n)
}

pub open spec fn keeps(w: Door, next: Door) -> bool {
    &&& sound(w) ==> sound(next)
    &&& nobody(w) ==> nobody(next)
}

proof fn a_database_without_an_attempt_is_sound(w: Door)
    requires forall|n: nat| !(#[trigger] (w.began)(n)) && !(#[trigger] (w.passed)(n)) && !(#[trigger] (w.child)(n)),
    ensures sound(w),
{
    assert forall|n: nat| #[trigger] (w.began)(n) implies (w.edge)(n) || (w.child)(n) || (w.over)(n) by {
        let _ = ((w.began)(n), (w.passed)(n), (w.child)(n));
    }
    assert forall|n: nat| #[trigger] (w.passed)(n) implies (w.began)(n) by {
        let _ = ((w.began)(n), (w.passed)(n), (w.child)(n));
    }
    assert forall|n: nat| #[trigger] (w.child)(n) implies (w.began)(n) by {
        let _ = ((w.began)(n), (w.passed)(n), (w.child)(n));
    }
}

/// **A look at a lost database that finds nobody missed nobody.**
fn a_look_beside_a_loss_misses_nobody(Ghost(w): Ghost<Door>, children: u64, own: bool, editing: bool, edges: bool) -> (read: bool)
    requires
        sound(w),
        w.ended,
        children <= (if own { 1int } else { 0int }) && !editing ==> forall|n: nat| !(#[trigger] (w.child)(n)),
        !edges ==> forall|n: nat| !(#[trigger] (w.edge)(n)),
    ensures !read ==> nobody(w),
{
    has_other_reader(children, own, editing, edges)
}

/// The same for the issuer, whose own register the disposal closed.
fn a_closed_register_that_is_free_misses_nobody<P, E>(Ghost(w): Ghost<Door>, register: &Membership<P, E>) -> (free: bool)
    requires
        sound(w),
        w.closed,
        !register.spent,
        register.free() ==> forall|n: nat| !(#[trigger] (w.child)(n)) && !(#[trigger] (w.edge)(n)),
    ensures free ==> nobody(w),
{
    let free = register.closes();
    proof {
        if free {
            assert(register.free());
            assert forall|n: nat| !(#[trigger] (w.child)(n)) by {
                let _ = ((w.child)(n), (w.edge)(n));
            }
            assert forall|n: nat| #[trigger] (w.began)(n) implies (w.over)(n) by {
                let _ = ((w.child)(n), (w.edge)(n));
                assert(!(w.child)(n) && !(w.edge)(n));
            }
            assert forall|n: nat| #[trigger] (w.passed)(n) implies (w.over)(n) by {
                assert((w.began)(n));
                let _ = ((w.child)(n), (w.edge)(n));
                assert(!(w.child)(n) && !(w.edge)(n));
            }
        }
    }
    free
}

/// An attempt opens its edge, at any time.
fn an_edge_that_opens_keeps_it<P, E>(Ghost(w): Ghost<Door>, Ghost(n): Ghost<nat>, parent: &Membership<P, E>) -> (opens: bool)
    requires parent.closed == w.closed,
    ensures opens ==> keeps(w, edge_opened(w, n)),
{
    parent.opens()
}

/// **No attempt passes the judgement of a parent that ended.** It judges after its edge stands.
fn a_judgement_of_the_parent_keeps_it(Ghost(w): Ghost<Door>, Ghost(n): Ghost<nat>, head: ParentHead) -> (answer: ParentAnswer)
    requires
        (w.began)(n),
        w.ended ==> head == (ParentHead::Ended { moving: false, keeps_cut: false }),
    ensures answer is Forkable ==> keeps(w, let_through(w, n)),
{
    parent_answer(head)
}

/// An attempt that was let through links the child. `over` is what the child's own register says.
fn a_link_keeps_it<P, E>(
    Ghost(w): Ghost<Door>, Ghost(n): Ghost<nat>, child: Membership<P, E>, parent: P, same: bool,
) -> (links: bool)
    requires
        (w.passed)(n),
        (w.over)(n) ==> refused(child.spent, child.birth) || (child.born is Some && !same),
    ensures links ==> keeps(w, linked(w, n)),
{
    match child.bear(parent, same) {
        Bearing::Record(_) | Bearing::Recorded => true,
        Bearing::Other | Bearing::Spent => false,
    }
}

/// An edge goes only once its birth is settled.
fn an_edge_that_goes_keeps_it<P, E>(Ghost(w): Ghost<Door>, Ghost(n): Ghost<nat>, child: &Membership<P, E>, here: bool) -> (goes: bool)
    requires
        refused(child.spent, child.birth) ==> (w.over)(n),
        child.birth is Borne ==> (w.child)(n) || (w.over)(n),
        child.born is Some && !here ==> (w.over)(n),
    ensures goes ==> keeps(w, edge_dropped(w, n)),
{
    child.settles_edge(here)
}

/// A birth that is refused, a child that ends, and the end and the closing of the parent take nothing back.
proof fn an_end_keeps_it(w: Door, n: nat)
    ensures
        keeps(w, birth_refused(w, n)),
        keeps(w, child_left(w, n)),
        keeps(w, Door { ended: true, ..w }),
        keeps(w, Door { closed: true, ..w }),
{
}

}
