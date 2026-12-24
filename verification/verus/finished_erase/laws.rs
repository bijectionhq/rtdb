use crate::finished::{all_settled, is_discharged, needs_claims, puncture_left, reached, settled_through, through, Evidence, Listed, Member, PunctureLeft, Through};
use vstd::prelude::*;

verus! {

/// Each erase of the log through `at` settled. No erase stands at zero.
pub open spec fn finished_through(log: Seq<u64>, receipts: spec_fn(u64) -> bool, at: u64) -> bool {
    forall|k: int| 0 <= k < log.len() && 0 < (#[trigger] log[k]) <= at ==> receipts(log[k])
}

/// Each erase of the log above `known` and through `asked` is listed.
pub open spec fn lists(log: Seq<u64>, listed: Seq<Listed>, known: u64, asked: u64) -> bool {
    forall|k: int| 0 <= k < log.len() && known < (#[trigger] log[k]) <= asked
        ==> exists|i: int| 0 <= i < listed.len() && (#[trigger] listed[i]).at == log[k]
}

/// An erase is listed without a deadline only if its receipt is published.
pub open spec fn read_from(listed: Seq<Listed>, receipts: spec_fn(u64) -> bool) -> bool {
    forall|i: int| 0 <= i < listed.len() && (#[trigger] listed[i]).owes is None ==> receipts(listed[i].at)
}

pub proof fn nothing_is_unsettled_below(
    log: Seq<u64>, receipts: spec_fn(u64) -> bool, listed: Seq<Listed>, known: u64, asked: u64, at: u64,
)
    requires
        finished_through(log, receipts, known),
        lists(log, listed, known, asked),
        read_from(listed, receipts),
        at <= asked,
        settled_through(listed, at),
    ensures finished_through(log, receipts, at),
{
    assert forall|k: int| 0 <= k < log.len() && 0 < (#[trigger] log[k]) <= at implies receipts(log[k]) by {
        if known < log[k] {
            let i = choose|i: int| 0 <= i < listed.len() && (#[trigger] listed[i]).at == log[k];
            assert(listed[i].owes is None);
        }
    }
}

/// The position that a node remembers has no unsettled erase of the log at or below it. A ledger lists each erase through its
/// mark (Verus `erase_mark`), so the premise holds where the mark reached `asked`, and the answer claims nothing elsewhere.
fn what_is_remembered_settled(
    asked: u64, mark: Option<u64>, listed: &[Listed], known: u64, Ghost(log): Ghost<Seq<u64>>, Ghost(receipts): Ghost<spec_fn(u64) -> bool>,
) -> (out: Option<u64>)
    requires
        finished_through(log, receipts, known),
        reached(mark, asked) ==> lists(log, listed@, known, asked),
        read_from(listed@, receipts),
    ensures out is Some ==> finished_through(log, receipts, out->0),
{
    match through(asked, mark, listed) {
        Through::Settled => {
            proof {
                assert(all_settled(listed@, listed@.len() as int));
                nothing_is_unsettled_below(log, receipts, listed@, known, asked, asked);
            }
            Some(asked)
        }
        Through::Owed { settled, .. } => {
            proof { nothing_is_unsettled_below(log, receipts, listed@, known, asked, settled); }
            Some(settled)
        }
        Through::NotEntered => None,
    }
}

/// An erase of the log that is owed and through `asked` is never answered as settled, and is due no earlier than the answer.
fn an_owed_erase_is_answered(
    asked: u64, mark: Option<u64>, listed: &[Listed], Ghost(i): Ghost<int>, Ghost(due): Ghost<i64>,
) -> (out: Through)
    requires 0 <= i < listed@.len(), listed@[i].owes == Some(due),
    ensures match out { Through::Settled => false, Through::Owed { due: first, .. } => first <= due, Through::NotEntered => true },
{
    let out = through(asked, mark, listed);
    assert(listed@[i].owes is Some);
    out
}

/// What each kind of evidence shows of member `i`: `files` is that its files hold no erased row, `staged` that nothing it staged
/// does. Coverage shows the second of the issuer alone, whose own erase clears its staging, and only an erase that closes units
/// leaves rows staged elsewhere.
pub open spec fn shows(members: Seq<Member>, claims: bool, files: spec_fn(int) -> bool, staged: spec_fn(int) -> bool) -> bool {
    forall|i: int| 0 <= i < members.len() ==> match (#[trigger] members[i]).evidence {
        None => true,
        Some(Evidence::Covered) => files(i) && (members[i].issuer || !claims ==> staged(i)),
        Some(Evidence::Claimed) => files(i) && staged(i),
        Some(Evidence::Disposed) => files(i) && staged(i),
    }
}

/// A receipt says of every database of the scope that neither a file nor its staging holds an erased row.
fn a_receipt_waits_for_every_database(
    units: usize, resolves: usize, members: &[Member], Ghost(files): Ghost<spec_fn(int) -> bool>, Ghost(staged): Ghost<spec_fn(int) -> bool>,
) -> (out: bool)
    requires shows(members@, units > 0 && resolves == 0, files, staged),
    ensures
        out ==> forall|i: int| 0 <= i < members@.len() ==> #[trigger] files(i),
        out ==> forall|i: int| 0 <= i < members@.len() ==> #[trigger] staged(i),
        members@.len() == 0 ==> !out,
{
    let claims = needs_claims(units, resolves);
    let out = is_discharged(claims, members);
    proof {
        if out {
            assert forall|i: int| 0 <= i < members@.len() implies #[trigger] files(i) by {
                assert(crate::finished::is_done(claims, members@[i]));
            }
            assert forall|i: int| 0 <= i < members@.len() implies #[trigger] staged(i) by {
                assert(crate::finished::is_done(claims, members@[i]));
            }
        }
    }
    out
}

/// One pass of an erase. It records its intent before it sends, and its work once it knows what landed.
pub struct Pass {
    pub intended: bool,
    pub punctured: bool,
    pub work: Option<u64>,
}

pub open spec fn sends_in_order(passes: Seq<Pass>) -> bool {
    forall|i: int| 0 <= i < passes.len() && (#[trigger] passes[i]).punctured
        ==> passes[i].intended && (passes[i].work matches Some(count) ==> count > 0)
}

/// `swept` counts the recorded work, and `unfinished` says that some intent has none.
pub open spec fn read_of(passes: Seq<Pass>, swept: u64, unfinished: bool) -> bool {
    &&& swept == 0 ==> forall|i: int| 0 <= i < passes.len() ==> ((#[trigger] passes[i]).work matches Some(count) ==> count == 0)
    &&& !unfinished ==> forall|i: int| 0 <= i < passes.len() && (#[trigger] passes[i]).intended ==> passes[i].work is Some
}

/// A writer adds a record to its log for each marker that has none.
pub open spec fn writer_logs(marked: bool, carried: bool) -> bool { marked && !carried }

/// If any pass punctured, the log carries its record, or its writer will add one: also where that pass stopped at once after
/// its puncture, and where the marker was lost. The marker that is missing is written on this answer.
fn no_puncture_is_forgotten(
    marked: bool, swept: u64, unfinished: bool, carried: bool, Ghost(passes): Ghost<Seq<Pass>>, Ghost(i): Ghost<int>,
) -> (out: PunctureLeft)
    requires
        sends_in_order(passes),
        read_of(passes, swept, unfinished),
        0 <= i < passes.len(),
        passes[i].punctured,
    ensures
        out is Nothing ==> carried,
        carried || writer_logs(marked || out is MarkerAndRecord, carried),
{
    proof {
        assert(passes[i].intended);
        assert(swept > 0 || unfinished);
    }
    puncture_left(marked, swept, unfinished, carried)
}

}
