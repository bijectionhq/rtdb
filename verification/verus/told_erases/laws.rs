//! Laws of the list of erases that a held read is given.

use super::told::{is_closed_above, Above, Span};
use vstd::prelude::*;

verus! {

/// The entries and the closed prefix account for every erase of `erases`. The entries stand in order and do not overlap,
/// and a single one is one erase.
pub(crate) open spec fn accounts(line: Seq<Span>, closed: Option<u64>, erases: Set<u64>) -> bool {
    &&& forall|i: int| 0 <= i < line.len() ==> (#[trigger] line[i]).start <= line[i].through
            && (line[i].single ==> line[i].start == line[i].through)
            && (closed matches Some(closed) ==> closed < line[i].start)
    &&& forall|i: int, j: int| 0 <= i < j < line.len() ==> (#[trigger] line[i]).through < (#[trigger] line[j]).start
    &&& forall|erase: u64| #[trigger] erases.contains(erase) ==> (closed matches Some(closed) && erase <= closed)
            || exists|i: int| 0 <= i < line.len() && (#[trigger] line[i]).start <= erase <= line[i].through
}

/// TOLD-ERASES-1: a reader is given every erase above its position, or no list.
fn a_list_holds_every_erase_above(
    line: &Vec<Span>, closed: Option<u64>, position: u64, Ghost(erases): Ghost<Set<u64>>,
) -> (out: Option<Vec<u64>>)
    requires accounts(line@, closed, erases),
    ensures out matches Some(told) ==>
        forall|erase: u64| #[trigger] erases.contains(erase) && position < erase ==> told@.contains(erase),
{
    if is_closed_above(closed, position) { return None; }
    let mut told: Vec<u64> = Vec::new();
    let mut i: usize = 0;
    while i < line.len()
        invariant
            i <= line@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] line@[j]).through <= position
                || (line@[j].single && told@.contains(line@[j].start)),
        decreases line@.len() - i,
    {
        let ghost before = told@;
        match line[i].above(position) {
            Above::Nothing => {}
            Above::One(erase) => {
                told.push(erase);
                proof {
                    assert(told@[before.len() as int] == line@[i as int].start);
                    assert forall|erase: u64| before.contains(erase) implies told@.contains(erase) by {
                        let at = choose|at: int| 0 <= at < before.len() && before[at] == erase;
                        assert(told@[at] == erase);
                    }
                }
            }
            Above::Unnamed => { return None; }
        }
        i += 1;
    }
    proof {
        assert forall|erase: u64| #[trigger] erases.contains(erase) && position < erase implies told@.contains(erase) by {
            let i = choose|i: int| 0 <= i < line@.len() && (#[trigger] line@[i]).start <= erase <= line@[i].through;
            assert(position < line@[i].through);
        }
    }
    Some(told)
}

/// TOLD-ERASES-2: of the entries that start below the position only the last can reach above it, so a reader looks at no
/// earlier one.
proof fn an_entry_before_the_last_one_below_is_behind(
    line: Seq<Span>, closed: Option<u64>, erases: Set<u64>, position: u64, earlier: int, last: int,
)
    requires accounts(line, closed, erases), 0 <= earlier < last < line.len(), line[last].start < position,
    ensures line[earlier].through <= position,
{
}

/// TOLD-ERASES-3: a new erase that gets its own entry, or joins the newest one, leaves every erase accounted for, and so
/// does an oldest entry that closes.
proof fn each_step_of_the_record_accounts_for_every_erase(line: Seq<Span>, closed: Option<u64>, erases: Set<u64>, erase: u64)
    requires
        accounts(line, closed, erases),
        line.len() > 0 ==> line.last().through < erase,
        closed matches Some(closed) ==> closed < erase,
    ensures
        accounts(line.push(Span { start: erase, through: erase, single: true }), closed, erases.insert(erase)),
        line.len() > 0 ==> accounts(
            line.update(line.len() - 1, Span { start: line.last().start, through: erase, single: false }),
            closed, erases.insert(erase),
        ),
        line.len() > 0 ==> accounts(line.skip(1), Some(line[0].through), erases),
{
    let own = line.push(Span { start: erase, through: erase, single: true });
    assert(own[line.len() as int].start == erase);
    assert forall|at: u64| #[trigger] erases.insert(erase).contains(at) implies
        (closed matches Some(closed) && at <= closed)
            || exists|i: int| 0 <= i < own.len() && (#[trigger] own[i]).start <= at <= own[i].through by {
        if at != erase && !(closed matches Some(closed) && at <= closed) {
            assert(erases.contains(at));
            let i = choose|i: int| 0 <= i < line.len() && (#[trigger] line[i]).start <= at <= line[i].through;
            assert(own[i] == line[i]);
        }
    }
    if line.len() > 0 {
        let newest = line.len() - 1;
        let joined = line.update(newest, Span { start: line.last().start, through: erase, single: false });
        assert(joined[newest].through == erase && line[newest].start <= line[newest].through);
        assert forall|at: u64| #[trigger] erases.insert(erase).contains(at) implies
            (closed matches Some(closed) && at <= closed)
                || exists|i: int| 0 <= i < joined.len() && (#[trigger] joined[i]).start <= at <= joined[i].through by {
            if at != erase && !(closed matches Some(closed) && at <= closed) {
                assert(erases.contains(at));
                let i = choose|i: int| 0 <= i < line.len() && (#[trigger] line[i]).start <= at <= line[i].through;
                assert(joined[i].start <= at <= joined[i].through);
            }
        }
        let rest = line.skip(1);
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] == line[i + 1] by {}
        assert forall|at: u64| #[trigger] erases.contains(at) implies at <= line[0].through
            || exists|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).start <= at <= rest[i].through by {
            assert(line[0].start <= line[0].through);
            if !(closed matches Some(closed) && at <= closed) {
                let i = choose|i: int| 0 <= i < line.len() && (#[trigger] line[i]).start <= at <= line[i].through;
                if i > 0 { assert(rest[i - 1] == line[i]); }
            }
        }
    }
}

}
