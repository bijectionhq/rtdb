//! One item that fails ends no walk for the items behind it.

use super::walk::Walk;
use vstd::prelude::*;

verus! {

spec fn named<T, R>(list: Seq<(T, R)>, item: T) -> bool {
    exists|i: int| 0 <= i < list.len() && (#[trigger] list[i]).0 == item
}

proof fn a_name_stays<T, R>(list: Seq<(T, R)>, one: (T, R), item: T)
    ensures named(list.push(one), one.0), named(list, item) ==> named(list.push(one), item),
{
    assert(list.push(one)[list.len() as int] == one);
    if named(list, item) {
        let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i]).0 == item;
        assert(list.push(one)[i] == list[i]);
    }
}

/// TABLE-WALK-1: whichever items fail, the walk that does what [`Walk::next`] says until it says nothing has worked on every
/// item, and each is named with those that failed or with those that did not.
fn every_item_has_its_answer(items: Vec<u32>, fails: &[bool]) -> (out: Walk<u32, (), ()>)
    requires fails@.len() == items@.len(),
    ensures
        out.done@.len() + out.failed@.len() == items@.len(),
        forall|i: int| 0 <= i < items@.len() && #[trigger] fails@[i] ==> named(out.failed@, items@[i]),
        forall|i: int| 0 <= i < items@.len() && !(#[trigger] fails@[i]) ==> named(out.done@, items@[i]),
{
    let ghost all = items@;
    let mut walk: Walk<u32, (), ()> = Walk::over(items);
    loop
        invariant
            walk.whole(), walk.items@ == all, fails@.len() == all.len(),
            forall|i: int| 0 <= i < walk.at && #[trigger] fails@[i] ==> named(walk.failed@, all[i]),
            forall|i: int| 0 <= i < walk.at && !(#[trigger] fails@[i]) ==> named(walk.done@, all[i]),
        decreases all.len() - walk.at,
    {
        match walk.next() {
            None => return walk,
            Some(item) => {
                let ghost before = walk;
                let failed = fails[walk.at];
                walk.take(if failed { Err(()) } else { Ok(()) });
                proof {
                    assert forall|i: int| 0 <= i < walk.at && #[trigger] fails@[i] implies named(walk.failed@, all[i]) by {
                        if failed { a_name_stays(before.failed@, (item, ()), all[i]); }
                    }
                    assert forall|i: int| 0 <= i < walk.at && !(#[trigger] fails@[i]) implies named(walk.done@, all[i]) by {
                        if !failed { a_name_stays(before.done@, (item, ()), all[i]); }
                    }
                }
            }
        }
    }
}

/// TABLE-WALK-2: the item behind one that failed is worked on next.
fn a_failure_goes_on(first: u32, second: u32) -> (out: Option<u32>)
    ensures out == Some(second),
{
    let mut items = Vec::new();
    items.push(first);
    items.push(second);
    let mut walk: Walk<u32, (), ()> = Walk::over(items);
    walk.take(Err(()));
    walk.next()
}

}
