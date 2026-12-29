//! Gives each place of a read the value that was found for its item, where a read asks for each distinct item once.
//!
//! A value under the wrong place shows a row the history of another one, and a value that was given away before its last use
//! shows a row as empty.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::walks::did;
#[cfg(verus_keep_ghost)]
use super::distinct::{equates, run, runs};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `one` is the value found, or a copy of it.
#[verifier::prophetic]
pub(super) open spec fn stands_for<S, T, E, F: Fn(&mut S, &T) -> Result<T, E>>(copy: F, found: T, one: T) -> bool {
    one == found || exists|start: S, end: S| #[trigger] did(copy, start, &found, end, Ok::<T, E>(one))
}

}

/// The values of the places that `order` names, from its last place to its first. `found` has one value for each run of equal
/// items, as `distinct` lists them. Every place of a run but the last one served has a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        equates(same),
        forall|i: int| 0 <= i < order@.len() ==> (#[trigger] order@[i]) < items@.len(),
        forall|state: &mut S, value: &T| #[trigger] call_requires(copy, (state, value)),
        call_requires(miss, ()),
    ensures
        match out {
            Ok(out) => found@.len() == runs(items@, order@)
                && out@.len() == order@.len() && forall|k: int| 0 <= k < out@.len()
                ==> stands_for(copy, found@[run(items@, order@, order@.len() - 1 - k) as int], #[trigger] out@[k]),
            Err(_) => true,
        },
))]
pub(super) fn restored<I: Copy, T, E, S, Same, Copied, Miss>(
    items: &[I], order: &[usize], found: Vec<T>, same: Same, state: &mut S, copy: Copied, miss: Miss,
) -> Result<Vec<T>, E>
where Same: Fn(&I, &I) -> bool, Copied: Fn(&mut S, &T) -> Result<T, E>, Miss: Fn() -> E,
{
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = found@;
        let ghost fits = found@.len() == runs(items@, order@);
        let ghost last = order@.len() - 1;
    }
    let mut rest = found;
    let mut out: Vec<T> = Vec::new();
    let mut held: Option<T> = None;
    let mut at: usize = order.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            equates(same),
            last == order@.len() - 1,
            fits == (all.len() == runs(items@, order@)),
            forall|i: int| 0 <= i < order@.len() ==> (#[trigger] order@[i]) < items@.len(),
            forall|state: &mut S, value: &T| #[trigger] call_requires(copy, (state, value)),
            call_requires(miss, ()),
            at <= order@.len(),
            out@.len() == order@.len() - at,
            held.is_some() ==> at > 0,
            rest@.len() + (if held.is_some() { 1nat } else { 0nat }) + runs(items@, order@)
                == all.len() + (if at == 0 { 0nat } else { run(items@, order@, at - 1) + 1 }),
            rest@.len() <= all.len(),
            rest@ == all.take(rest@.len() as int),
            fits ==> match held {
                Some(value) => at > 0 && rest@.len() == run(items@, order@, at - 1) && rest@.len() < all.len()
                    && value == all[rest@.len() as int],
                None => rest@.len() == if at == 0 { 0 } else { run(items@, order@, at - 1) + 1 },
            },
            fits ==> forall|k: int| 0 <= k < out@.len()
                ==> stands_for(copy, all[run(items@, order@, last - k) as int], #[trigger] out@[k]),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let item = items[order[at]];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost number = run(items@, order@, at as int) as int;
            let ghost given = out@;
        }
        let value = match held {
            Some(value) => value,
            None => match rest.pop() {
                Some(value) => value,
                None => return Err(miss()),
            },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= all.take(rest@.len() as int));
            if fits { assert(rest@.len() == number && value == all[number]); }
        }
        let more = at > 0 && same(&items[order[at - 1]], &item);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(run);
            if at == 0 {
                assert(number == 0);
            } else {
                assert(number == run(items@, order@, at - 1) + (if more { 0int } else { 1int }));
            }
        }
        if more {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = *state; }
            let one = match copy(state, &value) {
                Ok(one) => one,
                Err(refusal) => return Err(refusal),
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(did(copy, before, &value, *state, Ok::<T, E>(one))); }
            out.push(one);
            held = Some(value);
        } else {
            out.push(value);
            held = None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if fits {
                assert forall|k: int| 0 <= k < out@.len() implies
                    stands_for(copy, all[run(items@, order@, last - k) as int], #[trigger] out@[k]) by {
                    if k < given.len() { assert(out@[k] == given[k]); } else { assert(last - k == at); }
                }
            }
        }
    }
    if rest.len() != 0 { return Err(miss()); }
    Ok(out)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_place_has_the_value_of_its_item_and_the_last_one_served_takes_it() {
        let copy = |copies: &mut usize, value: &char| { *copies += 1; Ok(*value) };
        let given = |order: &[usize], found: Vec<char>| {
            let mut copies = 0;
            (restored(&[7, 5, 7, 9], order, found, |a, b| a == b, &mut copies, copy, || "missing"), copies)
        };
        assert_eq!(given(&[1, 0, 2, 3], vec!['a', 'b', 'c']), (Ok(vec!['c', 'b', 'b', 'a']), 1));
        assert_eq!(given(&[], vec![]), (Ok(vec![]), 0));
        assert_eq!(given(&[], vec!['x']), (Err("missing"), 0));
        assert_eq!(given(&[0, 2, 0], vec!['a', 'b']), (Err("missing"), 2));
        assert_eq!(given(&[1, 0, 2, 3], vec!['a', 'b']).0, Err("missing"));
        assert_eq!(given(&[1, 0, 2, 3], vec!['a', 'b', 'c', 'd']).0, Err("missing"));
    }
}
