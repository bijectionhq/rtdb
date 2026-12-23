//! The batch that a version is dated by is the last one at or below it, whichever file holds it.

use crate::last_below::LastBelow;
use vstd::prelude::*;

verus! {

/// The last row of one file at or below `bound`. The rows stand in any order.
fn last_of_a_file(bound: u128, rows: &Vec<u128>) -> (out: Option<u128>)
    ensures
        match out {
            None => forall|r: int| 0 <= r < rows@.len() ==> bound < #[trigger] rows@[r],
            Some(last) => {
                &&& last <= bound
                &&& exists|r: int| 0 <= r < rows@.len() && #[trigger] rows@[r] == last
                &&& forall|r: int| 0 <= r < rows@.len() && #[trigger] rows@[r] <= bound ==> rows@[r] <= last
            },
        },
{
    let mut last: LastBelow<()> = LastBelow::new(bound);
    let mut next = 0;
    while next < rows.len()
        invariant
            next <= rows@.len(),
            last.target == bound,
            match last.best {
                None => forall|r: int| 0 <= r < next ==> bound < #[trigger] rows@[r],
                Some((held, _)) => {
                    &&& held <= bound
                    &&& exists|r: int| 0 <= r < next && #[trigger] rows@[r] == held
                    &&& forall|r: int| 0 <= r < next && #[trigger] rows@[r] <= bound ==> rows@[r] <= held
                },
            },
        decreases rows@.len() - next,
    {
        let key = rows[next];
        if last.wants(key) { last.take(key, ()); }
        next += 1;
    }
    match last.best { Some((key, _)) => Some(key), None => None }
}

/// LAST-BELOW-1: a file is `(bound, rows)`, and it shows its rows at or below its bound, which is the asked position or the
/// lower one at which a fork cut the file. The files descend by bound. The search stops at the first file that cannot beat
/// what it holds, and still answers the last row that any file shows, or none where no file shows one.
fn the_last_batch_is_found_in_any_file(target: u128, files: &Vec<(u128, Vec<u128>)>) -> (out: Option<u128>)
    requires
        forall|f: int| 0 <= f < files@.len() ==> (#[trigger] files@[f]).0 <= target,
        forall|f: int, g: int| 0 <= f <= g < files@.len() ==> (#[trigger] files@[g]).0 <= (#[trigger] files@[f]).0,
    ensures
        match out {
            None => forall|f: int, r: int| 0 <= f < files@.len() && 0 <= r < files@[f].1@.len()
                ==> files@[f].0 < #[trigger] files@[f].1@[r],
            Some(last) => {
                &&& exists|f: int, r: int| 0 <= f < files@.len() && 0 <= r < files@[f].1@.len()
                    && #[trigger] files@[f].1@[r] == last && last <= files@[f].0
                &&& forall|f: int, r: int| 0 <= f < files@.len() && 0 <= r < files@[f].1@.len()
                    && #[trigger] files@[f].1@[r] <= files@[f].0 ==> files@[f].1@[r] <= last
            },
        },
{
    let mut last: LastBelow<()> = LastBelow::new(target);
    let mut next = 0;
    let mut settled = false;
    while next < files.len() && !settled
        invariant
            next <= files@.len(),
            last.target == target,
            forall|f: int| 0 <= f < files@.len() ==> (#[trigger] files@[f]).0 <= target,
            settled ==> next < files@.len() && last.best is Some && !last.beats(files@[next as int].0),
            match last.best {
                None => forall|f: int, r: int| 0 <= f < next && 0 <= r < files@[f].1@.len()
                    ==> files@[f].0 < #[trigger] files@[f].1@[r],
                Some((held, _)) => {
                    &&& exists|f: int, r: int| 0 <= f < next && 0 <= r < files@[f].1@.len()
                        && #[trigger] files@[f].1@[r] == held && held <= files@[f].0
                    &&& forall|f: int, r: int| 0 <= f < next && 0 <= r < files@[f].1@.len()
                        && #[trigger] files@[f].1@[r] <= files@[f].0 ==> files@[f].1@[r] <= held
                },
            },
        decreases files@.len() - next + if settled { 0int } else { 1int },
    {
        if last.settles(files[next].0) {
            settled = true;
        } else {
            if let Some(key) = last_of_a_file(files[next].0, &files[next].1) {
                if last.wants(key) { last.take(key, ()); }
            }
            next += 1;
        }
    }
    match last.best { Some((key, _)) => Some(key), None => None }
}

}
