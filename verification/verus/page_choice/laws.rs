//! No row that belongs to the answer of a read stands on a page that the read leaves out.

use crate::id::Iid;
use crate::iid_bounds::between;
use crate::page_choice::{current_until, file_meets, last_shown, sought, Looks, PageSeen, Rows, Standing, Stored};
use crate::lex;
use crate::page_ids;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// PAGE-CHOICE-1. A read of keys holds each page against its question, in any order, and opens those that it does not leave
/// out. Every version that it looks for stands on an opened page, on whichever page it lies.
fn every_wanted_version_stands_on_an_opened_page(looks: &Looks<'_>, pages: &[PageSeen<'_>]) -> (opened: Vec<usize>)
    requires looks.sound(),
    ensures
        forall|p: int, version: Stored| 0 <= p < pages@.len() && #[trigger] pages@[p].encloses(version) && looks.wants(version)
            ==> exists|k: int| 0 <= k < opened@.len() && #[trigger] opened@[k] == p,
{
    let mut opened: Vec<usize> = Vec::new();
    let mut at: usize = 0;
    while at < pages.len()
        invariant
            at <= pages@.len(), looks.sound(),
            forall|p: int, version: Stored| 0 <= p < at && #[trigger] pages@[p].encloses(version) && looks.wants(version)
                ==> exists|k: int| 0 <= k < opened@.len() && #[trigger] opened@[k] == p,
        decreases pages@.len() - at,
    {
        let ghost before = opened@;
        if looks.opens(&pages[at]) { opened.push(at); }
        proof {
            assert forall|p: int, version: Stored| 0 <= p < at + 1 && #[trigger] pages@[p].encloses(version) && looks.wants(version)
                implies exists|k: int| 0 <= k < opened@.len() && #[trigger] opened@[k] == p by {
                if p < at {
                    let k = choose|k: int| 0 <= k < before.len() && #[trigger] before[k] == p;
                    assert(opened@[k] == p);
                } else {
                    assert(opened@[before.len() as int] == p);
                }
            }
        }
        at += 1;
    }
    opened
}

/// A version is the one that an instant shows at a cut. At an earlier cut one that ends in the instant of the cut still
/// stands, where the version that closed it has a later position.
pub open spec fn shows(valid_to: int, closed: int, at: int, cut: int, head: bool) -> bool {
    at < valid_to && (cut < closed || (!head && cut == closed))
}

pub open spec fn earlier(a: int, b: int) -> int { if a < b { a } else { b } }

/// PAGE-CHOICE-2. A seek may leave out a page by the end of its versions only if no version on it shows at any instant and
/// any cut that the seek answers for. A file under a cap gives no end, and then no page of it is left out by one.
fn a_version_that_shows_is_never_past(
    floor: i64, head: bool, file: Option<i64>, page: Option<i64>, valid_to: Ghost<int>, closed: Ghost<int>, at: Ghost<int>, cut: Ghost<int>,
)
    requires
        floor <= at@, floor <= cut@, shows(valid_to@, closed@, at@, cut@, head),
        file matches Some(last) ==> earlier(valid_to@, closed@) <= last,
        page matches Some(last) ==> earlier(valid_to@, closed@) <= last,
{
    let until = current_until(file, page);
    let standing = Standing { floor, head };
    assert(standing.admits(earlier(valid_to@, closed@)));
    assert(until matches Some(until) ==> crate::page_choice::at_most(earlier(valid_to@, closed@), until));
    assert(file is None ==> until is None);
}

/// PAGE-CHOICE-3. A seek that leaves a file out by its partition and by the ids that it records leaves out no row that one
/// of its ranges may name.
fn a_file_left_out_holds_no_row_of_a_window(
    path: Option<(Iid, Iid)>, recorded: Option<(Iid, Iid)>, windows: &[(Iid, Iid)], rows: Ghost<Seq<Seq<u8>>>,
) -> (out: bool)
    requires
        forall|r: int| 0 <= r < rows@.len() ==> page_ids::admits(path, #[trigger] rows@[r]) && page_ids::admits(recorded, rows@[r]),
    ensures
        !out ==> forall|r: int, w: int| 0 <= r < rows@.len() && 0 <= w < windows@.len()
            ==> !between((#[trigger] windows@[w]).0.0@, #[trigger] rows@[r], windows@[w].1.0@),
{
    let out = file_meets(path, recorded, windows);
    proof {
        if !out {
            assert forall|r: int, w: int| 0 <= r < rows@.len() && 0 <= w < windows@.len()
                implies !between((#[trigger] windows@[w]).0.0@, #[trigger] rows@[r], windows@[w].1.0@) by {
                assert(page_ids::admits(path, rows@[r]));
                assert(!sought(windows@, rows@[r]));
            }
        }
    }
    out
}

/// PAGE-CHOICE-4. The search for the row of a batch passes a file only where each row of it that a cut leaves lies above the
/// target. The bound of any other file is no lower than each row of it at or below the target.
fn a_passed_file_has_no_batch_at_or_below_the_target(target: u128, first: Option<u128>, last: u128, rows: &[u128]) -> (out: Option<u128>)
    requires
        first matches Some(first) ==> forall|r: int| 0 <= r < rows@.len() ==> first <= #[trigger] rows@[r],
    ensures
        out is None ==> forall|r: int| 0 <= r < rows@.len() && #[trigger] rows@[r] <= last ==> target < rows@[r],
        out matches Some(upper) ==> upper <= target
            && forall|r: int| 0 <= r < rows@.len() && #[trigger] rows@[r] <= last && rows@[r] <= target ==> rows@[r] <= upper,
{
    let out = last_shown(target, first, last);
    proof {
        assert forall|r: int| 0 <= r < rows@.len() && #[trigger] rows@[r] <= last implies
            (out is None ==> target < rows@[r]) && (out matches Some(upper) ==> (rows@[r] <= target ==> rows@[r] <= upper)) by {
            assert(crate::page_choice::below(rows@[r], target) == (rows@[r] <= target));
            if let Some(upper) = out { assert(crate::page_choice::below(rows@[r], upper) == (rows@[r] <= upper)); }
        }
    }
    out
}

/// PAGE-CHOICE-5. A read that asks for nothing but rows at a cut looks for every version of them that the cut may admit.
fn a_plain_read_looks_for_every_version(cut: Timestamp, first: Iid, last: Iid, version: Ghost<Stored>)
    requires between(first.0@, version@.id, last.0@), version@.times.system_from <= cut.0,
{
    let rows = Rows::Between(first, last);
    let looks = Looks::at(cut, rows);
    assert(rows.has(version@.id));
    assert(looks.wants(version@));
}

/// PAGE-CHOICE-6. The exact point route opens each page that holds a version of its key: the ends of the keys leave the key in,
/// and the ends of the ids its one row. This is what PRIMARY-WALK-13 asks of a page that is not passed over.
fn the_page_of_a_sought_key_is_opened(
    page: &PageSeen<'_>, lo: &[u8], hi: &[u8], row: &[Iid], cut: Timestamp, version: Ghost<Stored>,
) -> (out: bool)
    requires
        row@.len() == 1, page.encloses(version@), version@.id == row@[0].0@, version@.times.system_from <= cut.0,
        version@.key matches Some(key) && !lex::before(key, lo@) && (hi@.len() == 0 || lex::before(key, hi@)),
    ensures out,
{
    let rows = Rows::Each(row);
    let looks = Looks { keys: Some((lo, hi)), named: false, rows, cut, standing: None, valid: None, since: None };
    proof {
        match rows {
            Rows::Each(few) => { assert(few@[0].0@ == version@.id); }
            _ => {}
        }
    }
    assert(rows.has(version@.id));
    assert(looks.wants(version@));
    looks.opens(page)
}

}
