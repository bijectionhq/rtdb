//! No key of a log is called gone that nobody saw gone.

use super::key_sweep::{Swept, add, after_page, below, check_leases, clean, lists, result_of, rotated, total, unconfirmed};
use vstd::prelude::*;

verus! {

/// What one page of a listing showed.
pub struct Page { pub complete: bool, pub saw_work: bool }

/// KEY-SWEEP-1: the sweep of an ended log, page after page with the note between them. It proves the log clean only if every
/// page of it was complete and had no key, or if its one page was listed again and had none.
fn a_clean_log_was_listed_whole(pages: &[Page], again: &Page, waiting: bool) -> (proved: bool)
    requires pages@.len() > 0,
    ensures proved ==> !waiting && ((forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).complete && !pages@[i].saw_work)
        || (pages@.len() == 1 && again.complete && !again.saw_work)),
{
    let mut saw_work = false;
    let mut at: usize = 0;
    while at < pages.len()
        invariant
            at <= pages@.len(),
            !saw_work ==> forall|i: int| 0 <= i < at ==> (#[trigger] pages@[i]).complete && !pages@[i].saw_work,
        decreases pages@.len() - at,
    {
        let more = at + 1 < pages.len();
        let reading = if check_leases(pages[at].complete, more) { Some(waiting) } else { None };
        match after_page(pages[at].complete, more, reading, saw_work, pages[at].saw_work, at == 0) {
            Swept::Wait | Swept::Again | Swept::Restart => return false,
            Swept::Next { saw_work: carried } => { saw_work = carried; }
            Swept::Verify => return clean(again.complete, false, again.saw_work),
            Swept::Clean => return true,
        }
        at += 1;
    }
    false
}

/// KEY-SWEEP-2: a key that waits still waits after others were confirmed.
fn a_waiting_key_is_not_forgotten<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &[K], gone: &[K], id: F, Ghost(segment): Ghost<u128>,
) -> (out: Vec<K>)
    requires total(id), lists(rows@, result_of(id), segment), !lists(gone@, result_of(id), segment),
    ensures lists(out@, result_of(id), segment),
{
    unconfirmed(rows, gone, id)
}

/// KEY-SWEEP-3: a turn of the row loses no key.
fn a_turn_loses_no_key<K: Copy, F: Fn(K) -> u128>(
    rows: &[K], served: &[K], id: F, Ghost(segment): Ghost<u128>,
) -> (out: Vec<K>)
    requires total(id), lists(rows@, result_of(id), segment),
    ensures lists(out@, result_of(id), segment), out@.len() == rows@.len(),
{
    let out = rotated(rows, served, id);
    proof {
        let view = result_of(id);
        let i = choose|i: int| 0 <= i < rows@.len() && view(#[trigger] rows@[i]) == segment;
        let n = served@.len() as int;
        if out@ != rows@ {
            let at = if i < n { rows@.len() - n + i } else { i - n };
            assert(out@[at] == rows@[i]);
        }
    }
    out
}

/// KEY-SWEEP-4: a key is on record as waiting before anybody may destroy it, and never one at the barrier or above.
fn a_key_waits_before_it_goes<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &mut Vec<K>, one: K, most: usize, span: Option<(u64, u64)>, barrier: u64, limit: u64, id: F,
) -> (may: bool)
    requires total(id),
    ensures may ==> lists(final(rows)@, result_of(id), result_of(id)(one)) && (span matches Some(held) ==> held.0 < barrier && held.1 < barrier && held.1 <= limit),
{
    if let Some(held) = span {
        if !below(held.0, held.1, barrier, limit) { return false; }
    }
    add(rows, one, most, id)
}

}
