//! Compositions of the shipped contracts at the boundaries of the six callers.

use crate::{checkpoint_step, pages_step, pool_step, seal_step, selection_step, service_step};

use vstd::{bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes, spec_u64_to_le_bytes}, prelude::*};

verus! {

/// One new allocation appears with its own key and contributes its full capacity.
fn each_allocation_is_charged(before: usize, array: usize, buffers: usize, base: usize, capacity: usize, lent: bool) {
    let entry = crate::memory_step::backing(base, capacity, lent);
    let bytes = match entry {
        Some((key, bytes)) => {
            assert(key == base);
            bytes
        }
        None => 0,
    };
    assert(bytes == crate::memory_step::owed_bytes_spec(capacity as nat, lent));
    let charge = crate::memory_step::built_bytes(before, array, buffers, bytes);
    if let Some(total) = charge {
        assert(before + bytes <= total);
        assert(!lent ==> before + capacity <= total);
    }
}

/// Removing allocations cannot make a charge overflow or reduce the amount held for prior work.
fn a_charge_never_shrinks(before: usize, array: usize, buffers: usize, part: usize, whole: usize)
    requires part <= whole,
{
    let original = crate::memory_step::built_bytes(before, array, buffers, whole);
    if let Some(total) = original {
        proof {
            crate::memory_step::a_part_weighs_no_more(before as nat, array as nat, buffers as nat, part as nat, whole as nat);
        }
        let reduced = crate::memory_step::built_bytes(before, array, buffers, part);
        assert(reduced is Some);
        if let Some(less) = reduced {
            assert(before <= less <= total);
        }
    }
}

/// Two spans in the order of the file leave a gap between them that covers neither.
proof fn a_gap_joins_two_spans(first_end: u64, start: u64)
    requires first_end <= start,
    ensures first_end + pages_step::between(first_end as int, start as int) == start,
{
}

/// A chunk that lies in the data covers neither the opening magic nor any byte of the footer.
proof fn a_chunk_keeps_off_the_footer(start: int, end: int, footer: int, at: int)
    requires pages_step::lies_in_data(start, end, footer), start <= at < end,
    ensures 4 <= at < footer,
{
}

/// A chunk with a dictionary starts at it, so its data never lie outside the chunk's front.
proof fn a_dictionary_opens_its_chunk(data: i64, dictionary: i64)
    requires pages_step::ordered(data, Some(dictionary)),
    ensures
        pages_step::first_byte(data, Some(dictionary)) == dictionary,
        pages_step::first_byte(data, Some(dictionary)) <= pages_step::first_byte(data, None),
{
}
fn windows_apart_stay_apart(ordered: bool, end: u128, start: u64, later: u64) {
    let first = pool_step::ordered_windows(ordered, end, start);
    let next = pool_step::ordered_windows(ordered, end, later);
    assert(first && start <= later ==> next);
    assert(end > u64::MAX ==> !first && !next);
}

/// A certified scan leaves no second binding or extra window beside the requested one.
fn certified_scan_is_exclusive(
    tables: bool, ordered: bool, rows: usize, queries: usize, bindings: usize, windows: &[u64], expected: u64,
) {
    let complete = pool_step::bound_queries(queries, bindings);
    let exact = match selection_step::sole_window(windows) {
        Some(only) => *only == expected,
        None => false,
    };
    let result = selection_step::admit_binding(tables, ordered, rows, Some(exact), true, queries);
    if complete && result.is_ok() {
        assert(queries == 1 && bindings == 1 && windows@.len() == 1);
        assert(windows@[0] == expected && tables && ordered && rows == 0);
    }
    assert(!tables || !ordered || rows > 0 ==> result == Err(selection_step::BindingFault::Malformed));
}

fn a_certificate_answers_one_kind_of_read(exact: Option<bool>, certified: bool, count: usize) {
    let window = pool_step::scan_window(exact, certified, count);
    assert(window && certified ==> exact == Some(true) && count == 1);
    assert(window && !certified ==> exact is None);
}

fn a_seal_keeps_its_digest(digest: [u8; 32], expected: [u8; 32], finished: bool) {
    let fields = seal_step::seal_items();
    let accepted = seal_step::is_seal(fields);
    assert(accepted);
    match seal_step::finish_seal(finished, digest) {
        Some(carried) => {
            let bound = selection_step::attests(carried, expected);
            assert(finished && (bound <==> digest == expected));
        },
        None => assert(!finished),
    }
}

fn a_selection_reopens_at_the_same_named_cut(
    held: selection_step::Cut<'_>, asked: selection_step::Cut<'_>, version: u64,
    stored: [u8; 32], presented: [u8; 32],
) {
    let valid = pool_step::selection_cut(held.0.len(), held.1, version);
    let same = selection_step::same_cut(held, asked);
    let bound = selection_step::attests(stored, presented);
    if valid && same && bound {
        let named = pool_step::selection_cut(asked.0.len(), asked.1, version);
        assert(named && asked.1 == Some(version));
        assert(asked.0@ == held.0@ && asked.2 == held.2 && presented == stored);
    }
}

fn a_reused_oid_retains_its_name(oid: u32, same: bool, names: usize, ids: usize) {
    let allowed = selection_step::oid_stands(oid, Some(same));
    let complete = selection_step::one_oid_each(names, ids);
    assert((allowed && complete) <==> (oid > 0 && same && names == ids));
}

fn installation_cancellation_is_never_an_answer<T, E>() {
    let outcome = service_step::ending::<T, E>(None);
    assert(outcome is Lost);
}

/// Numeric round trip complements the derived prefix's proof that the host tail is unchanged.
fn what_was_told_is_read(sequence: u64) {
    let bytes = checkpoint_step::stamped(sequence);
    let restored = checkpoint_step::unstamped(bytes);
    proof {
        lemma_auto_spec_u64_to_from_le_bytes();
        assert(spec_u64_from_le_bytes(spec_u64_to_le_bytes(sequence)) == sequence);
    }
    assert(restored == sequence);
}

fn only_a_settled_switch_goes_on(
    phase: checkpoint_step::Publication, mirrored: bool, previous: u64, captured: u64,
) {
    let may_install = checkpoint_step::may_install(phase);
    let switch = checkpoint_step::switches(phase);
    let stop = checkpoint_step::must_stop(phase, mirrored);
    let checkpoint = checkpoint_step::covered(phase, previous, captured);
    assert(may_install == !switch);
    assert((switch && !stop) == (mirrored && phase is Settled));
    if switch && !stop {
        assert(checkpoint == captured);
    }
    if !switch {
        assert(checkpoint == previous);
    }
}

}
