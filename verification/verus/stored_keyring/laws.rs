// What a keyring relies on: one object has one name, and no other bytes are the same keyring.

use crate::stored::{
    Entry, Parts, SUCCESSORS, all_parts, ascending, entry_bytes, not_before_itself, parts,
    precedes, precedes_on, read,
};
use rtdb_value::lex::order;
use vstd::prelude::*;

verus! {

/// Whether two runs hold the same entries, in whatever order. A keyring keeps its runs in ordered sets and maps, so this is
/// what is the same in two equal keyrings.
spec fn same_entries(a: Seq<Parts>, b: Seq<Parts>) -> bool {
    forall|entry: Parts| #![trigger a.contains(entry)] #![trigger b.contains(entry)] a.contains(entry) == b.contains(entry)
}

/// The last entry of one run, met in the other, is not behind the last one there.
proof fn not_behind_the_last(a: Seq<Parts>, b: Seq<Parts>)
    requires ascending(b), a.len() > 0, same_entries(a, b),
    ensures b.len() > 0, a.last() == b.last() || precedes(a.last(), b.last()),
{
    assert(a[a.len() - 1] == a.last());
    assert(a.contains(a.last()));
    assert(b.contains(a.last()));
    let at = choose|i: int| 0 <= i < b.len() && b[i] == a.last();
    if at < b.len() - 1 { assert(precedes(b[at], b[b.len() - 1])); }
}

/// What stands before the last entry of one run stands before the last one of the other.
proof fn kept_without_the_last(a: Seq<Parts>, b: Seq<Parts>, entry: Parts)
    requires ascending(a), a.len() > 0, b.len() > 0, same_entries(a, b), a.last() == b.last(), a.drop_last().contains(entry),
    ensures b.drop_last().contains(entry),
{
    let i = choose|i: int| 0 <= i < a.drop_last().len() && a.drop_last()[i] == entry;
    assert(a[i] == entry);
    assert(precedes(a[i], a[a.len() - 1]));
    not_before_itself(entry);
    assert(a.contains(entry));
    assert(b.contains(entry));
    let j = choose|j: int| 0 <= j < b.len() && b[j] == entry;
    assert(j != b.len() - 1);
    assert(b.drop_last()[j] == entry);
}

/// Two runs that ascend and hold the same entries are the same run.
proof fn one_order(a: Seq<Parts>, b: Seq<Parts>)
    requires ascending(a), ascending(b), same_entries(a, b),
    ensures a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        if b.len() > 0 {
            assert(b[0] == b.first());
            assert(b.contains(b.first()));
            assert(a.contains(b.first()));
        }
        assert(a =~= b);
    } else {
        not_behind_the_last(a, b);
        assert(same_entries(b, a));
        not_behind_the_last(b, a);
        if a.last() != b.last() {
            precedes_on(a.last(), b.last(), a.last());
            not_before_itself(a.last());
        }
        let (x, y) = (a.drop_last(), b.drop_last());
        assert forall|i: int, j: int| 0 <= i < j < x.len() implies precedes(#[trigger] x[i], #[trigger] x[j]) by {
            assert(x[i] == a[i] && x[j] == a[j]);
        }
        assert forall|i: int, j: int| 0 <= i < j < y.len() implies precedes(#[trigger] y[i], #[trigger] y[j]) by {
            assert(y[i] == b[i] && y[j] == b[j]);
        }
        assert forall|entry: Parts| #![trigger x.contains(entry)] #![trigger y.contains(entry)]
            x.contains(entry) == y.contains(entry) by {
            if x.contains(entry) { kept_without_the_last(a, b, entry); }
            if y.contains(entry) { kept_without_the_last(b, a, entry); }
        }
        one_order(x, y);
        assert(a =~= x.push(a.last()));
        assert(b =~= y.push(b.last()));
    }
}

/// STORED-KEYRING-1: two different byte strings are never the same keyring. The nodes keep their order in a keyring.
fn a_keyring_has_one_stored_form(first: &[u8], second: &[u8]) {
    if let (Ok(a), Ok(b)) = (read(first), read(second)) {
        proof {
            let (gone, other_gone) = (all_parts(a.punctures@), all_parts(b.punctures@));
            let (next, other_next) = (all_parts(a.successors@), all_parts(b.successors@));
            let (names, other_names) = (all_parts(a.names@), all_parts(b.names@));
            if all_parts(a.nodes@) == all_parts(b.nodes@) && same_entries(gone, other_gone)
                && same_entries(next, other_next) && same_entries(names, other_names)
            {
                one_order(gone, other_gone);
                one_order(next, other_next);
                one_order(names, other_names);
                assert(first@ == second@);
            }
        }
    }
}

/// STORED-KEYRING-2: one object has one name.
fn an_object_has_one_name(bytes: &[u8], i: Ghost<int>, j: Ghost<int>) {
    if let Ok(stored) = read(bytes) {
        proof {
            let names = all_parts(stored.names@);
            if 0 <= i@ < j@ < names.len() {
                assert(names[i@].0 != names[j@].0) by { order(names[i@].0, names[j@].0); }
            }
        }
    }
}

/// An entry with the widths of its run is written, with its bytes and no more.
fn an_entry_is_written(entry: Entry)
    requires entry.head@.len() == 8, entry.tail@.len() == 28, entry.text@.len() <= u16::MAX,
{
    let mut out: Vec<u8> = Vec::new();
    let written = entry.write(SUCCESSORS, &mut out);
    assert(written && out@ =~= entry_bytes(SUCCESSORS, parts(entry)));
}

}
