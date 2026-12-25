//! Where the rows of a table stand in the deadline indexes, and which keys hold a run of its rows.
//!
//! A key names the table and then the row, each in the ordered form of `rtdb_value::index_key`. No such form begins another, and
//! their byte order is that of the names.

#![allow(unexpected_cfgs)]

use rtdb_value::index_key::{ordered_bytes, successor};
#[cfg(verus_keep_ghost)]
use rtdb_value::{
    index_key::{below_successor, escaped_split, extends, extension_is_not_before, has_successor, ordered_spec, split_extends, within},
    lex,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `row` lies in `[start, end)`, or at or after `start` without an end.
pub(super) open spec fn covers(row: Seq<u8>, start: Seq<u8>, end: Option<Seq<u8>>) -> bool {
    !lex::before(row, start) && (end matches Some(end) ==> lex::before(row, end))
}

/// A key of `row` stands to the ordered form of `bound` as `row` to `bound`, whatever follows the row.
proof fn keeps_order(prefix: Seq<u8>, row: Seq<u8>, rest: Seq<u8>, bound: Seq<u8>)
    ensures lex::before(prefix + ordered_spec(row) + rest, prefix + ordered_spec(bound)) == lex::before(row, bound),
{
    let key = prefix + ordered_spec(row) + rest;
    let at = prefix + ordered_spec(bound);
    if row == bound {
        assert(extends(key, at));
        extension_is_not_before(key, at);
        lex::order(row, bound);
    } else {
        let i = escaped_split(row, bound);
        split_extends(prefix, ordered_spec(row), rest, ordered_spec(bound), Seq::empty(), i, lex::before(row, bound));
        assert(at + Seq::<u8>::empty() =~= at);
    }
}

}

/// What the key of each row of a table begins with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == seq![namespace] + ordered_spec(schema@) + ordered_spec(table@),
))]
pub(super) fn table_key(namespace: u8, schema: &[u8], table: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1);
    key.push(namespace);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= seq![namespace]); }
    ordered_bytes(schema, &mut key);
    ordered_bytes(table, &mut key);
    key
}

/// The range that holds the keys of exactly the rows in `[start, end)` of the table whose keys begin with `table`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires table@.len() > 0, table@[0] < 255,
    ensures forall|row: Seq<u8>, rest: Seq<u8>| #[trigger] within(out, table@ + ordered_spec(row) + rest)
        == covers(row, start@, match end { Some(end) => Some(end@), None => None }),
))]
pub(super) fn keys_between(table: &[u8], start: &[u8], end: Option<&[u8]>) -> (Vec<u8>, Vec<u8>) {
    let mut low = Vec::with_capacity(table.len());
    low.extend_from_slice(table);
    ordered_bytes(start, &mut low);
    let high = match end {
        Some(end) => {
            let mut high = Vec::with_capacity(table.len());
            high.extend_from_slice(table);
            ordered_bytes(end, &mut high);
            high
        }
        None => successor(table),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: Seq<u8>, rest: Seq<u8>| #[trigger] within((low, high), table@ + ordered_spec(row) + rest)
            == covers(row, start@, match end { Some(end) => Some(end@), None => None }) by {
            let key = table@ + ordered_spec(row) + rest;
            keeps_order(table@, row, rest, start@);
            match end {
                Some(end) => keeps_order(table@, row, rest, end@),
                None => {
                    has_successor(table@, 0);
                    below_successor(key, table@);
                    assert(extends(key, table@));
                }
            }
        }
    }
    (low, high)
}
