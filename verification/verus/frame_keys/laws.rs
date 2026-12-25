// What a frame relies on for its units, its columns and the fields of a struct: a set of keys has one form.

use crate::ascent::{ascending, listed, texts, written};
use crate::byte_reader::Reader;
use crate::lex::{before, order};
use vstd::prelude::*;

verus! {

/// FRAME-KEYS-1: a frame that holds `count` keys and nothing else is the keys as they are written, and they ascend.
fn only_keys<'a>(bytes: &'a [u8], count: usize) -> (out: Option<Vec<&'a [u8]>>)
    ensures out matches Some(keys) ==> ascending(texts(keys@)) && bytes@ == written(texts(keys@)),
{
    let mut reader = Reader::new(bytes);
    let keys = match listed(&mut reader, count) { Some(keys) => keys, None => return None };
    if reader.finish().is_err() { return None; }
    assert(written(texts(keys@)) + reader.rest() =~= written(texts(keys@)));
    Some(keys)
}

proof fn one_order(a: Seq<Seq<u8>>, b: Seq<Seq<u8>>)
    requires ascending(a), ascending(b), forall|key: Seq<u8>| a.contains(key) <==> b.contains(key),
    ensures a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        if b.len() > 0 { assert(b.contains(b[0])); }
        assert(a =~= b);
    } else {
        let (x, y) = (a.last(), b.last());
        assert(a[a.len() - 1] == x && a.contains(x));
        let at = choose|j: int| 0 <= j < b.len() && b[j] == x;
        assert(b[b.len() - 1] == y && b.contains(y));
        let from = choose|i: int| 0 <= i < a.len() && a[i] == y;
        order(x, y);
        if at < b.len() - 1 { assert(before(b[at], b[b.len() - 1])); }
        if from < a.len() - 1 { assert(before(a[from], a[a.len() - 1])); }
        assert(x == y);
        let (p, q) = (a.drop_last(), b.drop_last());
        assert forall|i: int, j: int| 0 <= i < j < p.len() implies before(#[trigger] p[i], #[trigger] p[j]) by {
            assert(before(a[i], a[j]));
        }
        assert forall|i: int, j: int| 0 <= i < j < q.len() implies before(#[trigger] q[i], #[trigger] q[j]) by {
            assert(before(b[i], b[j]));
        }
        assert forall|key: Seq<u8>| p.contains(key) <==> q.contains(key) by {
            order(key, key);
            if p.contains(key) {
                let i = choose|i: int| 0 <= i < p.len() && p[i] == key;
                assert(a[i] == key && before(a[i], a[a.len() - 1]));
                assert(a.contains(key));
                let j = choose|j: int| 0 <= j < b.len() && b[j] == key;
                assert(q[j] == key);
            }
            if q.contains(key) {
                let j = choose|j: int| 0 <= j < q.len() && q[j] == key;
                assert(b[j] == key && before(b[j], b[b.len() - 1]));
                assert(b.contains(key));
                let i = choose|i: int| 0 <= i < a.len() && a[i] == key;
                assert(p[i] == key);
            }
        }
        one_order(p, q);
        assert(a =~= p.push(x));
        assert(b =~= q.push(y));
    }
}

/// FRAME-KEYS-2: two different byte strings never hold the same set of keys.
fn a_set_of_keys_has_one_form(first: &[u8], second: &[u8], count: usize, other: usize) {
    if let Some(a) = only_keys(first, count) {
        if let Some(b) = only_keys(second, other) {
            proof {
                let (p, q) = (texts(a@), texts(b@));
                if forall|key: Seq<u8>| p.contains(key) <==> q.contains(key) {
                    one_order(p, q);
                    assert(first@ == second@);
                }
            }
        }
    }
}

}
