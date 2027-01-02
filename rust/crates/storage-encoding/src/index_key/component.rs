//! Reads the ordered form of a component back ([`super::ordered`]), and refuses every key that does not start with one.

#![allow(unexpected_cfgs)]

use std::borrow::Cow;

#[cfg(verus_keep_ghost)]
use super::ordered::ordered_spec;
#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::bits::{axiom_u64_trailing_zeros, u64_trailing_zeros},
};

#[cfg(verus_keep_ghost)]
verus! {

/// The component whose ordered form `key` starts with, and what follows that form. It reads one byte at a time.
#[verifier::opaque]
pub open spec fn component_of(key: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)>
    decreases key.len(),
{
    if key.len() == 0 {
        None
    } else if key[0] != 0 {
        after(seq![key[0]], component_of(key.skip(1)))
    } else if key.len() == 1 {
        None
    } else if key[1] == 1 {
        Some((Seq::empty(), key.skip(2)))
    } else if key[1] == 255 {
        after(seq![0u8], component_of(key.skip(2)))
    } else {
        None
    }
}

/// What was read, with `front` before its component.
pub open spec fn after(front: Seq<u8>, read: Option<(Seq<u8>, Seq<u8>)>) -> Option<(Seq<u8>, Seq<u8>)> {
    match read {
        Some((component, rest)) => Some((front + component, rest)),
        None => None,
    }
}

/// The component and the rest that a reader answers.
pub open spec fn viewed(read: Option<(Vec<u8>, &[u8])>) -> Option<(Seq<u8>, Seq<u8>)> {
    match read {
        Some((component, rest)) => Some((component@, rest@)),
        None => None,
    }
}

pub open spec fn whole(run: Seq<u8>) -> bool { forall|i: int| 0 <= i < run.len() ==> #[trigger] run[i] != 0 }

/// The number that eight bytes spell, the least significant first.
pub open spec fn little(b: Seq<u8>) -> u64 {
    b[0] as u64 | (b[1] as u64) << 8u64 | (b[2] as u64) << 16u64 | (b[3] as u64) << 24u64
        | (b[4] as u64) << 32u64 | (b[5] as u64) << 40u64 | (b[6] as u64) << 48u64 | (b[7] as u64) << 56u64
}

/// The high bit of each zero byte of `word`. No byte carries into the next one.
pub open spec fn marks(word: u64) -> u64 {
    !(add(word & 0x7f7f_7f7f_7f7f_7f7fu64, 0x7f7f_7f7f_7f7f_7f7fu64) | word | 0x7f7f_7f7f_7f7f_7f7fu64)
}

/// A run without a zero byte is read as it stands.
pub proof fn run_read(run: Seq<u8>, key: Seq<u8>)
    requires whole(run),
    ensures component_of(run + key) == after(run, component_of(key)),
    decreases run.len(),
{
    reveal(component_of);
    if run.len() == 0 {
        assert(run + key =~= key);
        if component_of(key) is Some { assert(run + component_of(key).unwrap().0 =~= component_of(key).unwrap().0); }
    } else {
        let less = run.skip(1);
        assert forall|i: int| 0 <= i < less.len() implies #[trigger] less[i] != 0 by { assert(less[i] == run[i + 1]); }
        run_read(less, key);
        assert((run + key)[0] == run[0]);
        assert((run + key).skip(1) =~= less + key);
        if component_of(key) is Some {
            let component = component_of(key).unwrap().0;
            assert(seq![run[0]] + (less + component) =~= run + component);
        }
    }
}

/// A key without a zero byte before its last byte starts with no component.
pub proof fn unended(key: Seq<u8>)
    requires forall|i: int| 0 <= i < key.len() - 1 ==> #[trigger] key[i] != 0,
    ensures component_of(key) is None,
    decreases key.len(),
{
    reveal(component_of);
    if key.len() > 1 {
        let less = key.skip(1);
        assert forall|i: int| 0 <= i < less.len() - 1 implies #[trigger] less[i] != 0 by { assert(less[i] == key[i + 1]); }
        unended(less);
        assert(key[0] != 0);
    } else if key.len() == 1 {
        assert(key.skip(1).len() == 0);
        assert(component_of(key.skip(1)) is None);
    }
}

/// The bytes at and after the first zero byte: the end of the component, an escaped zero, or no component.
pub proof fn marked_read(mark: u8, rest: Seq<u8>)
    ensures component_of(seq![0u8, mark] + rest) == (if mark == 1 {
        Some((Seq::<u8>::empty(), rest))
    } else if mark == 255 {
        after(seq![0u8], component_of(rest))
    } else {
        None
    }),
{
    reveal(component_of);
    let key = seq![0u8, mark] + rest;
    assert(key[0] == 0 && key[1] == mark);
    assert(key.skip(2) =~= rest);
}

/// A component is read back from its ordered form, whatever follows it.
pub proof fn component_read_back(component: Seq<u8>, rest: Seq<u8>)
    ensures component_of(ordered_spec(component) + rest) == Some((component, rest)),
    decreases component.len(),
{
    if component.len() == 0 {
        marked_read(1, rest);
        assert(component =~= Seq::<u8>::empty());
    } else {
        let less = component.drop_first();
        component_read_back(less, rest);
        assert(seq![component[0]] + less =~= component);
        if component[0] == 0 {
            marked_read(255, ordered_spec(less) + rest);
            assert(ordered_spec(component) + rest =~= seq![0u8, 255u8] + (ordered_spec(less) + rest));
        } else {
            let run = seq![component[0]];
            assert(whole(run));
            run_read(run, ordered_spec(less) + rest);
            assert(ordered_spec(component) + rest =~= run + (ordered_spec(less) + rest));
        }
    }
}

/// Only the ordered form of a component is read as that component.
pub proof fn component_is_its_form(key: Seq<u8>)
    ensures component_of(key) matches Some((component, rest)) ==> key == ordered_spec(component) + rest,
    decreases key.len(),
{
    reveal(component_of);
    if component_of(key) is Some {
        let (component, rest) = component_of(key).unwrap();
        if key[0] != 0 {
            component_is_its_form(key.skip(1));
            let less = component_of(key.skip(1)).unwrap().0;
            assert(component[0] == key[0]);
            assert(component.drop_first() =~= less);
            assert(key =~= seq![key[0]] + (ordered_spec(less) + rest));
            assert(key =~= ordered_spec(component) + rest);
        } else if key[1] == 1 {
            assert(key =~= ordered_spec(component) + rest);
        } else {
            component_is_its_form(key.skip(2));
            let less = component_of(key.skip(2)).unwrap().0;
            assert(component[0] == 0);
            assert(component.drop_first() =~= less);
            assert(key =~= seq![0u8, 255u8] + (ordered_spec(less) + rest));
            assert(key =~= ordered_spec(component) + rest);
        }
    }
}

/// A word has a mark exactly when one of its bytes is zero.
proof fn marked_words(b: Seq<u8>)
    requires b.len() == 8,
    ensures marks(little(b)) == 0 <==> whole(b),
{
    let (a, c, d, e, f, g, h, i) = (b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]);
    let word = little(b);
    assert(!(add(word & 0x7f7f_7f7f_7f7f_7f7fu64, 0x7f7f_7f7f_7f7f_7f7fu64) | word | 0x7f7f_7f7f_7f7f_7f7fu64) == 0
        <==> (a != 0 && c != 0 && d != 0 && e != 0 && f != 0 && g != 0 && h != 0 && i != 0)) by (bit_vector)
        requires word == a as u64 | (c as u64) << 8u64 | (d as u64) << 16u64 | (e as u64) << 24u64
            | (f as u64) << 32u64 | (g as u64) << 40u64 | (h as u64) << 48u64 | (i as u64) << 56u64;
    if marks(word) == 0 {
        assert forall|n: int| 0 <= n < b.len() implies #[trigger] b[n] != 0 by {}
    }
}

/// The lowest mark is that of the first zero byte.
proof fn first_mark(b: Seq<u8>, at: u64)
    requires
        b.len() == 8,
        marks(little(b)) != 0,
        at == u64_trailing_zeros(marks(little(b))),
    ensures
        at / 8 < 8,
        b[(at / 8) as int] == 0,
        whole(b.take((at / 8) as int)),
{
    let (a, c, d, e, f, g, h, i) = (b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]);
    let word = little(b);
    let set = marks(word);
    axiom_u64_trailing_zeros(set);
    assert(at == u64_trailing_zeros(set) as u64);
    let off = sub(64, at);
    assert(at < 64 && (set >> at) & 1 == 1 && set << off == 0);
    assert((at / 8 == 0 ==> a == 0)
        && (at / 8 == 1 ==> c == 0 && a != 0)
        && (at / 8 == 2 ==> d == 0 && a != 0 && c != 0)
        && (at / 8 == 3 ==> e == 0 && a != 0 && c != 0 && d != 0)
        && (at / 8 == 4 ==> f == 0 && a != 0 && c != 0 && d != 0 && e != 0)
        && (at / 8 == 5 ==> g == 0 && a != 0 && c != 0 && d != 0 && e != 0 && f != 0)
        && (at / 8 == 6 ==> h == 0 && a != 0 && c != 0 && d != 0 && e != 0 && f != 0 && g != 0)
        && (at / 8 == 7 ==> i == 0 && a != 0 && c != 0 && d != 0 && e != 0 && f != 0 && g != 0 && h != 0)) by (bit_vector)
        requires
            word == a as u64 | (c as u64) << 8u64 | (d as u64) << 16u64 | (e as u64) << 24u64
                | (f as u64) << 32u64 | (g as u64) << 40u64 | (h as u64) << 48u64 | (i as u64) << 56u64,
            set == !(add(word & 0x7f7f_7f7f_7f7f_7f7fu64, 0x7f7f_7f7f_7f7f_7f7fu64) | word | 0x7f7f_7f7f_7f7f_7f7fu64),
            at < 64,
            (set >> at) & 1 == 1,
            off == sub(64, at),
            set << off == 0;
    let head = b.take((at / 8) as int);
    assert forall|n: int| 0 <= n < head.len() implies #[trigger] head[n] != 0 by { assert(head[n] == b[n]); }
}

} // verus!

/// The component of the first zero byte. It looks at eight bytes at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < bytes@.len() && bytes@[at as int] == 0 && whole(bytes@.take(at as int)),
        out is None ==> whole(bytes@),
))]
#[inline]
fn find_zero(bytes: &[u8]) -> Option<usize> {
    let mut offset = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant offset <= bytes@.len(), whole(bytes@.take(offset as int)),
        decreases bytes@.len() - offset,
    ))]
    while bytes.len() - offset >= 8 {
        let chunk = &bytes[offset..offset + 8];
        let word = chunk[0] as u64 | (chunk[1] as u64) << 8 | (chunk[2] as u64) << 16 | (chunk[3] as u64) << 24
            | (chunk[4] as u64) << 32 | (chunk[5] as u64) << 40 | (chunk[6] as u64) << 48 | (chunk[7] as u64) << 56;
        #[cfg(verus_keep_ghost)]
        proof! { assert(word & 0x7f7f_7f7f_7f7f_7f7fu64 <= 0x7f7f_7f7f_7f7f_7f7fu64) by (bit_vector); }
        let has_zero = !((word & 0x7f7f_7f7f_7f7f_7f7f) + 0x7f7f_7f7f_7f7f_7f7f | word | 0x7f7f_7f7f_7f7f_7f7f);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(word == little(chunk@));
            assert(has_zero == marks(word));
            assert forall|i: int| 0 <= i < 8 implies chunk@[i] == #[trigger] bytes@[offset + i] by {}
        }
        if has_zero != 0 {
            let low = has_zero.trailing_zeros();
            #[cfg(verus_keep_ghost)]
            proof! {
                axiom_u64_trailing_zeros(has_zero);
                first_mark(chunk@, low as u64);
                let head = bytes@.take(offset + (low / 8) as int);
                assert forall|i: int| 0 <= i < head.len() implies #[trigger] head[i] != 0 by {
                    if i < offset {
                        assert(head[i] == bytes@.take(offset as int)[i]);
                    } else {
                        assert(head[i] == chunk@.take((low / 8) as int)[i - offset]);
                    }
                }
            }
            return Some(offset + (low / 8) as usize);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            marked_words(chunk@);
            let head = bytes@.take(offset + 8);
            assert forall|i: int| 0 <= i < head.len() implies #[trigger] head[i] != 0 by {
                if i < offset { assert(head[i] == bytes@.take(offset as int)[i]); } else { assert(head[i] == chunk@[i - offset]); }
            }
        }
        offset += 8;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant offset <= bytes@.len(), whole(bytes@.take(offset as int)),
        decreases bytes@.len() - offset,
    ))]
    while offset < bytes.len() {
        if bytes[offset] == 0 { return Some(offset); }
        #[cfg(verus_keep_ghost)]
        proof! {
            let head = bytes@.take(offset + 1);
            assert forall|i: int| 0 <= i < head.len() implies #[trigger] head[i] != 0 by {
                if i < offset { assert(head[i] == bytes@.take(offset as int)[i]); }
            }
        }
        offset += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(offset as int) =~= bytes@); }
    None
}

/// What precedes the first zero byte of `key`, the byte after that zero, and what follows both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((before, mark, rest)) ==> whole(before@) && key@ == before@ + (seq![0u8, mark] + rest@),
        out is None ==> component_of(key@) is None,
))]
#[inline]
fn split_zero(key: &[u8]) -> Option<(&[u8], u8, &[u8])> {
    let Some(at) = find_zero(key) else {
        #[cfg(verus_keep_ghost)]
        proof! { unended(key@); }
        return None;
    };
    if key.len() - at < 2 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < key@.len() - 1 implies #[trigger] key@[i] != 0 by {
                assert(key@.take(at as int)[i] == key@[i]);
            }
            unended(key@);
        }
        return None;
    }
    let (before, mark, rest) = (&key[0..at], key[at + 1], &key[at + 2..]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(before@ =~= key@.take(at as int));
        assert(key@ =~= before@ + (seq![0u8, mark] + rest@));
    }
    Some((before, mark, rest))
}

/// Validate and skip an escaped component without materializing its bytes,
/// returning its decoded byte length alongside the remainder of `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((len, rest)) ==> component_of(key@) is Some
            && len as nat == component_of(key@).unwrap().0.len()
            && rest@ == component_of(key@).unwrap().1,
        out is None ==> component_of(key@) is None,
))]
#[inline]
pub fn split_ordered_component_len(key: &[u8]) -> Option<(usize, &[u8])> {
    let mut left = key;
    let mut len: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            component_of(key@) is Some <==> component_of(left@) is Some,
            component_of(key@) is Some ==> component_of(key@).unwrap().1 == component_of(left@).unwrap().1,
            component_of(key@) is Some ==> len + component_of(left@).unwrap().0.len() == component_of(key@).unwrap().0.len(),
            len <= key@.len() - left@.len(),
        decreases left@.len(),
    ))]
    loop {
        let Some((before, mark, rest)) = split_zero(left) else { return None };
        #[cfg(verus_keep_ghost)]
        proof! {
            run_read(before@, seq![0u8, mark] + rest@);
            marked_read(mark, rest@);
        }
        len += before.len();
        if mark == 1 { return Some((len, rest)); }
        if mark != 0xFF { return None; }
        len += 1;
        left = rest;
    }
}

/// Validate and skip an escaped component without materializing its bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rest) ==> component_of(key@) is Some && rest@ == component_of(key@).unwrap().1,
        out is None ==> component_of(key@) is None,
))]
#[inline]
pub fn skip_ordered_component(key: &[u8]) -> Option<&[u8]> {
    let mut left = key;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            component_of(key@) is Some <==> component_of(left@) is Some,
            component_of(key@) is Some ==> component_of(key@).unwrap().1 == component_of(left@).unwrap().1,
        decreases left@.len(),
    ))]
    loop {
        let Some((before, mark, rest)) = split_zero(left) else { return None };
        #[cfg(verus_keep_ghost)]
        proof! {
            run_read(before@, seq![0u8, mark] + rest@);
            marked_read(mark, rest@);
        }
        if mark == 1 { return Some(rest); }
        if mark != 0xFF { return None; }
        left = rest;
    }
}

/// The component an ordered form names, borrowing when unescaped, and what follows it in the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((component, rest)) ==> component_of(key@) == Some((component@, rest@)),
        out is None ==> component_of(key@) is None,
        out matches Some((component, _)) ==> (component is Borrowed <==> whole(component@)),
))]
#[inline]
pub fn split_ordered_component_cow(key: &[u8]) -> Option<(Cow<'_, [u8]>, &[u8])> {
    let Some((first, mark, rest)) = split_zero(key) else { return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        run_read(first@, seq![0u8, mark] + rest@);
        marked_read(mark, rest@);
        assert(first@ + Seq::<u8>::empty() =~= first@);
    }
    if mark == 1 { return Some((Cow::Borrowed(first), rest)); }
    if mark != 0xFF { return None; }
    match split_ordered_component_escaped(first, rest) {
        Some((component, rest)) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(component@[first@.len() as int] == 0); }
            Some((Cow::Owned(component), rest))
        }
        None => None,
    }
}

/// The component an ordered form names, and what follows it in the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures viewed(out) == component_of(key@)))]
#[inline]
pub fn split_ordered_component(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let Some((first, mark, rest)) = split_zero(key) else { return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        run_read(first@, seq![0u8, mark] + rest@);
        marked_read(mark, rest@);
        assert(first@ + Seq::<u8>::empty() =~= first@);
    }
    if mark == 1 {
        let mut component = Vec::with_capacity(first.len());
        component.extend_from_slice(first);
        #[cfg(verus_keep_ghost)]
        proof! { assert(component@ =~= first@); }
        return Some((component, rest));
    }
    if mark != 0xFF { return None; }
    split_ordered_component_escaped(first, rest)
}

/// The component that starts with `first` and an escaped zero, and goes on in `rest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        viewed(out) == after(first@, after(seq![0u8], component_of(rest@))),
        out matches Some((component, _)) ==> component@.len() > first@.len() && component@[first@.len() as int] == 0,
))]
#[cold]
fn split_ordered_component_escaped<'a>(first: &[u8], rest: &'a [u8]) -> Option<(Vec<u8>, &'a [u8])> {
    let mut component = Vec::with_capacity(first.len().saturating_add(16));
    component.extend_from_slice(first);
    component.push(0);
    let mut left = rest;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(component@ =~= first@ + seq![0u8]);
        if component_of(rest@) is Some {
            let more = component_of(rest@).unwrap().0;
            assert(first@ + (seq![0u8] + more) =~= component@ + more);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            component@.len() > first@.len(),
            component@[first@.len() as int] == 0,
            after(first@, after(seq![0u8], component_of(rest@))) == after(component@, component_of(left@)),
        decreases left@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = component@; }
        let Some((run, mark, next)) = split_zero(left) else { return None };
        #[cfg(verus_keep_ghost)]
        proof! {
            run_read(run@, seq![0u8, mark] + next@);
            marked_read(mark, next@);
        }
        component.extend_from_slice(run);
        if mark == 1 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(held + (run@ + Seq::<u8>::empty()) =~= component@); }
            return Some((component, next));
        }
        if mark != 0xFF { return None; }
        component.push(0);
        #[cfg(verus_keep_ghost)]
        proof! {
            if component_of(next@) is Some {
                let more = component_of(next@).unwrap().0;
                assert(held + (run@ + (seq![0u8] + more)) =~= component@ + more);
            }
        }
        left = next;
    }
}
