//! Quoted identifiers over bytes: `quote` writes one, `read_quoted` reads one back.
//!
//! A quoted identifier is `"`, the identifier with every `"` doubled, and `"`.
//! `read_quoted` reads it back exactly, whatever follows it, unless what follows starts with `"`
//! (Verus area `sql_ident`, `round_trip`). A qualified name puts `.`, a space or nothing after each part.
//! `"` is one byte and never part of a longer UTF-8 sequence, so both keep UTF-8 text valid.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const QUOTE: u8 = b'"';

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes one identifier byte is written as.
pub open spec fn escape(byte: u8) -> Seq<u8> {
    if byte == QUOTE { seq![QUOTE, QUOTE] } else { seq![byte] }
}

/// An identifier with every `"` doubled.
#[verifier::opaque]
pub open spec fn escaped(ident: Seq<u8>) -> Seq<u8>
    decreases ident.len(),
{
    if ident.len() == 0 { Seq::empty() } else { escape(ident[0]) + escaped(ident.drop_first()) }
}

pub open spec fn quoted(ident: Seq<u8>) -> Seq<u8> {
    seq![QUOTE] + escaped(ident) + seq![QUOTE]
}

/// Reading the body of a quoted identifier, after its opening quote: the identifier, and the bytes read,
/// closing quote included. `None` when no closing quote comes.
#[verifier::opaque]
pub open spec fn body(text: Seq<u8>) -> Option<(Seq<u8>, nat)>
    decreases text.len(),
{
    if text.len() == 0 {
        None
    } else if text[0] != QUOTE {
        match body(text.drop_first()) {
            Some(read) => Some((seq![text[0]] + read.0, read.1 + 1)),
            None => None,
        }
    } else if text.len() >= 2 && text[1] == QUOTE {
        match body(text.subrange(2, text.len() as int)) {
            Some(read) => Some((seq![QUOTE] + read.0, read.1 + 2)),
            None => None,
        }
    } else {
        Some((Seq::empty(), 1))
    }
}

/// The result of a body read so far, `name` and `done` bytes, followed by the read of the rest.
pub open spec fn continued(name: Seq<u8>, done: nat, rest: Option<(Seq<u8>, nat)>) -> Option<(Seq<u8>, nat)> {
    match rest {
        Some(read) => Some((name + read.0, done + read.1)),
        None => None,
    }
}

pub proof fn escaped_push(ident: Seq<u8>, byte: u8)
    ensures escaped(ident.push(byte)) == escaped(ident) + escape(byte),
    decreases ident.len(),
{
    reveal(escaped);
    assert(ident.push(byte)[0] == if ident.len() == 0 { byte } else { ident[0] });
    if ident.len() == 0 {
        assert(ident.push(byte).drop_first() =~= Seq::<u8>::empty());
        assert(escaped(Seq::<u8>::empty()) == Seq::<u8>::empty());
        assert(escaped(ident) == Seq::<u8>::empty());
        assert(escaped(ident.push(byte)) =~= escaped(ident) + escape(byte));
    } else {
        assert(ident.push(byte).drop_first() =~= ident.drop_first().push(byte));
        escaped_push(ident.drop_first(), byte);
        assert(escaped(ident.push(byte)) =~= escaped(ident) + escape(byte));
    }
}

/// The round trip: the body of a quoted identifier reads back the identifier and stops at its closing quote,
/// whatever follows that does not start with `"`.
pub proof fn round_trip(ident: Seq<u8>, rest: Seq<u8>)
    requires rest.len() == 0 || rest[0] != QUOTE,
    ensures body(escaped(ident) + seq![QUOTE] + rest) == Some((ident, (escaped(ident).len() + 1) as nat)),
    decreases ident.len(),
{
    reveal(escaped);
    reveal(body);
    let text = escaped(ident) + seq![QUOTE] + rest;
    if ident.len() == 0 {
        assert(escaped(ident) == Seq::<u8>::empty());
        assert(text =~= seq![QUOTE] + rest);
        assert(text[0] == QUOTE);
        assert(text.len() < 2 || text[1] != QUOTE);
        assert(ident =~= Seq::<u8>::empty());
    } else {
        let tail = escaped(ident.drop_first()) + seq![QUOTE] + rest;
        round_trip(ident.drop_first(), rest);
        if ident[0] == QUOTE {
            assert(text =~= seq![QUOTE, QUOTE] + tail);
            assert(text.subrange(2, text.len() as int) =~= tail);
            assert(seq![QUOTE] + ident.drop_first() =~= ident);
        } else {
            assert(text =~= seq![ident[0]] + tail);
            assert(text.drop_first() =~= tail);
            assert(seq![ident[0]] + ident.drop_first() =~= ident);
        }
    }
}

}

/// `ident` quoted: `"`, its bytes with every `"` doubled, `"`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == quoted(ident@),
))]
pub fn quote(ident: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(QUOTE);
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ident@.subrange(0, 0) =~= Seq::<u8>::empty());
        assert(escaped(Seq::<u8>::empty()) == Seq::<u8>::empty()) by { reveal(escaped); }
        assert(out@ =~= seq![QUOTE] + escaped(ident@.subrange(0, 0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ident.len(),
            out@ == seq![QUOTE] + escaped(ident@.subrange(0, i as int)),
        decreases ident.len() - i,
    ))]
    while i < ident.len() {
        let byte = ident[i];
        if byte == QUOTE {
            out.push(QUOTE);
        }
        out.push(byte);
        #[cfg(verus_keep_ghost)]
        proof! {
            escaped_push(ident@.subrange(0, i as int), byte);
            assert(ident@.subrange(0, i as int).push(byte) =~= ident@.subrange(0, i as int + 1));
            assert(out@ =~= seq![QUOTE] + escaped(ident@.subrange(0, i as int + 1)));
        }
        i += 1;
    }
    out.push(QUOTE);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ident@.subrange(0, i as int) =~= ident@);
        assert(out@ =~= quoted(ident@));
    }
    out
}

/// Reads the quoted identifier whose body starts at `start`, just after its opening quote:
/// the identifier, with `""` read as `"`, and the position just after its closing quote.
/// `None` when no closing quote comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= text.len(),
    ensures
        match body(text@.subrange(start as int, text@.len() as int)) {
            Some(read) => out matches Some((name, end)) && name@ == read.0 && end == start + read.1,
            None => out is None,
        },
))]
pub fn read_quoted(text: &[u8], start: usize) -> Option<(Vec<u8>, usize)> {
    let mut name = Vec::new();
    let mut i = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= i <= text.len(),
            body(text@.subrange(start as int, text@.len() as int))
                == continued(name@, (i - start) as nat, body(text@.subrange(i as int, text@.len() as int))),
        decreases text.len() - i,
    ))]
    while i < text.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(body); }
        let byte = text[i];
        if byte != QUOTE {
            #[cfg(verus_keep_ghost)]
            proof! {
                let here = text@.subrange(i as int, text@.len() as int);
                assert(here.drop_first() =~= text@.subrange(i as int + 1, text@.len() as int));
                assert(name@.push(byte) =~= name@ + seq![byte]);
                match body(here.drop_first()) {
                    Some(read) => assert(name@ + (seq![byte] + read.0) =~= name@.push(byte) + read.0),
                    None => {},
                }
            }
            name.push(byte);
            i += 1;
        } else if i + 1 < text.len() && text[i + 1] == QUOTE {
            #[cfg(verus_keep_ghost)]
            proof! {
                let here = text@.subrange(i as int, text@.len() as int);
                assert(here.subrange(2, here.len() as int) =~= text@.subrange(i as int + 2, text@.len() as int));
                assert(name@.push(QUOTE) =~= name@ + seq![QUOTE]);
                match body(here.subrange(2, here.len() as int)) {
                    Some(read) => assert(name@ + (seq![QUOTE] + read.0) =~= name@.push(QUOTE) + read.0),
                    None => {},
                }
            }
            name.push(QUOTE);
            i += 2;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                let here = text@.subrange(i as int, text@.len() as int);
                assert(here[0] == QUOTE);
                assert(here.len() < 2 || here[1] != QUOTE);
                assert(name@ + Seq::<u8>::empty() =~= name@);
            }
            return Some((name, i + 1));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(body(text@.subrange(i as int, text@.len() as int)) == None) by { reveal(body); }
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_quoted_identifier_reads_back() {
        for ident in [&b""[..], &b"a"[..], &b"\""[..], &b"a\"\"b"[..], &b"a.b c"[..]] {
            let mut text = quote(ident);
            text.extend_from_slice(b".next");
            assert_eq!(read_quoted(&text, 1), Some((ident.to_vec(), quote(ident).len())));
        }
        assert_eq!(read_quoted(b"\"open", 1), None);
    }
}
