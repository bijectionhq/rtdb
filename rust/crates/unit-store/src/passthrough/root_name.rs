//! The names of the root objects of a database, under its directory.
//!
//! A name says at which position a root lies, who published it and which catalog and bytes it has. Readers take these from the
//! name alone, also where the object is damaged or gone. So a name is read back as exactly what it was written from, and a text
//! that no writer gives names no root. The Verus area `root_name` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::{decimal20, ordered_hex::fixed};
#[cfg(verus_keep_ghost)]
use rtdb_value::decimal20::{digits, number, spelled};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::is_ascii_spec_bytes, utf8::{self, encode_utf8}};

/// What the name of a root object says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootName {
    /// The one root that a database is born with. Its name is below every root that a writer can name.
    Birth,
    /// A copy of the birth root whose object does not open, stored by the holder of the head's `version`.
    BirthCopy { version: u64 },
    /// A root that the writer `publisher` cut at `position`, with the digests of its catalog and of its bytes.
    Own { position: u64, publisher: u64, catalog: [u8; 32], digest: [u8; 32] },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn place(first: u64, second: u64) -> Seq<u8> { digits(first as int, 20).push(47u8) + digits(second as int, 20) }

/// `birth`, the last part of the name of a copy.
pub open spec fn copy_mark() -> Seq<u8> { seq![98u8, 105, 114, 116, 104] }

pub open spec fn identity(catalog: Seq<u8>, digest: Seq<u8>) -> Seq<u8> { fixed::hex(catalog).push(45u8) + fixed::hex(digest) }

/// The text of a name.
pub open spec fn text_of(name: RootName) -> Seq<u8> {
    match name {
        RootName::Birth => place(0, 0),
        RootName::BirthCopy { version } => place(0, version).push(47u8) + copy_mark(),
        RootName::Own { position, publisher, catalog, digest } => place(position, publisher).push(47u8) + identity(catalog@, digest@),
    }
}

spec fn numeral(text: Seq<u8>) -> bool { text.len() == 20 && spelled(text) && number(text) <= u64::MAX }

spec fn all_hex(text: Seq<u8>) -> bool { forall|i: int| 0 <= i < text.len() ==> fixed::valid(#[trigger] text[i]) }

/// The texts that name a root.
pub closed spec fn shaped(text: Seq<u8>) -> bool {
    let rest = text.skip(42);
    &&& 41 <= text.len() && text[20] == 47
    &&& numeral(text.subrange(0, 20)) && numeral(text.subrange(21, 41))
    &&& if text.len() == 41 {
        number(text.subrange(0, 20)) == 0 && number(text.subrange(21, 41)) == 0
    } else {
        text[41] == 47 && if rest == copy_mark() { number(text.subrange(0, 20)) == 0 } else {
            rest.len() == 129 && rest[64] == 45 && all_hex(rest.take(64)) && all_hex(rest.skip(65))
        }
    }
}

proof fn a_place_is_two_numbers(first: u64, second: u64, rest: Seq<u8>)
    ensures ({
        let text = place(first, second) + rest;
        &&& text.len() == 41 + rest.len() && text[20] == 47
        &&& text.subrange(0, 20) == digits(first as int, 20) && text.subrange(21, 41) == digits(second as int, 20)
        &&& numeral(text.subrange(0, 20)) && number(text.subrange(0, 20)) == first
        &&& numeral(text.subrange(21, 41)) && number(text.subrange(21, 41)) == second
    }),
{
    decimal20::text_of_a_number(first);
    decimal20::text_of_a_number(second);
    let text = place(first, second) + rest;
    assert(text.subrange(0, 20) =~= digits(first as int, 20));
    assert(text.subrange(21, 41) =~= digits(second as int, 20));
}

proof fn an_identity_is_two_digests(catalog: Seq<u8>, digest: Seq<u8>)
    requires catalog.len() == 32, digest.len() == 32,
    ensures ({
        let text = identity(catalog, digest);
        &&& text.len() == 129 && text[64] == 45
        &&& text.take(64) == fixed::hex(catalog) && text.skip(65) == fixed::hex(digest)
        &&& all_hex(text.take(64)) && all_hex(text.skip(65))
    }),
{
    fixed::width(catalog);
    fixed::width(digest);
    let text = identity(catalog, digest);
    assert(text.take(64) =~= fixed::hex(catalog));
    assert(text.skip(65) =~= fixed::hex(digest));
}

/// Every name that is written is one that is read.
pub proof fn a_name_is_shaped(name: RootName)
    ensures shaped(text_of(name)),
{
    let text = text_of(name);
    match name {
        RootName::Birth => {
            a_place_is_two_numbers(0, 0, Seq::empty());
            assert(text =~= place(0, 0) + Seq::empty());
        }
        RootName::BirthCopy { version } => {
            a_place_is_two_numbers(0, version, seq![47u8] + copy_mark());
            assert(text =~= place(0, version) + (seq![47u8] + copy_mark()));
            assert(text.skip(42) =~= copy_mark());
        }
        RootName::Own { position, publisher, catalog, digest } => {
            let rest = identity(catalog@, digest@);
            a_place_is_two_numbers(position, publisher, seq![47u8] + rest);
            an_identity_is_two_digests(catalog@, digest@);
            assert(text =~= place(position, publisher) + (seq![47u8] + rest));
            assert(text.skip(42) =~= rest);
            assert(rest.len() != copy_mark().len());
        }
    }
}

/// Two names with one text are one name.
pub proof fn one_name(one: RootName, other: RootName)
    requires text_of(one) == text_of(other),
    ensures one == other,
{
    let text = text_of(one);
    let parts = |name: RootName| match name {
        RootName::Birth => (0u64, 0u64, Seq::<u8>::empty()),
        RootName::BirthCopy { version } => (0u64, version, seq![47u8] + copy_mark()),
        RootName::Own { position, publisher, catalog, digest } => (position, publisher, seq![47u8] + identity(catalog@, digest@)),
    };
    let (mine, its) = (parts(one), parts(other));
    assert(text =~= place(mine.0, mine.1) + mine.2);
    assert(text =~= place(its.0, its.1) + its.2);
    a_place_is_two_numbers(mine.0, mine.1, mine.2);
    a_place_is_two_numbers(its.0, its.1, its.2);
    assert(mine.2 =~= text.skip(41));
    assert(its.2 =~= text.skip(41));
    if let RootName::Own { catalog, digest, .. } = one { an_identity_is_two_digests(catalog@, digest@); }
    if let RootName::Own { catalog, digest, .. } = other { an_identity_is_two_digests(catalog@, digest@); }
    if let (RootName::Own { catalog, digest, .. }, RootName::Own { catalog: its_catalog, digest: its_digest, .. }) = (one, other) {
        assert(mine.2.skip(1) =~= identity(catalog@, digest@));
        assert(its.2.skip(1) =~= identity(its_catalog@, its_digest@));
        fixed::equal_bytes(catalog@, its_catalog@);
        fixed::equal_bytes(digest@, its_digest@);
        assert(catalog =~= its_catalog);
        assert(digest =~= its_digest);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures encode_utf8(final(out)@) == encode_utf8(old(out)@) + digits(value as int, 20),
))]
fn push_number(out: &mut String, value: u64) {
    let text = decimal20::encode(value);
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        decimal20::text_of_a_number(value);
        assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + text@.take(0));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 20, spelled(text@), encode_utf8(out@) == encode_utf8(old(out)@) + text@.take(i as int),
        decreases 20 - i,
    ))]
    while i < 20 {
        let byte = text[i];
        #[cfg(verus_keep_ghost)]
        let before = verus_exec_expr!(Ghost(out@));
        out.push(byte as char);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(48 <= text@[i as int] <= 57);
            fixed::ascii_push(before@, byte);
            assert(encode_utf8(out@) =~= encode_utf8(old(out)@) + text@.take(i as int + 1));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.take(20) =~= text@); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures encode_utf8(out@) == place(first, second)))]
fn write_place(first: u64, second: u64) -> String {
    let mut out = String::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= Seq::<char>::empty());
        assert(encode_utf8(out@) =~= Seq::<u8>::empty());
    }
    push_number(&mut out, first);
    #[cfg(verus_keep_ghost)]
    let before = verus_exec_expr!(Ghost(out@));
    out.push('/');
    #[cfg(verus_keep_ghost)]
    proof! {
        fixed::ascii_push(before@, 47u8);
        assert(encode_utf8(out@) =~= digits(first as int, 20).push(47u8));
    }
    push_number(&mut out, second);
    out
}

/// The text of `name`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures encode_utf8(out@) == text_of(*name)))]
pub fn write(name: &RootName) -> String {
    match name {
        RootName::Birth => write_place(0, 0),
        RootName::BirthCopy { version } => {
            let mut out = write_place(0, *version);
            #[cfg(verus_keep_ghost)]
            let before = verus_exec_expr!(Ghost(out@));
            out.push_str("/birth");
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal_strlit("/birth");
                is_ascii_spec_bytes("/birth");
                utf8::encode_utf8_concat(before@, "/birth"@);
                assert(encode_utf8("/birth"@) =~= seq![47u8, 98, 105, 114, 116, 104]);
                assert(encode_utf8(out@) =~= text_of(*name));
            }
            out
        }
        RootName::Own { position, publisher, catalog, digest } => {
            let mut out = write_place(*position, *publisher);
            #[cfg(verus_keep_ghost)]
            let before = verus_exec_expr!(Ghost(out@));
            out.push('/');
            #[cfg(verus_keep_ghost)]
            proof! { fixed::ascii_push(before@, 47u8); }
            fixed::append(&mut out, catalog);
            #[cfg(verus_keep_ghost)]
            let before = verus_exec_expr!(Ghost(out@));
            out.push('-');
            #[cfg(verus_keep_ghost)]
            proof! { fixed::ascii_push(before@, 45u8); }
            fixed::append(&mut out, digest);
            #[cfg(verus_keep_ghost)]
            proof! { assert(encode_utf8(out@) =~= text_of(*name)); }
            out
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rest@ == copy_mark())))]
fn marks_a_copy(rest: &[u8]) -> bool {
    let out = rest.len() == 5 && rest[0] == b'b' && rest[1] == b'i' && rest[2] == b'r' && rest[3] == b't' && rest[4] == b'h';
    #[cfg(verus_keep_ghost)]
    proof! { if out { assert(rest@ =~= copy_mark()); } }
    out
}

/// What the name `text` says, or none where it names no root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == shaped(text@), out matches Some(name) ==> text@ == text_of(name),
))]
pub fn read(text: &[u8]) -> Option<RootName> {
    if text.len() < 41 || text[20] != b'/' { return None; }
    let (first, second) = (&text[..20], &text[21..41]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first@ =~= text@.subrange(0, 20));
        assert(second@ =~= text@.subrange(21, 41));
    }
    let Some(position) = decimal20::parse(first) else { return None; };
    let Some(publisher) = decimal20::parse(second) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! {
        decimal20::one_text(first@, position);
        decimal20::one_text(second@, publisher);
        assert(text@.take(41) =~= place(position, publisher));
    }
    if text.len() == 41 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(text@.take(41) =~= text@); }
        return if position == 0 && publisher == 0 { Some(RootName::Birth) } else { None };
    }
    if text[41] != b'/' { return None; }
    let rest = &text[42..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(rest@ =~= text@.skip(42));
        assert(text@ =~= place(position, publisher).push(47u8) + rest@);
    }
    if marks_a_copy(rest) {
        return if position == 0 { Some(RootName::BirthCopy { version: publisher }) } else { None };
    }
    if rest.len() != 129 || rest[64] != b'-' { return None; }
    let (catalog, digest) = (&rest[..64], &rest[65..]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(catalog@ =~= rest@.take(64));
        assert(digest@ =~= rest@.skip(65));
        assert(rest@ =~= catalog@.push(45u8) + digest@);
    }
    let Some(catalog) = fixed::decode_bytes::<32>(catalog) else { return None; };
    let Some(digest) = fixed::decode_bytes::<32>(digest) else { return None; };
    Some(RootName::Own { position, publisher, catalog, digest })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_name_reads_back_as_what_it_was_written_from() {
        let own = RootName::Own { position: 7, publisher: u64::MAX, catalog: [0xab; 32], digest: [1; 32] };
        assert_eq!(write(&RootName::Birth), format!("{:020}/{:020}", 0, 0));
        assert_eq!(write(&RootName::BirthCopy { version: 9 }), format!("{:020}/{:020}/birth", 0, 9));
        assert_eq!(write(&own), format!("{:020}/{}/{}-{}", 7, u64::MAX, "ab".repeat(32), "01".repeat(32)));
        for name in [RootName::Birth, RootName::BirthCopy { version: 0 }, RootName::BirthCopy { version: 9 }, own] {
            assert_eq!(read(write(&name).as_bytes()), Some(name));
        }
        let text = write(&own);
        for wrong in [
            String::new(), format!("{:020}/{:020}", 0, 1), format!("{:020}/{:020}/birth", 1, 0), format!("{:020}/{:020}/", 0, 0),
            format!("{text}0"), text.to_uppercase(), text.replace('-', "/"), text.replacen('/', "-", 1), text[1..].to_owned(),
        ] {
            assert_eq!(read(wrong.as_bytes()), None, "{wrong}");
        }
    }
}
