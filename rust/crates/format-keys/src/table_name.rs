//! The names of trie files, of their groups and packs, and of the artefacts derived from them.
//!
//! A name is `l<level>-r<date>[-p<part>]-b<through>[-s<ordinal>][-e<epoch>]`, for a group with `g` in place of `l`, and for a
//! pack `pack` and its members, each behind `~`. The spec functions give the text of a place and what stands behind it. The
//! writer gives that text. A reader takes nothing else, and takes every text that the writer gives. So a name reads back,
//! and two places never share one: a file that took the name of another would replace its rows.
//! `verification/verus/table_name` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::{
    key_number::{
        a_numeral_is_plain, all_digits, counted, counts, digits_are_below, number, numeral, padded, padded_digits_count,
        small_powers,
    },
    trie_place::bucketed,
};
use crate::key_number::{
    digits_end, digits_start, push_counted, push_numeral, push_padded, read_counted, read_numeral, read_padded,
};

/// The first byte of the name of a trie.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const TRIE: u8 = b'l';

/// The first byte of the name of a group.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const GROUP: u8 = b'g';

/// The year, month and day of a date.
pub type Date = (u32, u32, u32);

/// What the name of a trie or of a group says.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Place {
    pub level: u64,
    pub date: Option<Date>,
    pub part: Vec<u8>,
    pub through: u64,
    pub ordinal: u64,
    pub epoch: u64,
}

/// What an artefact is derived from.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Owner { Trie(Place), Group(Place), Pack(Vec<Place>) }

/// What the name of an artefact says. The kind and the encoding are the bytes of the name between two places in it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Artefact {
    pub owner: Owner,
    pub kind: (usize, usize),
    pub ordinal: u32,
    pub encoding: (usize, usize),
    pub version: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A [`Place`] by its values.
pub ghost struct Named {
    pub level: u64,
    pub date: Option<Date>,
    pub part: Seq<u8>,
    pub through: u64,
    pub ordinal: u64,
    pub epoch: u64,
}

pub ghost enum Owned { Trie(Named), Group(Named), Pack(Seq<Named>) }

impl Place {
    pub open spec fn says(self) -> Named {
        Named {
            level: self.level, date: self.date, part: self.part@, through: self.through, ordinal: self.ordinal, epoch: self.epoch,
        }
    }
}

pub open spec fn all_say(places: Seq<Place>) -> Seq<Named> { Seq::new(places.len(), |i: int| places[i].says()) }

impl Owner {
    pub open spec fn says(self) -> Owned {
        match self {
            Owner::Trie(place) => Owned::Trie(place.says()),
            Owner::Group(place) => Owned::Group(place.says()),
            Owner::Pack(places) => Owned::Pack(all_say(places@)),
        }
    }
}

/// A date with a year of at most nine digits.
pub open spec fn dated(date: Date) -> bool { date.0 <= 999_999_999 && date.1 < 100 && date.2 < 100 }

/// A place that a name can say.
pub open spec fn nameable(named: Named) -> bool {
    bucketed(named.part) && (named.date matches Some(date) ==> dated(date))
}

pub open spec fn all_nameable(named: Seq<Named>) -> bool {
    forall|i: int| 0 <= i < named.len() ==> nameable(#[trigger] named[i])
}

pub open spec fn owner_nameable(owned: Owned) -> bool {
    match owned {
        Owned::Trie(named) => nameable(named),
        Owned::Group(named) => nameable(named),
        Owned::Pack(named) => all_nameable(named),
    }
}

/// A year has at least four digits.
pub open spec fn year_text(year: u32) -> Seq<u8> {
    if year < 10_000 { padded(year as int, 4) } else { numeral(year as int, false) }
}

pub open spec fn day_text(date: Date) -> Seq<u8> {
    year_text(date.0) + (padded(date.1 as int, 2) + padded(date.2 as int, 2))
}

pub open spec fn date_text(date: Option<Date>) -> Seq<u8> {
    match date { Some(date) => day_text(date), None => seq![99u8] }
}

/// The buckets of a part as digits.
pub open spec fn bucket_text(part: Seq<u8>) -> Seq<u8> { Seq::new(part.len(), |i: int| (48 + part[i]) as u8) }

pub open spec fn part_text(part: Seq<u8>) -> Seq<u8> {
    if part.len() == 0 { Seq::empty() } else { seq![45u8, 112u8] + bucket_text(part) }
}

/// A number that a name leaves out where it is zero.
pub open spec fn optional(mark: u8, value: u64) -> Seq<u8> {
    if value == 0 { Seq::empty() } else { seq![45u8, mark] + counted(value) }
}

pub open spec fn from_epoch(named: Named, rest: Seq<u8>) -> Seq<u8> { optional(101, named.epoch) + rest }

pub open spec fn from_ordinal(named: Named, rest: Seq<u8>) -> Seq<u8> { optional(115, named.ordinal) + from_epoch(named, rest) }

pub open spec fn from_through(named: Named, rest: Seq<u8>) -> Seq<u8> {
    seq![45u8, 98u8] + (counted(named.through) + from_ordinal(named, rest))
}

pub open spec fn from_part(named: Named, rest: Seq<u8>) -> Seq<u8> { part_text(named.part) + from_through(named, rest) }

pub open spec fn from_date(named: Named, rest: Seq<u8>) -> Seq<u8> {
    seq![45u8, 114u8] + (date_text(named.date) + from_part(named, rest))
}

/// The name of a place behind `lead`, and then `rest`.
pub open spec fn place_text(lead: u8, named: Named, rest: Seq<u8>) -> Seq<u8> {
    seq![lead] + (counted(named.level) + from_date(named, rest))
}

#[verifier::opaque]
pub open spec fn members_text(named: Seq<Named>, rest: Seq<u8>) -> Seq<u8>
    decreases named.len(),
{
    if named.len() == 0 { rest } else { seq![126u8] + place_text(108, named[0], members_text(named.drop_first(), rest)) }
}

pub open spec fn owner_text(owned: Owned, rest: Seq<u8>) -> Seq<u8> {
    match owned {
        Owned::Trie(named) => place_text(108, named, rest),
        Owned::Group(named) => place_text(103, named, rest),
        Owned::Pack(named) => seq![112u8, 97u8, 99u8, 107u8] + members_text(named, rest),
    }
}

/// A text that goes on after a place does not go on with a dash, which would belong to the place.
pub open spec fn stops(rest: Seq<u8>) -> bool { rest.len() == 0 || rest[0] != 45 }

/// Nor after an owner with the mark of another member.
pub open spec fn ends(rest: Seq<u8>) -> bool { rest.len() == 0 || (rest[0] != 45 && rest[0] != 126) }

pub open spec fn starts(rest: Seq<u8>, mark: u8) -> bool { rest.len() >= 2 && rest[0] == 45 && rest[1] == mark }

pub open spec fn magnitude(version: i64) -> int { if version < 0 { -(version as int) } else { version as int } }

pub open spec fn signed_text(version: i64) -> Seq<u8> {
    if version < 0 { seq![45u8] + numeral(magnitude(version), false) } else { numeral(magnitude(version), false) }
}

/// `-v<version>.bin`
pub open spec fn version_text(version: i64) -> Seq<u8> {
    seq![45u8, 118u8] + (signed_text(version) + seq![46u8, 98u8, 105u8, 110u8])
}

/// `/<kind>/<ordinal>~<encoding>-v<version>.bin`
pub open spec fn file_text(kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64) -> Seq<u8> {
    seq![47u8] + (kind + (seq![47u8] + (numeral(ordinal as int, false) + (seq![126u8] + (encoding + version_text(version))))))
}

pub open spec fn artefact_text(owned: Owned, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64) -> Seq<u8> {
    owner_text(owned, file_text(kind, ordinal, encoding, version))
}

/// A component of a path: it has no slash, and there is one.
pub open spec fn component(text: Seq<u8>) -> bool { text.len() > 0 && forall|i: int| 0 <= i < text.len() ==> #[trigger] text[i] != 47 }

/// What stands behind the text up to `at`, and that no other text could stand there.
proof fn behind(text: Seq<u8>, at: int, own: Seq<u8>, rest: Seq<u8>)
    requires 0 <= at <= text.len(), text.skip(at) == own + rest,
    ensures
        at + own.len() <= text.len(), text.subrange(at, at + own.len()) == own, text.skip(at + own.len()) == rest,
        forall|i: int| 0 <= i < own.len() ==> text[at + i] == #[trigger] own[i],
        forall|i: int| 0 <= i < rest.len() ==> text[at + own.len() + i] == #[trigger] rest[i],
{
    let tail = text.skip(at);
    assert(tail.len() == own.len() + rest.len());
    assert forall|i: int| 0 <= i < own.len() implies text[at + i] == #[trigger] own[i] by { assert(tail[i] == own[i]); }
    assert forall|i: int| 0 <= i < rest.len() implies text[at + own.len() + i] == #[trigger] rest[i] by {
        assert(tail[own.len() + i] == rest[i]);
    }
    assert(text.subrange(at, at + own.len()) =~= own);
    assert(text.skip(at + own.len()) =~= rest);
}

/// The other way: a piece that stands at `at` is followed by the text behind it.
proof fn in_front(text: Seq<u8>, at: int, own: Seq<u8>)
    requires 0 <= at, at + own.len() <= text.len(), text.subrange(at, at + own.len()) == own,
    ensures text.skip(at) == own + text.skip(at + own.len()),
{
    assert forall|i: int| 0 <= i < own.len() implies text.skip(at)[i] == own[i] by {
        assert(text.subrange(at, at + own.len())[i] == own[i]);
    }
    assert(text.skip(at) =~= own + text.skip(at + own.len()));
}

proof fn a_year_has_four_digits(year: u32)
    requires year <= 999_999_999,
    ensures
        all_digits(year_text(year), false), year_text(year).len() >= 4, year_text(year).len() == 4 <==> year < 10_000,
        year < 10_000 ==> number(year_text(year), false) == year,
{
    small_powers();
    if year < 10_000 {
        padded_digits_count(year as int, 4);
    } else {
        let text = numeral(year as int, false);
        a_numeral_is_plain(year as int, false);
        digits_are_below(text);
        let size = text.len() as int;
        assert(size == 1 || size == 2 || size == 3 || size == 4 || size > 4);
    }
}

/// Where a date stands, its digits do, and the last four are the month and the day.
proof fn a_date_stands(text: Seq<u8>, at: int, date: Date, rest: Seq<u8>)
    requires 0 <= at <= text.len(), dated(date), text.skip(at) == day_text(date) + rest,
    ensures ({
        let (size, year) = (day_text(date).len() as int, year_text(date.0));
        &&& size == year.len() + 4 && at + size <= text.len() && text.skip(at + size) == rest
        &&& forall|i: int| at <= i < at + size ==> counts(#[trigger] text[i]) < 10
        &&& text.subrange(at, at + size - 4) == year
        &&& text.subrange(at + size - 4, at + size - 2) == padded(date.1 as int, 2)
        &&& text.subrange(at + size - 2, at + size) == padded(date.2 as int, 2)
    }),
{
    let (own, year, month, day) = (day_text(date), year_text(date.0), padded(date.1 as int, 2), padded(date.2 as int, 2));
    small_powers();
    a_year_has_four_digits(date.0);
    padded_digits_count(date.1 as int, 2);
    padded_digits_count(date.2 as int, 2);
    behind(text, at, own, rest);
    let size = own.len() as int;
    assert(own =~= year + month + day);
    assert forall|i: int| at <= i < at + size implies counts(#[trigger] text[i]) < 10 by {
        let k = i - at;
        assert(text[at + k] == own[k]);
        if k < year.len() { assert(own[k] == year[k]); }
        else if k < year.len() + 2 { assert(own[k] == month[k - year.len()]); }
        else { assert(own[k] == day[k - year.len() - 2]); }
    }
    assert forall|i: int| 0 <= i < size implies text[at + i] == own[i] by {}
    assert(text.subrange(at, at + size - 4) =~= year);
    assert(year.len() == size - 4);
    assert forall|i: int| 0 <= i < 2 implies text[at + size - 4 + i] == month[i] && text[at + size - 2 + i] == day[i] by {
        assert(own[size - 4 + i] == month[i]);
        assert(own[size - 2 + i] == day[i]);
    }
    assert(text.subrange(at + size - 4, at + size - 2) =~= month);
    assert(text.subrange(at + size - 2, at + size) =~= day);
}

/// `rest` behind a place is only added to its name.
proof fn a_place_goes_on(lead: u8, named: Named, rest: Seq<u8>)
    ensures place_text(lead, named, rest) == place_text(lead, named, Seq::empty()) + rest,
{
    let none = Seq::<u8>::empty();
    assert(from_epoch(named, rest) =~= from_epoch(named, none) + rest);
    assert(from_ordinal(named, rest) =~= from_ordinal(named, none) + rest);
    assert(from_through(named, rest) =~= from_through(named, none) + rest);
    assert(from_part(named, rest) =~= from_part(named, none) + rest);
    assert(from_date(named, rest) =~= from_date(named, none) + rest);
    assert(place_text(lead, named, rest) =~= place_text(lead, named, none) + rest);
}

/// One member more stands behind those before it.
proof fn one_more_member(named: Seq<Named>, next: Named, rest: Seq<u8>)
    ensures members_text(named.push(next), rest) == members_text(named, seq![126u8] + place_text(108, next, rest)),
    decreases named.len(),
{
    reveal(members_text);
    let all = named.push(next);
    if named.len() == 0 {
        assert(all.drop_first() =~= Seq::<Named>::empty());
        assert(members_text(all.drop_first(), rest) == rest);
    } else {
        assert(all.drop_first() =~= named.drop_first().push(next));
        one_more_member(named.drop_first(), next, rest);
    }
}

#[verifier::spinoff_prover]
proof fn members_go_on(named: Seq<Named>, rest: Seq<u8>)
    ensures members_text(named, rest) == members_text(named, Seq::empty()) + rest,
    decreases named.len(),
{
    reveal(members_text);
    let none = Seq::<u8>::empty();
    if named.len() == 0 {
        assert(rest =~= none + rest);
    } else {
        let (own, after) = (named[0], members_text(named.drop_first(), none));
        members_go_on(named.drop_first(), rest);
        a_place_goes_on(108, own, after + rest);
        a_place_goes_on(108, own, after);
        assert(members_text(named, rest) =~= members_text(named, none) + rest);
    }
}

proof fn an_owner_goes_on(owned: Owned, rest: Seq<u8>)
    ensures owner_text(owned, rest) == owner_text(owned, Seq::empty()) + rest,
{
    match owned {
        Owned::Trie(named) => a_place_goes_on(108, named, rest),
        Owned::Group(named) => a_place_goes_on(103, named, rest),
        Owned::Pack(named) => {
            members_go_on(named, rest);
            assert(owner_text(owned, rest) =~= owner_text(owned, Seq::empty()) + rest);
        }
    }
}

/// `named` and then `rest` stand at `at`.
pub open spec fn place_at(text: Seq<u8>, at: int, lead: u8, named: Named, rest: Seq<u8>) -> bool {
    nameable(named) && stops(rest) && text.skip(at) == place_text(lead, named, rest)
}

pub open spec fn members_at(text: Seq<u8>, at: int, named: Seq<Named>, rest: Seq<u8>) -> bool {
    all_nameable(named) && ends(rest) && text.skip(at) == members_text(named, rest)
}

pub open spec fn owner_at(text: Seq<u8>, at: int, owned: Owned, rest: Seq<u8>) -> bool {
    owner_nameable(owned) && ends(rest) && text.skip(at) == owner_text(owned, rest)
}

/// What stands behind the members of a pack.
proof fn members_stop(named: Seq<Named>, rest: Seq<u8>)
    requires ends(rest),
    ensures stops(members_text(named, rest)), named.len() > 0 ==> members_text(named, rest)[0] == 126,
{
    reveal(members_text);
}

/// Where a version and what stands before it lie.
proof fn a_version_stands(text: Seq<u8>, at: int, encoding: Seq<u8>, version: i64)
    requires 0 <= at <= text.len(), text.skip(at) == encoding + version_text(version),
    ensures ({
        let (own, stop, dash) = (numeral(magnitude(version), false), text.len() - 4, at + encoding.len());
        let start = stop - own.len();
        &&& own.len() > 0 && start == dash + 2 + if version < 0 { 1int } else { 0 }
        &&& text.subrange(start, stop) == own && text.subrange(stop, stop + 4) == seq![46u8, 98u8, 105u8, 110u8]
        &&& text[dash] == 45 && text[dash + 1] == 118 && text[start - 1] == if version < 0 { 45u8 } else { 118u8 }
        &&& forall|i: int| start <= i < stop ==> counts(#[trigger] text[i]) < 10
        &&& text.subrange(at, dash) == encoding
    }),
{
    let own = numeral(magnitude(version), false);
    let signed = signed_text(version);
    let bin = seq![46u8, 98u8, 105u8, 110u8];
    a_numeral_is_plain(magnitude(version), false);
    behind(text, at, encoding, version_text(version));
    let dash = at + encoding.len();
    behind(text, dash, seq![45u8, 118u8], signed + bin);
    assert(text[dash + 0] == seq![45u8, 118u8][0] && text[dash + 1] == seq![45u8, 118u8][1]);
    behind(text, dash + 2, signed, bin);
    let stop = dash + 2 + signed.len();
    assert(text.skip(stop) == bin);
    assert(text.len() == stop + 4);
    assert(text.subrange(stop, stop + 4) =~= bin) by {
        assert forall|i: int| 0 <= i < 4 implies text[stop + i] == bin[i] by { assert(text.skip(stop)[i] == bin[i]); }
    }
    let start = stop - own.len();
    let ahead = if version < 0 { 1int } else { 0 };
    assert(signed.len() == own.len() + ahead);
    if version < 0 { assert(signed[0] == 45); assert(text[dash + 2 + 0] == signed[0]); }
    assert forall|i: int| 0 <= i < own.len() implies text[start + i] == #[trigger] own[i] by {
        assert(signed[i + ahead] == own[i]);
        assert(text[dash + 2 + (i + ahead)] == signed[i + ahead]);
    }
    assert(text.subrange(start, stop) =~= own);
    assert forall|i: int| start <= i < stop implies counts(#[trigger] text[i]) < 10 by { assert(text[start + (i - start)] == own[i - start]); }
}

}

/// Writes the date of a name.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + date_text(date)))]
fn push_date(out: &mut Vec<u8>, date: Option<Date>) {
    match date {
        Some((year, month, day)) => {
            if year < 10_000 { push_padded(out, year, 4); } else { push_numeral(out, year as u64, false); }
            push_padded(out, month, 2);
            push_padded(out, day, 2);
        }
        None => out.push(b'c'),
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + date_text(date)); }
}

/// Writes the part of a name.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires bucketed(part@),
    ensures final(out)@ == old(out)@ + part_text(part@),
))]
fn push_part(out: &mut Vec<u8>, part: &[u8]) {
    if part.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= old(out)@ + part_text(part@)); }
        return;
    }
    out.push(b'-');
    out.push(b'p');
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= part@.len(), bucketed(part@),
            out@ =~= old(out)@ + (seq![45u8, 112u8] + bucket_text(part@.take(at as int))),
        decreases part@.len() - at,
    ))]
    while at < part.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(part@[at as int] < 4);
            assert(bucket_text(part@.take(at + 1)) =~= bucket_text(part@.take(at as int)).push((48 + part@[at as int]) as u8));
        }
        out.push(b'0' + part[at]);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(part@.take(at as int) =~= part@); }
}

/// Writes a number behind a dash and its mark, and nothing for zero.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + optional(mark, value)))]
fn push_optional(out: &mut Vec<u8>, mark: u8, value: u64) {
    if value != 0 {
        out.push(b'-');
        out.push(mark);
        push_counted(out, value);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + optional(mark, value)); }
}

/// Writes the name of `place` behind `lead`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires bucketed(place.part@),
    ensures final(out)@ == old(out)@ + place_text(lead, place.says(), Seq::empty()),
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(40))]
pub(crate) fn push_place(out: &mut Vec<u8>, lead: u8, place: &Place) {
    out.push(lead);
    push_counted(out, place.level);
    out.push(b'-');
    out.push(b'r');
    push_date(out, place.date);
    push_part(out, place.part.as_slice());
    out.push(b'-');
    out.push(b'b');
    push_counted(out, place.through);
    push_optional(out, b's', place.ordinal);
    push_optional(out, b'e', place.epoch);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (named, none) = (place.says(), Seq::<u8>::empty());
        assert(from_ordinal(named, none) =~= optional(115, named.ordinal) + optional(101, named.epoch));
        assert(from_through(named, none) =~= seq![45u8, 98u8] + counted(named.through) + from_ordinal(named, none));
        assert(from_part(named, none) =~= part_text(named.part) + from_through(named, none));
        assert(from_date(named, none) =~= seq![45u8, 114u8] + date_text(named.date) + from_part(named, none));
        assert(out@ =~= old(out)@ + place_text(lead, named, none));
    }
}

/// Writes the name of what an artefact is derived from.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires owner_nameable(owner.says()),
    ensures final(out)@ == old(out)@ + owner_text(owner.says(), Seq::empty()),
))]
pub(crate) fn push_owner(out: &mut Vec<u8>, owner: &Owner) {
    let places = match owner {
        Owner::Trie(place) => { push_place(out, TRIE, place); return; }
        Owner::Group(place) => { push_place(out, GROUP, place); return; }
        Owner::Pack(places) => places,
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost named = all_say(places@);
        let ghost before = out@;
    }
    out.push(b'p');
    out.push(b'a');
    out.push(b'c');
    out.push(b'k');
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= before + (seq![112u8, 97u8, 99u8, 107u8] + members_text(named.take(0), Seq::empty()))) by {
            reveal(members_text);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= places@.len(), named == all_say(places@), all_nameable(named),
            out@ == before + (seq![112u8, 97u8, 99u8, 107u8] + members_text(named.take(at as int), Seq::empty())),
        decreases places@.len() - at,
    ))]
    while at < places.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (held, next, none) = (named.take(at as int), named[at as int], Seq::<u8>::empty());
            assert(nameable(next));
            one_more_member(held, next, none);
            members_go_on(held, seq![126u8] + place_text(108, next, none));
            assert(named.take(at + 1) =~= held.push(next));
        }
        out.push(b'~');
        push_place(out, TRIE, &places[at]);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out@ =~= before + (seq![112u8, 97u8, 99u8, 107u8] + members_text(named.take(at as int), Seq::empty())));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named.take(at as int) =~= named); }
}

/// The name of an artefact of `owner`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires owner_nameable(owner.says()),
    ensures out@ == artefact_text(owner.says(), kind@, ordinal, encoding@, version),
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(40))]
pub(crate) fn write_artefact(owner: &Owner, kind: &[u8], ordinal: u32, encoding: &[u8], version: i64) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::new();
    push_owner(&mut out, owner);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost front = out@; }
    out.push(b'/');
    out.extend_from_slice(kind);
    out.push(b'/');
    push_numeral(&mut out, ordinal as u64, false);
    out.push(b'~');
    out.extend_from_slice(encoding);
    out.push(b'-');
    out.push(b'v');
    let size = if version < 0 {
        out.push(b'-');
        if version == i64::MIN { 1u64 << 63 } else { (-version) as u64 }
    } else { version as u64 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1u64 << 63 == 9223372036854775808u64) by (compute_only);
        assert(size == magnitude(version));
    }
    push_numeral(&mut out, size, false);
    out.push(b'.');
    out.push(b'b');
    out.push(b'i');
    out.push(b'n');
    #[cfg(verus_keep_ghost)]
    proof! {
        let rest = file_text(kind@, ordinal, encoding@, version);
        assert(front =~= owner_text(owner.says(), Seq::empty()));
        assert(out@ =~= front + rest);
        an_owner_goes_on(owner.says(), rest);
    }
    out
}

#[cfg(verus_keep_ghost)]
verus! {
    spec fn pair_bytes(first: u8, second: u8) -> Seq<u8> { seq![first, second] }
}

/// Behind the two bytes at `at`, where they are `first` and `second`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some(end) ==> end == at + 2 && end <= text@.len()
            && text@.skip(at as int) == pair_bytes(first, second) + text@.skip(end as int),
        forall|rest: Seq<u8>| text@.skip(at as int) == #[trigger] (pair_bytes(first, second) + rest)
            ==> (out matches Some(end) && text@.skip(end as int) == rest),
        out is None ==> !(text@.skip(at as int).len() >= 2 && text@.skip(at as int)[0] == first && text@.skip(at as int)[1] == second),
))]
fn read_pair(text: &[u8], at: usize, first: u8, second: u8) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|rest: Seq<u8>| text@.skip(at as int) == #[trigger] (pair_bytes(first, second) + rest) implies
            at + 2 <= text@.len() && text@[at as int] == first && text@[at + 1] == second && text@.skip(at + 2) == rest by {
            behind(text@, at as int, pair_bytes(first, second), rest);
            assert(text@[at + 0] == pair_bytes(first, second)[0] && text@[at + 1] == pair_bytes(first, second)[1]);
        }
    }
    if text.len() - at < 2 || text[at] != first || text[at + 1] != second { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.skip(at as int) =~= pair_bytes(first, second) + text@.skip(at + 2)); }
    Some(at + 2)
}

/// The number behind a dash and `mark`, zero where they do not stand here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((value, end)) ==> at <= end <= text@.len()
            && text@.skip(at as int) == optional(mark, value) + text@.skip(end as int),
        forall|value: u64, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (optional(mark, value) + rest) && !starts(rest, mark)
            ==> (out matches Some((read, end)) && read == value && text@.skip(end as int) == rest),
))]
fn read_optional(text: &[u8], at: usize, mark: u8) -> Option<(u64, usize)> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|value: u64, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (optional(mark, value) + rest) implies
            (value == 0 && text@.skip(at as int) == rest)
            || (value != 0 && text@.skip(at as int) == seq![45u8, mark] + (counted(value) + rest)) by {
            if value == 0 { assert(optional(mark, value) + rest =~= rest); }
            else { assert(optional(mark, value) + rest =~= seq![45u8, mark] + (counted(value) + rest)); }
        }
        assert(optional(mark, 0) + text@.skip(at as int) =~= text@.skip(at as int));
    }
    let from = match read_pair(text, at, b'-', mark) { Some(from) => from, None => return Some((0, at)) };
    #[cfg(verus_keep_ghost)]
    proof! { assert(starts(text@.skip(at as int), mark)); }
    let (value, end) = match read_counted(text, from) { Some(read) => read, None => return None };
    if value == 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let after = text@.skip(end as int);
        assert(seq![45u8, mark] + (counted(value) + after) =~= optional(mark, value) + after);
    }
    Some((value, end))
}

/// The date at `at`, or that there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((date, end)) ==> at < end <= text@.len() && (date matches Some(date) ==> dated(date))
            && text@.skip(at as int) == date_text(date) + text@.skip(end as int),
        forall|date: Option<Date>, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (date_text(date) + rest)
            && (date matches Some(date) ==> dated(date)) && rest.len() > 0 && counts(rest[0]) >= 10
            ==> (out matches Some((read, end)) && read == date && text@.skip(end as int) == rest),
))]
fn read_date(text: &[u8], at: usize) -> Option<(Option<Date>, usize)> {
    let end = digits_end(text, at);
    #[cfg(verus_keep_ghost)]
    proof! {
        small_powers();
        // Where a date stands here, the digits end with it.
        assert forall|date: Date, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (date_text(Some(date)) + rest) && dated(date)
            && rest.len() > 0 && counts(rest[0]) >= 10
            implies end == at + day_text(date).len() && end - at >= 8 && text@.skip(end as int) == rest
                && text@.subrange(at as int, end - 4) == year_text(date.0)
                && text@.subrange(end - 4, end - 2) == padded(date.1 as int, 2)
                && text@.subrange(end - 2, end as int) == padded(date.2 as int, 2) by {
            a_date_stands(text@, at as int, date, rest);
            a_year_has_four_digits(date.0);
            let size = day_text(date).len() as int;
            assert(text@[at + size] == rest[0]) by { assert(text@.skip(at + size)[0] == rest[0]); }
            if end < at + size { assert(counts(text@[end as int]) < 10); }
        }
        assert forall|rest: Seq<u8>| text@.skip(at as int) == #[trigger] (date_text(None) + rest) implies
            at < text@.len() && text@[at as int] == 99 && text@.skip(at + 1) == rest by {
            behind(text@, at as int, seq![99u8], rest);
            assert(text@[at + 0] == seq![99u8][0]);
        }
    }
    if at < text.len() && text[at] == b'c' {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(counts(99) == 12);
            assert(text@.skip(at as int) =~= date_text(None) + text@.skip(at + 1));
        }
        return Some((None, at + 1));
    }
    if end - at < 8 { return None; }
    let year = if end - at == 8 {
        read_padded(text, at, end - 4)
    } else {
        let year = match read_numeral(text, at, end - 4, false) { Some(year) => year, None => 0 };
        if year < 10_000 || year > 999_999_999 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|date: Date, rest: Seq<u8>| dated(date) && rest.len() > 0 && counts(rest[0]) >= 10
                    implies text@.skip(at as int) != #[trigger] (date_text(Some(date)) + rest) by {
                    if text@.skip(at as int) == date_text(Some(date)) + rest {
                        a_year_has_four_digits(date.0);
                        assert(text@.subrange(at as int, end - 4) == numeral(date.0 as u64 as int, false));
                    }
                }
            }
            return None;
        }
        year as u32
    };
    let (month, day) = (read_padded(text, end - 4, end - 2), read_padded(text, end - 2, end));
    let date = (year, month, day);
    #[cfg(verus_keep_ghost)]
    proof! {
        let tail = text@.skip(at as int);
        let (y, m, d) = (text@.subrange(at as int, end - 4), text@.subrange(end - 4, end - 2), text@.subrange(end - 2, end as int));
        assert(y == year_text(year));
        assert(tail =~= y + (m + d) + text@.skip(end as int));
        assert(tail == date_text(Some(date)) + text@.skip(end as int));
        assert forall|other: Date, rest: Seq<u8>| tail == #[trigger] (date_text(Some(other)) + rest) && dated(other)
            && rest.len() > 0 && counts(rest[0]) >= 10 implies other == date by {
            a_year_has_four_digits(other.0);
            padded_digits_count(other.1 as int, 2);
            padded_digits_count(other.2 as int, 2);
            if end - at > 8 { assert(y == numeral(other.0 as u64 as int, false)); a_numeral_is_plain(other.0 as int, false); a_numeral_is_plain(year as int, false); }
        }
    }
    Some((Some(date), end))
}

/// The part at `at`, empty where none stands here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((part, end)) ==> at <= end <= text@.len() && bucketed(part@)
            && text@.skip(at as int) == part_text(part@) + text@.skip(end as int),
        forall|part: Seq<u8>, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (part_text(part) + rest) && bucketed(part)
            && starts(rest, 98)
            ==> (out matches Some((read, end)) && read@ == part && text@.skip(end as int) == rest),
))]
fn read_part(text: &[u8], at: usize) -> Option<(Vec<u8>, usize)> {
    let mut part: Vec<u8> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|own: Seq<u8>, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (part_text(own) + rest) implies
            (own.len() == 0 && text@.skip(at as int) == rest)
            || (own.len() > 0 && text@.skip(at as int) == seq![45u8, 112u8] + (bucket_text(own) + rest)) by {
            if own.len() == 0 { assert(part_text(own) + rest =~= rest); }
            else { assert(part_text(own) + rest =~= seq![45u8, 112u8] + (bucket_text(own) + rest)); }
        }
        assert(part_text(part@) + text@.skip(at as int) =~= text@.skip(at as int));
    }
    let from = match read_pair(text, at, b'-', b'p') {
        Some(from) => from,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|own: Seq<u8>, rest: Seq<u8>| text@.skip(at as int) == #[trigger] (part_text(own) + rest)
                    implies own =~= part@ by {}
            }
            return Some((part, at));
        }
    };
    let mut end = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= end <= text@.len(), part@.len() == end - from, bucketed(part@),
            forall|i: int| 0 <= i < part@.len() ==> text@[from + i] == 48 + #[trigger] part@[i],
        decreases text@.len() - end,
    ))]
    while end < text.len() && b'0' <= text[end] && text[end] <= b'3' {
        part.push(text[end] - b'0');
        end += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        // Where a part stands here, its buckets end with it.
        assert forall|own: Seq<u8>, rest: Seq<u8>| text@.skip(from as int) == #[trigger] (bucket_text(own) + rest) && bucketed(own)
            && starts(rest, 98) implies own == part@ && text@.skip(end as int) == rest by {
            let spelled = bucket_text(own);
            behind(text@, from as int, spelled, rest);
            let size = own.len() as int;
            assert(text@[from + size + 0] == rest[0]);
            if part@.len() < size {
                assert(own[part@.len() as int] < 4);
                assert(text@[from + part@.len()] == spelled[part@.len() as int]);
            }
            if part@.len() > size { assert(text@[from + size] == 48 + part@[size]); }
            assert forall|i: int| 0 <= i < size implies own[i] == part@[i] by {
                assert(own[i] < 4);
                assert(text@[from + i] == spelled[i]);
            }
            assert(own =~= part@);
        }
    }
    if part.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let after = text@.skip(end as int);
        assert(text@.subrange(from as int, end as int) =~= bucket_text(part@));
        in_front(text@, from as int, bucket_text(part@));
        assert(seq![45u8, 112u8] + (bucket_text(part@) + after) =~= part_text(part@) + after);
    }
    Some((part, end))
}

/// The place whose name stands at `at` behind `lead`, and where it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((place, end)) ==> at < end <= text@.len() && nameable(place.says())
            && text@.skip(at as int) == place_text(lead, place.says(), text@.skip(end as int)),
        forall|named: Named, rest: Seq<u8>| #[trigger] place_at(text@, at as int, lead, named, rest)
            ==> (out matches Some((place, end)) && place.says() == named && text@.skip(end as int) == rest),
))]
pub(crate) fn read_place(text: &[u8], at: usize, lead: u8) -> Option<(Place, usize)> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|named: Named, rest: Seq<u8>| #[trigger] place_at(text@, at as int, lead, named, rest) implies
            at < text@.len() && text@[at as int] == lead && text@.skip(at + 1) == counted(named.level) + from_date(named, rest) by {
            behind(text@, at as int, seq![lead], counted(named.level) + from_date(named, rest));
            assert(text@[at + 0] == seq![lead][0]);
        }
    }
    if at >= text.len() || text[at] != lead { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.skip(at as int) =~= seq![lead] + text@.skip(at + 1)); }
    let (level, end) = match read_counted(text, at + 1) { Some(read) => read, None => return None };
    let end = match read_pair(text, end, b'-', b'r') { Some(end) => end, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        // What stands behind a date starts with a dash.
        assert forall|named: Named, rest: Seq<u8>| #[trigger] place_at(text@, at as int, lead, named, rest) implies
            level == named.level && text@.skip(end as int) == date_text(named.date) + from_part(named, rest)
            && from_part(named, rest).len() > 0 && counts(from_part(named, rest)[0]) >= 10 && starts(from_through(named, rest), 98) by {
            let after = from_part(named, rest);
            assert(from_through(named, rest)[0] == 45 && from_through(named, rest)[1] == 98);
            assert(after[0] == 45) by {
                if named.part.len() > 0 { assert(part_text(named.part)[0] == 45); }
                else { assert(after =~= from_through(named, rest)); }
            }
        }
    }
    let (date, end) = match read_date(text, end) { Some(read) => read, None => return None };
    let (part, end) = match read_part(text, end) { Some(read) => read, None => return None };
    let end = match read_pair(text, end, b'-', b'b') { Some(end) => end, None => return None };
    let (through, end) = match read_counted(text, end) { Some(read) => read, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        // The epoch is not taken for the ordinal, nor what follows for the epoch.
        assert forall|named: Named, rest: Seq<u8>| #[trigger] place_at(text@, at as int, lead, named, rest) implies
            date == named.date && part@ == named.part && through == named.through
            && text@.skip(end as int) == from_ordinal(named, rest) && !starts(from_epoch(named, rest), 115) && !starts(rest, 101) by {
            if named.epoch == 0 { assert(from_epoch(named, rest) =~= rest); }
            else { assert(from_epoch(named, rest)[1] == 101); }
        }
    }
    let (ordinal, end) = match read_optional(text, end, b's') { Some(read) => read, None => return None };
    let (epoch, end) = match read_optional(text, end, b'e') { Some(read) => read, None => return None };
    Some((Place { level, date, part, through, ordinal, epoch }, end))
}

/// The members of a pack from `at` on, each behind its mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((places, end)) ==> at <= end <= text@.len() && all_nameable(all_say(places@))
            && text@.skip(at as int) == members_text(all_say(places@), text@.skip(end as int)),
        forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text@, at as int, named, rest)
            ==> (out matches Some((places, end)) && all_say(places@) == named && text@.skip(end as int) == rest),
))]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(40))]
fn read_members(text: &[u8], at: usize) -> Option<(Vec<Place>, usize)> {
    let mut places: Vec<Place> = Vec::new();
    let mut end = at;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all_say(places@) =~= Seq::<Named>::empty());
        assert(members_text(all_say(places@), text@.skip(end as int)) == text@.skip(end as int)) by { reveal(members_text); }
        assert forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text@, at as int, named, rest) implies
            named.take(0) == all_say(places@) && members_at(text@, end as int, named.skip(0), rest) by {
            assert(named.take(0) =~= Seq::<Named>::empty());
            assert(named.skip(0) =~= named);
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= end <= text@.len(), all_nameable(all_say(places@)),
            text@.skip(at as int) == members_text(all_say(places@), text@.skip(end as int)),
            forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text@, at as int, named, rest)
                ==> places@.len() <= named.len() && named.take(places@.len() as int) == all_say(places@)
                    && members_at(text@, end as int, named.skip(places@.len() as int), rest),
        decreases text@.len() - end,
    ))]
    while end < text.len() && text[end] == b'~' {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = all_say(places@);
            let ghost here = end as int;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(text@.skip(here) =~= seq![126u8] + text@.skip(here + 1));
            assert forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text@, at as int, named, rest) implies
                held.len() < named.len()
                && place_at(text@, here + 1, 108, named[held.len() as int], members_text(named.skip(held.len() as int + 1), rest)) by {
                let more = named.skip(held.len() as int);
                reveal(members_text);
                assert(members_at(text@, here, more, rest));
                assert(text@.skip(here)[0] == 126);
                assert(more.len() > 0);
                assert(more[0] == named[held.len() as int]);
                assert(more.drop_first() =~= named.skip(held.len() as int + 1));
                members_stop(more.drop_first(), rest);
                behind(text@, here, seq![126u8], place_text(108, more[0], members_text(more.drop_first(), rest)));
                assert(nameable(named[held.len() as int]));
            }
        }
        let (place, after) = match read_place(text, end + 1, TRIE) { Some(read) => read, None => return None };
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = place.says();
            one_more_member(held, next, text@.skip(after as int));
            assert(all_say(places@.push(place)) =~= held.push(next));
            assert forall|i: int| 0 <= i < held.push(next).len() implies nameable(#[trigger] held.push(next)[i]) by {
                if i < held.len() { assert(nameable(held[i])); }
            }
            assert forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text@, at as int, named, rest) implies
                held.len() + 1 <= named.len() && named.take(held.len() as int + 1) == held.push(next)
                && members_at(text@, after as int, named.skip(held.len() as int + 1), rest) by {
                let count = held.len() as int;
                assert(place_at(text@, here + 1, 108, named[count], members_text(named.skip(count + 1), rest)));
                assert(named.take(count + 1) =~= named.take(count).push(named[count]));
                assert forall|i: int| 0 <= i < named.skip(count + 1).len() implies nameable(#[trigger] named.skip(count + 1)[i]) by {
                    assert(nameable(named[count + 1 + i]));
                }
            }
        }
        places.push(place);
        end = after;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(end >= text@.len() || text@[end as int] != 126) by {};
        read_members_done(text@, at as int, end as int, all_say(places@));
    }
    Some((places, end))
}

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::spinoff_prover]
proof fn read_members_done(text: Seq<u8>, at: int, end: int, held: Seq<Named>)
    requires
        0 <= at <= end <= text.len(),
        end >= text.len() || text[end] != 126,
        forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text, at, named, rest)
            ==> held.len() <= named.len() && named.take(held.len() as int) == held
                && members_at(text, end, named.skip(held.len() as int), rest),
    ensures
        forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text, at, named, rest)
            ==> held == named && text.skip(end) == rest,
{
    assert forall|named: Seq<Named>, rest: Seq<u8>| #[trigger] members_at(text, at, named, rest) implies
        held == named && text.skip(end) == rest by {
        let more = named.skip(held.len() as int);
        reveal(members_text);
        assert(members_at(text, end, more, rest));
        members_stop(more, rest);
        if more.len() > 0 {
            assert(text.skip(end).len() > 0);
            assert(text.skip(end)[0] == 126);
            assert(text[end] == 126);
        }
        assert(more =~= Seq::<Named>::empty());
        assert(named.take(held.len() as int) =~= named);
    }
}

}

/// What the name at `at` says an artefact is derived from, and where the name ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((owner, end)) ==> at < end <= text@.len() && owner_nameable(owner.says())
            && text@.skip(at as int) == owner_text(owner.says(), text@.skip(end as int)),
        forall|owned: Owned, rest: Seq<u8>| #[trigger] owner_at(text@, at as int, owned, rest)
            ==> (out matches Some((owner, end)) && owner.says() == owned && text@.skip(end as int) == rest),
))]
pub(crate) fn read_owner(text: &[u8], at: usize) -> Option<(Owner, usize)> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|owned: Owned, rest: Seq<u8>| #[trigger] owner_at(text@, at as int, owned, rest) implies
            at < text@.len() && match owned {
                Owned::Trie(named) => text@[at as int] == 108 && place_at(text@, at as int, 108, named, rest),
                Owned::Group(named) => text@[at as int] == 103 && place_at(text@, at as int, 103, named, rest),
                Owned::Pack(named) => text@[at as int] == 112 && at + 4 <= text@.len() && text@[at + 1] == 97
                    && text@[at + 2] == 99 && text@[at + 3] == 107 && members_at(text@, at + 4, named, rest),
            } by {
            let tail = text@.skip(at as int);
            assert(tail.len() > 0);
            assert(tail[0] == text@[at as int]);
            if let Owned::Pack(named) = owned {
                let pack = seq![112u8, 97u8, 99u8, 107u8];
                behind(text@, at as int, pack, members_text(named, rest));
                assert(text@[at + 1] == pack[1] && text@[at + 2] == pack[2] && text@[at + 3] == pack[3]);
            }
        }
    }
    if at >= text.len() { return None; }
    if text[at] == TRIE {
        return match read_place(text, at, TRIE) { Some((place, end)) => Some((Owner::Trie(place), end)), None => None };
    }
    if text[at] == GROUP {
        return match read_place(text, at, GROUP) { Some((place, end)) => Some((Owner::Group(place), end)), None => None };
    }
    if text.len() - at < 4 || text[at] != b'p' || text[at + 1] != b'a' || text[at + 2] != b'c' || text[at + 3] != b'k' {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.skip(at as int) =~= seq![112u8, 97u8, 99u8, 107u8] + text@.skip(at + 4)); }
    match read_members(text, at + 4) { Some((places, end)) => Some((Owner::Pack(places), end)), None => None }
}

/// Where the component that starts at `at` ends: at the next slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        at <= out <= text@.len(), forall|i: int| at <= i < out ==> #[trigger] text@[i] != 47,
        out < text@.len() ==> text@[out as int] == 47,
))]
fn component_end(text: &[u8], at: usize) -> usize {
    let mut end = at;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= end <= text@.len(), forall|i: int| at <= i < end ==> #[trigger] text@[i] != 47,
        decreases text@.len() - end,
    ))]
    while end < text.len() && text[end] != b'/' { end += 1; }
    end
}

/// The version that ends the name of an artefact, and where the encoding from `at` on ends before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= text@.len(),
    ensures
        out matches Some((end, version)) ==> at <= end <= text@.len() && text@.skip(end as int) == version_text(version),
        forall|encoding: Seq<u8>, version: i64| text@.skip(at as int) == #[trigger] (encoding + version_text(version))
            ==> (out matches Some((end, read)) && read == version && end == at + encoding.len()),
))]
fn read_version(text: &[u8], at: usize) -> Option<(usize, i64)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost bin = seq![46u8, 98u8, 105u8, 110u8]; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|encoding: Seq<u8>, version: i64| text@.skip(at as int) == #[trigger] (encoding + version_text(version))
            implies text@.len() - at >= 7 && text@[text@.len() - 4] == 46 && text@[text@.len() - 3] == 98
                && text@[text@.len() - 2] == 105 && text@[text@.len() - 1] == 110 by {
            a_version_stands(text@, at as int, encoding, version);
            let last = text@.subrange(text@.len() - 4, text@.len() as int);
            assert(last[0] == bin[0] && last[1] == bin[1] && last[2] == bin[2] && last[3] == bin[3]);
        }
    }
    if text.len() - at < 7 { return None; }
    let stop = text.len() - 4;
    if text[stop] != b'.' || text[stop + 1] != b'b' || text[stop + 2] != b'i' || text[stop + 3] != b'n' { return None; }
    let start = digits_start(text, at, stop);
    #[cfg(verus_keep_ghost)]
    proof! {
        // The byte before the digits of a version is none, so the digits start with them.
        assert forall|encoding: Seq<u8>, version: i64| text@.skip(at as int) == #[trigger] (encoding + version_text(version))
            implies start == stop - numeral(magnitude(version), false).len()
                && text@.subrange(start as int, stop as int) == numeral(magnitude(version), false)
                && start == at + encoding.len() + 2 + (if version < 0 { 1int } else { 0 })
                && text@[start - 1] == (if version < 0 { 45u8 } else { 118u8 })
                && text@[at + encoding.len()] == 45 && text@[at + encoding.len() + 1] == 118 by {
            a_version_stands(text@, at as int, encoding, version);
            let actual = stop - numeral(magnitude(version), false).len();
            assert(counts(45) == 16 && counts(118) == 16);
            if start < actual { assert(counts(text@[actual - 1]) < 10); }
            if start > actual { assert(counts(text@[start - 1]) < 10); }
        }
    }
    let size = match read_numeral(text, start, stop, false) {
        Some(size) => size,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|encoding: Seq<u8>, version: i64|
                    text@.skip(at as int) != #[trigger] (encoding + version_text(version)) by {
                    if text@.skip(at as int) == encoding + version_text(version) {
                        assert(text@.subrange(start as int, stop as int) == numeral(magnitude(version) as u64 as int, false));
                    }
                }
            }
            return None;
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|encoding: Seq<u8>, version: i64| text@.skip(at as int) == #[trigger] (encoding + version_text(version))
            implies magnitude(version) == size by {
            a_numeral_is_plain(magnitude(version), false);
            a_numeral_is_plain(size as int, false);
        }
        assert(9223372036854775808u64 == 1u64 << 63) by (compute_only);
    }
    let below = start - at >= 1 && text[start - 1] == b'-';
    let (sign, version) = if below {
        if size == 0 || size > 1u64 << 63 { return None; }
        (start - 1, if size == 1u64 << 63 { i64::MIN } else { -(size as i64) })
    } else {
        if size > i64::MAX as u64 { return None; }
        (start, size as i64)
    };
    if sign - at < 2 || text[sign - 2] != b'-' || text[sign - 1] != b'v' { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let own = numeral(size as int, false);
        assert(magnitude(version) == size);
        let tail = text@.skip(sign - 2);
        assert(text@.subrange(start as int, stop as int) == own);
        assert(signed_text(version) =~= text@.subrange(sign as int, stop as int)) by {
            assert forall|i: int| 0 <= i < own.len() implies text@[start + i] == own[i] by {
                assert(text@.subrange(start as int, stop as int)[i] == own[i]);
            }
        }
        assert(text@.skip(stop as int) =~= bin);
        assert(tail =~= seq![45u8, 118u8] + (text@.subrange(sign as int, stop as int) + text@.skip(stop as int)));
    }
    Some((sign - 2, version))
}

/// What the whole of `text` says of an artefact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> read.kind.0 <= read.kind.1 <= text@.len() && read.encoding.0 <= read.encoding.1 <= text@.len()
        && owner_nameable(read.owner.says())
        && component(text@.subrange(read.kind.0 as int, read.kind.1 as int))
        && component(text@.subrange(read.encoding.0 as int, read.encoding.1 as int))
        && text@ == artefact_text(read.owner.says(), text@.subrange(read.kind.0 as int, read.kind.1 as int), read.ordinal,
            text@.subrange(read.encoding.0 as int, read.encoding.1 as int), read.version),
    forall|owned: Owned, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64|
        text@ == #[trigger] artefact_text(owned, kind, ordinal, encoding, version)
        && owner_nameable(owned) && component(kind) && component(encoding)
        ==> (out matches Some(read) && read.owner.says() == owned && read.ordinal == ordinal && read.version == version
            && text@.subrange(read.kind.0 as int, read.kind.1 as int) == kind
            && text@.subrange(read.encoding.0 as int, read.encoding.1 as int) == encoding),
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verifier::rlimit(120))]
pub(crate) fn read_artefact(text: &[u8]) -> Option<Artefact> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(text@.skip(0) =~= text@);
        assert forall|owned: Owned, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64|
            text@ == #[trigger] artefact_text(owned, kind, ordinal, encoding, version) && owner_nameable(owned)
            implies owner_at(text@, 0, owned, file_text(kind, ordinal, encoding, version)) by {
            assert(file_text(kind, ordinal, encoding, version)[0] == 47);
        }
    }
    let (owner, end) = match read_owner(text, 0) { Some(read) => read, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        // Where the name of an artefact stands here, its pieces do, each behind the one before.
        assert forall|owned: Owned, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64|
            text@ == #[trigger] artefact_text(owned, kind, ordinal, encoding, version) && owner_nameable(owned) && component(kind)
            implies pieces(text@, end as int, kind, ordinal, encoding, version) by {
            the_pieces_stand(text@, end as int, kind, ordinal, encoding, version);
        }
    }
    if end >= text.len() || text[end] != b'/' { return None; }
    let kind = (end + 1, component_end(text, end + 1));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64|
            #[trigger] pieces(text@, end as int, k, ordinal, encoding, version) && component(k)
            implies kind.1 == end + 1 + k.len() by {
            if kind.1 < end + 1 + k.len() { assert(text@[end + 1 + (kind.1 - end - 1)] == k[kind.1 - end - 1]); }
        }
    }
    if kind.0 == kind.1 || kind.1 >= text.len() { return None; }
    let digits = digits_end(text, kind.1 + 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64|
            #[trigger] pieces(text@, end as int, k, ordinal, encoding, version) && component(k)
            implies digits == kind.1 + 1 + numeral(ordinal as u64 as int, false).len()
                && text@.subrange(kind.1 + 1, digits as int) == numeral(ordinal as u64 as int, false) by {
            let own = numeral(ordinal as int, false);
            a_numeral_is_plain(ordinal as int, false);
            assert(counts(126) == 16);
            if digits < kind.1 + 1 + own.len() {
                assert(text@[kind.1 + 1 + (digits - kind.1 - 1)] == own[digits - kind.1 - 1]);
            }
        }
    }
    let ordinal = match read_numeral(text, kind.1 + 1, digits, false) { Some(ordinal) => ordinal, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: Seq<u8>, other: u32, encoding: Seq<u8>, version: i64|
            #[trigger] pieces(text@, end as int, k, other, encoding, version) && component(k) implies other == ordinal by {
            a_numeral_is_plain(other as int, false);
            a_numeral_is_plain(ordinal as int, false);
        }
    }
    if ordinal > u32::MAX as u64 || digits >= text.len() || text[digits] != b'~' { return None; }
    let (stop, version) = match read_version(text, digits + 1) { Some(read) => read, None => return None };
    let encoding = (digits + 1, stop);
    let slash = component_end(text, digits + 1);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: Seq<u8>, other: u32, e: Seq<u8>, v: i64|
            #[trigger] pieces(text@, end as int, k, other, e, v) && component(k) && component(e)
            implies version == v && stop == digits + 1 + e.len() && slash >= stop by {
            if slash < digits + 1 + e.len() {
                assert(text@[digits + 1 + (slash - digits - 1)] == e[slash - digits - 1]);
            }
        }
    }
    if encoding.0 == encoding.1 || slash < stop { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(slash >= stop) by {};
        artefact_assembled(text@, end as int, kind.1 as int, digits as int, stop as int, owner.says(), ordinal as u32, version);
    }
    Some(Artefact { owner, kind, ordinal: ordinal as u32, encoding, version })
}

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::spinoff_prover]
proof fn artefact_assembled(
    text: Seq<u8>, end: int, kind_end: int, digits: int, stop: int, owned: Owned, ordinal: u32, version: i64,
)
    requires
        0 <= end < kind_end < digits < stop <= text.len(),
        end + 1 < kind_end,
        digits + 1 < stop,
        owner_at(text, 0, owned, text.skip(end)),
        text[end] == 47,
        text[kind_end] == 47,
        text[digits] == 126,
        forall|i: int| end + 1 <= i < kind_end ==> #[trigger] text[i] != 47,
        forall|i: int| digits + 1 <= i < stop ==> #[trigger] text[i] != 47,
        text.subrange(kind_end + 1, digits) == numeral(ordinal as int, false),
        text.skip(stop) == version_text(version),
    ensures
        component(text.subrange(end + 1, kind_end)),
        component(text.subrange(digits + 1, stop)),
        text == artefact_text(owned, text.subrange(end + 1, kind_end), ordinal, text.subrange(digits + 1, stop), version),
{
    let (k, e) = (text.subrange(end + 1, kind_end), text.subrange(digits + 1, stop));
    let number = numeral(ordinal as int, false);
    assert(text.skip(digits + 1) =~= e + text.skip(stop));
    assert(text.skip(digits) =~= seq![126u8] + text.skip(digits + 1));
    in_front(text, kind_end + 1, number);
    assert(text.skip(kind_end) =~= seq![47u8] + text.skip(kind_end + 1));
    assert(text.skip(end + 1) =~= k + text.skip(kind_end));
    assert(text.skip(end) =~= seq![47u8] + text.skip(end + 1));
    assert(text.skip(end) == file_text(k, ordinal, e, version));
    assert forall|i: int| 0 <= i < e.len() implies #[trigger] e[i] != 47 by { assert(e[i] == text[digits + 1 + i]); }
    assert forall|i: int| 0 <= i < k.len() implies #[trigger] k[i] != 47 by { assert(k[i] == text[end + 1 + i]); }
    assert(text.skip(0) =~= text);
}

/// The pieces of [`file_text`] stand one behind the other from `at` on.
pub open spec fn pieces(text: Seq<u8>, at: int, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64) -> bool {
    let (slash, own) = (at + 1 + kind.len(), numeral(ordinal as int, false));
    let mark = slash + 1 + own.len();
    &&& mark < text.len() && text[at] == 47 && text[slash] == 47 && text[mark] == 126
    &&& text.subrange(at + 1, slash) == kind && forall|i: int| 0 <= i < kind.len() ==> text[at + 1 + i] == #[trigger] kind[i]
    &&& text.subrange(slash + 1, mark) == own && forall|i: int| 0 <= i < own.len() ==> text[slash + 1 + i] == #[trigger] own[i]
    &&& text.skip(mark + 1) == encoding + version_text(version)
    &&& text.subrange(mark + 1, mark + 1 + encoding.len()) == encoding
    &&& forall|i: int| 0 <= i < encoding.len() ==> text[mark + 1 + i] == #[trigger] encoding[i]
}

proof fn the_pieces_stand(text: Seq<u8>, at: int, kind: Seq<u8>, ordinal: u32, encoding: Seq<u8>, version: i64)
    requires 0 <= at <= text.len(), text.skip(at) == file_text(kind, ordinal, encoding, version),
    ensures pieces(text, at, kind, ordinal, encoding, version),
{
    let own = numeral(ordinal as int, false);
    let last = encoding + version_text(version);
    let (slash, mark) = (at + 1 + kind.len(), at + 2 + kind.len() + own.len());
    behind(text, at, seq![47u8], kind + (seq![47u8] + (own + (seq![126u8] + last))));
    assert(text[at + 0] == seq![47u8][0]);
    behind(text, at + 1, kind, seq![47u8] + (own + (seq![126u8] + last)));
    behind(text, slash, seq![47u8], own + (seq![126u8] + last));
    assert(text[slash + 0] == seq![47u8][0]);
    behind(text, slash + 1, own, seq![126u8] + last);
    behind(text, mark, seq![126u8], last);
    assert(text[mark + 0] == seq![126u8][0]);
    behind(text, mark + 1, encoding, version_text(version));
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn place(part: &[u8], date: Option<Date>, ordinal: u64, epoch: u64) -> Place {
        Place { level: 2, date, part: part.to_vec(), through: 299, ordinal, epoch }
    }

    #[test]
    fn a_name_reads_back() {
        for (owner, name) in [
            (Owner::Trie(place(&[], None, 0, 0)), "l02-rc-b212b"),
            (Owner::Trie(place(&[0, 3], Some((2026, 5, 1)), 2, 16)), "l02-r20260501-p03-b212b-s02-e110"),
            (Owner::Group(place(&[1], Some((280_000, 2, 29)), 0, 1)), "g02-r2800000229-p1-b212b-e01"),
            (Owner::Pack(vec![place(&[0], None, 0, 0), place(&[1], None, 1, 0)]), "pack~l02-rc-p0-b212b~l02-rc-p1-b212b-s01"),
        ] {
            let mut text = Vec::new();
            push_owner(&mut text, &owner);
            assert_eq!(text, name.as_bytes());
            assert_eq!(read_owner(name.as_bytes(), 0), Some((owner, name.len())));
        }
    }

    #[test]
    fn the_name_of_an_artefact_reads_back_whatever_its_encoding_looks_like() {
        for (encoding, version) in [("f3", 7), ("with-v-inside", -1), ("a-v-1.bin", i64::MIN), ("~-v2", i64::MAX), ("x-", 0)] {
            let owner = Owner::Trie(place(&[], None, 0, 0));
            let text = write_artefact(&owner, b"search", 16_390, encoding.as_bytes(), version);
            assert_eq!(text, format!("l02-rc-b212b/search/16390~{encoding}-v{version}.bin").into_bytes());
            let read = read_artefact(&text).unwrap();
            assert_eq!((&read.owner, read.ordinal, read.version), (&owner, 16_390, version));
            assert_eq!(&text[read.kind.0..read.kind.1], b"search");
            assert_eq!(&text[read.encoding.0..read.encoding.1], encoding.as_bytes());
        }
        for stray in ["l02-rc-b01/search/1~f3-v-0.bin", "l02-rc-b01/search/1~f3-v02.bin", "l02-rc-b01/search/01~f3-v2.bin",
            "l02-rc-b01/search/1~-v2.bin", "l02-rc-b01//1~f3-v2.bin", "l02-rc-b01/search/1~a/b-v2.bin", "l02-rc-b01/search/1~f3-v2.tmp"] {
            assert_eq!(read_artefact(stray.as_bytes()), None, "{stray}");
        }
    }
}
