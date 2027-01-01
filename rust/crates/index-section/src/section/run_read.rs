//! The entries of a run of stored bytes that lie in a key range.
//!
//! Every read of a stored section ends here: a seek or an outline names the restart at which the bytes start, and
//! [`read_run`] gives back each entry of the range that they spell, in order. An entry spells its key behind the bytes that it
//! shares with the key before it, so one key that is read wrongly moves every later one. The Verus area is `run_read`.

#![allow(unexpected_cfgs, clippy::len_zero)]

use std::cmp::Ordering;

use rtdb_storage_encoding::index_key::KeySpan;
use {rtdb_storage_encoding::byte_reader::Reader, rtdb_value::lex_native};
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::index_key::ends_above,
    rtdb_value::big_endian::{self, bytes32},
    rtdb_scalar::lex,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The event that an entry of a key belongs to. The entries of one key stand in this order.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Tail {
    pub iid: [u8; 16],
    pub system_from: i64,
    pub version: u64,
    pub ordinal: u64,
    pub at: u64,
    pub plus: bool,
}

/// A checked key and the fields the reader keeps with it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Read<B> {
    pub key: Vec<u8>,
    pub body: B,
}

/// Both readers check the entire event, payload block and summary framing.
/// The restart outline needs no owned copy of the values.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait ReadBody: Sized {
    fn copies_payload() -> bool;
    fn project_body(tail: Tail, time: i64, payload: Vec<u8>, rows: i64, length: i64, sums: &[u8]) -> Self;
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct EntryBody {
    pub tail: Tail,
    pub time: i64,
    pub payload: Vec<u8>,
    pub rows: i64,
    pub length: i64,
    pub sums: Vec<i128>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadBody for EntryBody {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == true))]
    fn copies_payload() -> bool { true }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.tail == tail, out.time == time, out.payload@ == payload@,
            out.rows == rows, out.length == length, out.sums@.len() == sums@.len() / 16,
            forall|i: int| 0 <= i < out.sums@.len() ==> spells_number(sums@.subrange(16 * i, 16 * i + 16), #[trigger] out.sums@[i]),
    ))]
    fn project_body(tail: Tail, time: i64, payload: Vec<u8>, rows: i64, length: i64, sums: &[u8]) -> Self {
        Self { tail, time, payload, rows, length, sums: numbers(sums) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct KeyOnly;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadBody for KeyOnly {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == false))]
    fn copies_payload() -> bool { false }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == KeyOnly))]
    fn project_body(_tail: Tail, _time: i64, _payload: Vec<u8>, _rows: i64, _length: i64, _sums: &[u8]) -> Self {
        KeyOnly
    }
}

/// What the reader of a run asks of the section. Nothing is promised of the answers: with other ones a run is refused, or
/// its payloads differ, but an entry whose key was read is never left out.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Stored<'a> {
    type Refusal;

    /// The entry index and the offset of a restart, if there is one.
    fn restart(&self, slot: usize) -> Option<(u64, usize)>;

    /// Whether the entry of this key continues the payload block of the one before it.
    fn continuing(&mut self, key: &[u8]) -> bool;

    /// Whether a writer would have made this entry a restart.
    fn planned(&mut self, index: u64, continuing: bool) -> bool;

    /// Accounts for bytes that the stored form leaves out.
    fn charge(&mut self, bytes: usize) -> Result<(), Self::Refusal>;

    /// How many bytes at the start of `rest` the payload takes, and the payload if the entry is selected.
    fn payload(&mut self, continuing: bool, rest: &'a [u8], selected: bool) -> Result<(usize, Vec<u8>), Self::Refusal>;

    fn damage(&self, what: &'static str) -> Self::Refusal;
}

/// Only an absent range requests a full restart check, even when both explicit bounds are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.2 == (range is None),
        range matches Some(pair) ==> out.0@ == pair.0@ && out.1@ == pair.1@,
        range is None ==> out.0@.len() == 0 && out.1@.len() == 0,
))]
pub(super) fn run_bounds(range: Option<&(Vec<u8>, Vec<u8>)>) -> (&[u8], &[u8], bool) {
    match range {
        Some((lo, hi)) => (lo.as_slice(), hi.as_slice(), false),
        None => (&[], &[], true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= room,
        whole && count <= room ==> out == count,
        !whole || count > room ==> out == 0,
))]
pub(super) fn run_capacity(whole: bool, count: u64, room: usize) -> usize {
    if whole && count <= room as u64 { count as usize } else { 0 }
}

/// The bytes of a run and where they stand.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Run<'a> {
    pub bytes: &'a [u8],
    /// The offset at which the bytes end.
    pub end: usize,
    /// The number of entries before that end.
    pub count: u64,
    /// The run is the whole section, so its restarts are checked too.
    pub whole: bool,
    /// Space to reserve for selected entries, bounded by the stored bytes.
    pub capacity: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An entry in a run: its header, the bytes of its key that it does not share, its key, and what follows the key.
pub(super) ghost struct Spelled {
    pub header: u8,
    pub suffix: Seq<u8>,
    pub key: Seq<u8>,
    pub behind: Seq<u8>,
}

/// The key of the last entry, or the empty one.
pub(super) open spec fn last_key(read: Seq<Spelled>) -> Seq<u8> { if read.len() == 0 { Seq::empty() } else { read.last().key } }

/// The first bytes of an entry, up to the end of its key.
pub(super) open spec fn front(one: Spelled) -> Seq<u8> { seq![one.header] + bytes32(one.suffix.len() as u32) + one.suffix }

/// `bytes` spell the entries `read`, and then `left`.
#[verifier::opaque]
pub(super) open spec fn spells(bytes: Seq<u8>, read: Seq<Spelled>, left: Seq<u8>) -> bool
    decreases read.len(),
{
    if read.len() == 0 {
        bytes == left
    } else {
        let one = read.last();
        let before = last_key(read.drop_last());
        let shared = (one.header >> 1u8) as int;
        &&& shared <= before.len()
        &&& one.key == before.take(shared) + one.suffix
        &&& spells(bytes, read.drop_last(), front(one) + one.behind + left)
    }
}

/// No key lies below the one before it.
pub(super) open spec fn rising(read: Seq<Spelled>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < read.len() ==> !lex::before((#[trigger] read[j]).key, (#[trigger] read[i]).key)
}

pub(super) open spec fn lies(key: Seq<u8>, lo: Seq<u8>, hi: Seq<u8>) -> bool { !lex::before(key, lo) && ends_above(hi, key) }

/// The keys of the entries that lie in the range, in their order.
#[verifier::opaque]
pub(super) open spec fn chosen(read: Seq<Spelled>, lo: Seq<u8>, hi: Seq<u8>) -> Seq<Seq<u8>>
    decreases read.len(),
{
    if read.len() == 0 {
        Seq::empty()
    } else {
        let earlier = chosen(read.drop_last(), lo, hi);
        if lies(read.last().key, lo, hi) { earlier.push(read.last().key) } else { earlier }
    }
}

pub(super) open spec fn keys<B>(kept: Seq<Read<B>>) -> Seq<Seq<u8>> { Seq::new(kept.len(), |i: int| kept[i].key@) }

/// The run was read to its end, or to an entry past the range. Later entries lie past it too, because keys rise.
pub(super) open spec fn finished(read: Seq<Spelled>, left: Seq<u8>, first: int, count: int, hi: Seq<u8>) -> bool {
    ||| left.len() == 0 && first + read.len() >= count
    ||| read.len() > 0 && !ends_above(hi, read.last().key)
}

pub(super) open spec fn first_of(first: Option<(u64, usize)>, count: u64) -> int {
    match first { Some((index, _)) => index as int, None => count as int }
}

/// `a` stands behind `b` under one key: by row, then by the version, then by the write, and an assertion behind the retraction of
/// the same write.
pub(super) open spec fn stands_behind(a: Tail, b: Tail) -> bool {
    lex::before(b.iid@, a.iid@) || a.iid@ == b.iid@ && {
        ||| a.system_from > b.system_from
        ||| a.system_from == b.system_from && a.version > b.version
        ||| a.system_from == b.system_from && a.version == b.version && a.ordinal > b.ordinal
        ||| a.system_from == b.system_from && a.version == b.version && a.ordinal == b.ordinal && a.at > b.at
        ||| a.system_from == b.system_from && a.version == b.version && a.ordinal == b.ordinal && a.at == b.at && a.plus && !b.plus
    }
}

/// Sixteen bytes that spell a signed number, the high half first.
pub(super) open spec fn spells_number(data: Seq<u8>, n: i128) -> bool {
    exists|high: u64, low: u64| data == #[trigger] (big_endian::bytes(high) + big_endian::bytes(low))
        && n == (((high as u128) << 64u128) | (low as u128)) as i128
}

/// `after` is an end of `whole`.
spec fn is_end(whole: Seq<u8>, after: Seq<u8>) -> bool {
    after.len() <= whole.len() && whole == whole.take(whole.len() - after.len()) + after
}

proof fn a_part_leaves_an_end(whole: Seq<u8>, middle: Seq<u8>, part: Seq<u8>, after: Seq<u8>)
    requires is_end(whole, middle), middle == part + after,
    ensures is_end(whole, after),
{
    assert(whole =~= whole.take(whole.len() - after.len()) + after);
}

proof fn one_more(bytes: Seq<u8>, read: Seq<Spelled>, one: Spelled, left: Seq<u8>)
    requires
        spells(bytes, read, front(one) + one.behind + left), (one.header >> 1u8) <= last_key(read).len(),
        one.key == last_key(read).take((one.header >> 1u8) as int) + one.suffix,
    ensures spells(bytes, read.push(one), left),
{
    reveal(spells);
    assert(read.push(one).drop_last() =~= read);
}

proof fn one_more_chosen(read: Seq<Spelled>, one: Spelled, lo: Seq<u8>, hi: Seq<u8>)
    ensures chosen(read.push(one), lo, hi) == (if lies(one.key, lo, hi) { chosen(read, lo, hi).push(one.key) } else { chosen(read, lo, hi) }),
{
    reveal(chosen);
    assert(read.push(one).drop_last() =~= read);
}

proof fn one_more_rises(read: Seq<Spelled>, one: Spelled)
    requires rising(read), read.len() > 0 ==> !lex::before(one.key, last_key(read)),
    ensures rising(read.push(one)),
{
    let all = read.push(one);
    assert forall|i: int, j: int| 0 <= i <= j < all.len() implies !lex::before((#[trigger] all[j]).key, (#[trigger] all[i]).key) by {
        if j == read.len() {
            if i == j { lex::order(one.key, one.key); } else {
                assert(!lex::before(read[read.len() - 1].key, read[i].key));
                lex::chained(read[i].key, last_key(read), one.key);
            }
        } else {
            assert(all[i] == read[i] && all[j] == read[j]);
        }
    }
}

}

/// Whether an event stands after the one that follows it under the same key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_behind(*last, *next)))]
fn stands_after(last: &Tail, next: &Tail) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { lex::order(last.iid@, next.iid@); }
    match lex_native::compare(last.iid.as_slice(), next.iid.as_slice()) {
        Ordering::Less => return false,
        Ordering::Greater => return true,
        Ordering::Equal => {}
    }
    if last.system_from != next.system_from { return last.system_from > next.system_from; }
    if last.version != next.version { return last.version > next.version; }
    if last.ordinal != next.ordinal { return last.ordinal > next.ordinal; }
    if last.at != next.at { return last.at > next.at; }
    last.plus && !next.plus
}

/// Whether two neighbours are in the order of a section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => 
    ensures out == (lex::before(previous@, key@) || previous@ == key@ && !stands_behind(*last, *next)),
        out ==> !lex::before(key@, previous@),
))]
fn in_order(previous: &[u8], last: &Tail, key: &[u8], next: &Tail) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { lex::order(previous@, key@); }
    match lex_native::compare(previous, key) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => !stands_after(last, next),
    }
}

/// The event and the commit time behind a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some ==> is_end(old(rest).rest(), final(rest).rest())))]
fn event(rest: &mut Reader<'_>, plus: bool) -> Option<(Tail, i64)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = rest.rest(); }
    let Ok(iid) = rest.array::<16>() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost one = rest.rest(); }
    let Ok(system_from) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost two = rest.rest(); }
    let Ok(version) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost three = rest.rest(); }
    let Ok(ordinal) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost four = rest.rest(); }
    let Ok(at) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost five = rest.rest(); }
    let Ok(time) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(whole =~= whole.take(0) + whole);
        a_part_leaves_an_end(whole, whole, iid@, one);
        a_part_leaves_an_end(whole, one, big_endian::bytes(system_from), two);
        a_part_leaves_an_end(whole, two, big_endian::bytes(version), three);
        a_part_leaves_an_end(whole, three, big_endian::bytes(ordinal), four);
        a_part_leaves_an_end(whole, four, big_endian::bytes(at), five);
        a_part_leaves_an_end(whole, five, big_endian::bytes(time), rest.rest());
    }
    Some((Tail { iid, system_from: system_from as i64, version, ordinal, at, plus }, time as i64))
}

/// The rows, the length and the bytes of the sums behind a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some ==> is_end(old(rest).rest(), final(rest).rest())))]
fn summary<'a>(rest: &mut Reader<'a>) -> Option<(i64, i64, &'a [u8])> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = rest.rest(); }
    let Ok(rows) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost one = rest.rest(); }
    let Ok(length) = rest.u64_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost two = rest.rest(); }
    let Ok(width) = rest.u32_be() else { return None };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost three = rest.rest(); }
    let width = width as usize;
    if width > rest.left().len() / 16 { return None; }
    let Ok(sums) = rest.take(width * 16) else { return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(whole =~= whole.take(0) + whole);
        a_part_leaves_an_end(whole, whole, big_endian::bytes(rows), one);
        a_part_leaves_an_end(whole, one, big_endian::bytes(length), two);
        a_part_leaves_an_end(whole, two, bytes32(width as u32), three);
        a_part_leaves_an_end(whole, three, sums@, rest.rest());
    }
    Some((rows as i64, length as i64, sums))
}

/// The signed 128-bit numbers in `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == bytes@.len() / 16,
        forall|i: int| 0 <= i < out@.len() ==> spells_number(bytes@.subrange(16 * i, 16 * i + 16), #[trigger] out@[i]),
))]
fn numbers(bytes: &[u8]) -> Vec<i128> {
    let mut rest = Reader::new(bytes);
    let count = bytes.len() / 16;
    let mut sums: Vec<i128> = Vec::with_capacity(count);
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= bytes@.take(0) + bytes@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= count == bytes@.len() / 16,
            sums@.len() == next,
            bytes@ == bytes@.take(16 * next as int) + rest.rest(),
            forall|i: int| 0 <= i < next ==> spells_number(bytes@.subrange(16 * i, 16 * i + 16), #[trigger] sums@[i]),
        decreases count - next,
    ))]
    while next < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost start = rest.rest(); }
        let Ok(high) = rest.u64_be() else { return sums };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost middle = rest.rest(); }
        let Ok(low) = rest.u64_be() else { return sums };
        let number = (((high as u128) << 64u128) | (low as u128)) as i128;
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = 16 * next as int;
            assert(start == big_endian::bytes(high) + middle && middle == big_endian::bytes(low) + rest.rest());
            assert(bytes@.subrange(at, at + 16) =~= big_endian::bytes(high) + big_endian::bytes(low));
            assert(bytes@ =~= bytes@.take(at + 16) + rest.rest());
            assert(spells_number(bytes@.subrange(at, at + 16), number));
        }
        sums.push(number);
        next += 1;
    }
    sums
}

/// The entries of `[lo, hi)` in the bytes of a run, which start at its restart `first`. An empty `hi` is no bound.
/// `shared_most` is the longest prefix that a key may share with the one before it.
///
/// The bytes spell entries whose keys do not fall. Of all that were read, those in the range are given back and no others, in
/// order, and the reading ends at the end of the run or past the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Ok(kept) ==> exists|read: Seq<Spelled>, left: Seq<u8>| {
        &&& #[trigger] spells(run.bytes@, read, left)
        &&& rising(read)
        &&& keys(kept@) == chosen(read, lo@, hi@)
        &&& finished(read, left, first_of(first, run.count), run.count as int, hi@)
    },
))]
pub(super) fn read_run<'a, S: Stored<'a>, B: ReadBody>(
    stored: &mut S, run: Run<'a>, first: Option<(u64, usize)>, lo: &[u8], hi: &[u8], shared_most: usize,
) -> Result<Vec<Read<B>>, S::Refusal> {
    let mut rest = Reader::new(run.bytes);
    let mut kept: Vec<Read<B>> = Vec::with_capacity(run.capacity);
    let nothing: Vec<u8> = Vec::new();
    // The key of the last entry that was read, where it was not kept.
    let mut passed: Option<Vec<u8>> = None;
    let mut last: Option<Tail> = None;
    let mut slot: usize = 0;
    let mut opened = first;
    let (mut index, mut offset) = match first { Some((index, offset)) => (index, offset), None => (run.count, 0) };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost mut read: Seq<Spelled> = Seq::empty();
        let ghost start = index as int;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(spells(run.bytes@, read, rest.rest())) by { reveal(spells); }
        assert(keys(kept@) =~= chosen(read, lo@, hi@)) by { reveal(chosen); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start == first_of(first, run.count),
            index == start + read.len(),
            read.len() == 0 || index <= run.count,
            nothing@.len() == 0,
            spells(run.bytes@, read, rest.rest()),
            rising(read),
            keys(kept@) == chosen(read, lo@, hi@),
            read.len() > 0 ==> last is Some && ends_above(hi@, last_key(read)),
            passed matches Some(key) ==> key@ == last_key(read),
            passed is None && read.len() > 0 ==> kept@.len() > 0 && kept@.last().key@ == last_key(read),
            read.len() == 0 ==> passed is None && kept@.len() == 0,
        decreases run.count - index,
    ))]
    while index < run.count {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = rest.rest(); }
        let Ok(header) = rest.u8() else { return Err(stored.damage("An index section ends inside an entry")) };
        let shared = (header >> 1u8) as usize;
        let restart = match opened { Some((at, _)) => at == index, None => false };
        if restart {
            let expected = match opened { Some((_, expected)) => expected, None => offset };
            if offset != expected || shared != 0 { return Err(stored.damage("An index restart does not start its entry")); }
        }
        let previous: &[u8] = match &passed {
            Some(key) => key.as_slice(),
            None => if kept.len() > 0 { kept[kept.len() - 1].key.as_slice() } else { nothing.as_slice() },
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(previous@ =~= last_key(read)); }
        if shared > shared_most || shared > previous.len() {
            return Err(stored.damage("An index key prefix exceeds its predecessor or limit"));
        }
        let Ok(suffix) = rest.prefixed32_be(usize::MAX) else { return Err(stored.damage("An index section ends inside an entry")) };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost behind_key = rest.rest(); }
        if !restart && shared < shared_most && suffix.len() > 0 && shared < previous.len() && suffix[0] == previous[shared] {
            return Err(stored.damage("An index key prefix is not maximal"));
        }
        if shared != 0 { stored.charge(shared)?; }
        let (prefix, _) = previous.split_at(shared);
        let mut key: Vec<u8> = Vec::with_capacity(if suffix.len() < usize::MAX - shared { shared + suffix.len() } else { shared });
        key.extend_from_slice(prefix);
        key.extend_from_slice(suffix);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(key@ =~= last_key(read).take(shared as int) + suffix@);
            assert(before =~= seq![header] + bytes32(suffix@.len() as u32) + suffix@ + behind_key);
        }
        if !KeySpan::new(lo, hi).reaches(key.as_slice()) {
            #[cfg(verus_keep_ghost)]
            proof! {
                let one = Spelled { header, suffix: suffix@, key: key@, behind: Seq::empty() };
                assert(before =~= front(one) + one.behind + behind_key);
                one_more(run.bytes@, read, one, behind_key);
                one_more_chosen(read, one, lo@, hi@);
                if read.len() > 0 && lex::before(one.key, last_key(read)) { lex::transitive(one.key, last_key(read), hi@); }
                one_more_rises(read, one);
                assert(read.push(one).last() == one);
                assert(finished(read.push(one), behind_key, start, run.count as int, hi@));
                assert(spells(run.bytes@, read.push(one), behind_key));
            }
            return Ok(kept);
        }
        let continuing = stored.continuing(key.as_slice());
        if run.whole && stored.planned(index, continuing) != restart {
            return Err(stored.damage("An index section's restart directory disagrees with its blocks"));
        }
        if restart {
            if continuing { return Err(stored.damage("An index restart falls inside a payload block")); }
            if slot == usize::MAX { return Err(stored.damage("An index section's restart directory exceeds the section")); }
            slot += 1;
            opened = stored.restart(slot);
        }
        let Some((tail, time)) = event(&mut rest, header & 1u8 != 0) else {
            return Err(stored.damage("An index section ends inside an entry"));
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost behind_event = rest.rest(); }
        let ordered = match &last { Some(last) => in_order(previous, last, key.as_slice(), &tail), None => true };
        if !ordered { return Err(stored.damage("An index section's entries are out of order")); }
        let selected = KeySpan::new(lo, hi).holds(key.as_slice());
        let (taken, payload) = stored.payload(continuing, rest.left(), selected && B::copies_payload())?;
        let Ok(_) = rest.take(taken) else { return Err(stored.damage("An index section ends inside an entry")) };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost behind_payload = rest.rest(); }
        let Some((rows, length, sums)) = summary(&mut rest) else { return Err(stored.damage("Truncated section sums")) };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = kept@;
            let ghost after = rest.rest();
            let ghost behind = behind_key.take(behind_key.len() - after.len());
            let ghost one = Spelled { header, suffix: suffix@, key: key@, behind };
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(behind_event =~= behind_event.take(behind_event.len() - behind_payload.len()) + behind_payload);
            a_part_leaves_an_end(behind_key, behind_event, behind_event.take(behind_event.len() - behind_payload.len()), behind_payload);
            a_part_leaves_an_end(behind_key, behind_payload, behind_payload.take(behind_payload.len() - after.len()), after);
            assert(before =~= front(one) + one.behind + after);
            one_more(run.bytes@, read, one, after);
            one_more_chosen(read, one, lo@, hi@);
            one_more_rises(read, one);
        }
        last = Some(tail);
        if selected {
            passed = None;
            let body = B::project_body(tail, time, payload, rows, length, sums);
            kept.push(Read { key, body });
        } else {
            passed = Some(key);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if selected { assert(keys(kept@) =~= keys(held).push(one.key)); }
            read = read.push(one);
            assert(last_key(read) == one.key);
        }
        let left = rest.left().len();
        offset = if left <= run.end { run.end - left } else { 0 };
        index += 1;
    }
    if rest.left().len() != 0 || opened.is_some() { return Err(stored.damage("An index section has bytes past its last entry")); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(finished(read, rest.rest(), start, run.count as int, hi@));
        assert(spells(run.bytes@, read, rest.rest()));
    }
    Ok(kept)
}
