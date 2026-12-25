//! The ordered, counted history retained alongside a signed restore.

#![allow(unexpected_cfgs)]

use super::evidence;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::head_word as big_endian;
use rtdb_history::basis::marker_bytes::{append, split};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_history::basis::marker_bytes::{canonical, first, frame, recover};
use rtdb_history::{basis::{RestoreLink, UndoneSpan}, lineage::RestoreMark};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::interval::{clear, covers, wins};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn span(mark: RestoreMark) -> UndoneSpan {
    UndoneSpan { cap: mark.position, marker: mark.at }
}

pub(super) open spec fn history(prior: Seq<RestoreMark>) -> Seq<UndoneSpan> {
    prior.map_values(|m: RestoreMark| span(m))
}
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn answers(
    prior: Seq<RestoreMark>, last: RestoreMark, position: u64, out: Option<RestoreMark>,
) -> bool {
    &&& out is None <==> !covers(span(last), position) && clear(history(prior), position, 0)
    &&& covers(span(last), position) ==> out == Some(last)
    &&& forall|i: int| !covers(span(last), position) && #[trigger] wins(history(prior), position, i)
        ==> out == Some(prior[i])
}
}

/// Prefer the authenticated last record. Only a position it leaves
/// visible can obtain an answer from the compact history.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures answers(prior@, last, position, out),
))]
pub(super) fn undone(prior: &[RestoreMark], last: RestoreMark, position: u64) -> Option<RestoreMark> {
    if last.span().contains(position) { return Some(last); }
    let project = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == span(*mark)))]
        |mark: &RestoreMark| -> UndoneSpan { mark.span() }
    };
    let found = UndoneSpan::newest(
        prior, position, project,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] verus_exec_expr! { Ghost(history(prior@)) },
    )?;
    Some(*found)
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn frontier(rows: Seq<RestoreMark>) -> u64 {
    if rows.len() == 0 { 0 } else { rows.last().at }
}

pub(super) open spec fn ordered(rows: Seq<RestoreMark>) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> canonical(#[trigger] rows[i])
    &&& forall|i: int, j: int| 0 <= i < j < rows.len()
        ==> (#[trigger] rows[i]).at <= (#[trigger] rows[j]).position
}

pub(super) open spec fn admitted(rows: Seq<RestoreMark>, previous: u64, cap: u64) -> bool {
    &&& ordered(rows)
    &&& forall|i: int| 0 <= i < rows.len()
        ==> (#[trigger] rows[i]).at <= cap && rows[i].at <= previous
    &&& 0 < previous <= cap ==> rows.len() > 0 && rows.last().at == previous
}

#[verifier::opaque]
pub(super) open spec fn image(rows: Seq<RestoreMark>) -> Seq<u8>
    decreases rows.len(),
{
    if rows.len() == 0 { Seq::empty() } else { frame(rows[0]) + image(rows.drop_first()) }
}

pub(super) open spec fn timed(rows: Seq<RestoreMark>) -> int
    decreases rows.len(),
{
    if rows.len() == 0 { 0 } else {
        (if rows[0].cap.0 == i64::MIN { 0int } else { 1int }) + timed(rows.drop_first())
    }
}

pub(super) open spec fn represents(
    rows: Seq<RestoreMark>, bytes: Seq<u8>, count: usize, previous: u64, cap: u64,
) -> bool {
    rows.len() == count && admitted(rows, previous, cap) && bytes == image(rows)
}

proof fn boundary(rows: Seq<RestoreMark>, previous: u64, cap: u64)
    requires ordered(rows),
    ensures admitted(rows, previous, cap) <==>
        frontier(rows) <= cap && (previous > cap || frontier(rows) == previous),
{
    if rows.len() > 0 {
        assert(canonical(rows[rows.len() - 1]));
        assert forall|i: int| 0 <= i < rows.len() implies (#[trigger] rows[i]).at <= frontier(rows) by {
            if i < rows.len() - 1 {
                assert(rows[i].at <= rows[rows.len() - 1].position);
            }
        }
    }
}

pub(super) proof fn extend(rows: Seq<RestoreMark>, mark: RestoreMark)
    ensures
        ordered(rows.push(mark)) == (ordered(rows) && frontier(rows) <= mark.position && canonical(mark)),
        frontier(rows.push(mark)) == mark.at,
{
    let next = rows.push(mark);
    assert(next[rows.len() as int] == mark);
    if ordered(next) {
        if rows.len() > 0 {
            assert(next[rows.len() - 1].at <= next[rows.len() as int].position);
        }
        assert forall|i: int| 0 <= i < rows.len() implies canonical(#[trigger] rows[i]) by {
            assert(next[i] == rows[i]);
        }
        assert forall|i: int, j: int| 0 <= i < j < rows.len()
            implies (#[trigger] rows[i]).at <= (#[trigger] rows[j]).position by {
            assert(next[i] == rows[i] && next[j] == rows[j]);
        }
    } else if ordered(rows) && frontier(rows) <= mark.position && canonical(mark) {
        assert forall|i: int, j: int| 0 <= i < j < next.len()
            implies (#[trigger] next[i]).at <= (#[trigger] next[j]).position by {
            assert(next[i] == rows[i]);
            if j < rows.len() {
                assert(next[j] == rows[j]);
            } else if i < rows.len() - 1 {
                assert(rows[i].at <= rows[rows.len() - 1].position);
            }
        }
        assert forall|i: int| 0 <= i < next.len() implies canonical(#[trigger] next[i]) by {
            if i < rows.len() { assert(next[i] == rows[i]); }
        }
    }
}

proof fn append_image(rows: Seq<RestoreMark>, mark: RestoreMark)
    ensures image(rows.push(mark)) == image(rows) + frame(mark),
    decreases rows.len(),
{
    reveal(image);
    let next = rows.push(mark);
    if rows.len() == 0 {
        assert(next.drop_first() =~= rows);
        assert(image(rows) + frame(mark) =~= frame(mark) + image(rows));
    } else {
        assert(next.drop_first() =~= rows.drop_first().push(mark));
        append_image(rows.drop_first(), mark);
        vstd::seq_lib::lemma_concat_associative(frame(rows[0]), image(rows.drop_first()), frame(mark));
    }
}

proof fn tail_ordered(rows: Seq<RestoreMark>)
    requires ordered(rows), rows.len() > 0,
    ensures ordered(rows.drop_first()),
{
    let tail = rows.drop_first();
    assert forall|i: int| 0 <= i < tail.len() implies canonical(#[trigger] tail[i]) by {
        assert(tail[i] == rows[i + 1]);
    }
    assert forall|i: int, j: int| 0 <= i < j < tail.len()
        implies (#[trigger] tail[i]).at <= (#[trigger] tail[j]).position by {
        assert(tail[i] == rows[i + 1] && tail[j] == rows[j + 1]);
    }
}

pub(super) proof fn cost(rows: Seq<RestoreMark>)
    requires ordered(rows),
    ensures
        0 <= timed(rows) <= rows.len(),
        image(rows).len() == 16 * rows.len() + 8 * timed(rows),
    decreases rows.len(),
{
    reveal(image);
    if rows.len() > 0 {
        let tail = rows.drop_first();
        tail_ordered(rows);
        recover(rows[0], image(tail));
        cost(tail);
    }
}

proof fn first_row(rows: Seq<RestoreMark>, suffix: Seq<u8>)
    requires ordered(rows), rows.len() > 0,
    ensures first(image(rows) + suffix) == Some((rows[0], image(rows.drop_first()) + suffix)),
{
    reveal(image);
    let tail = image(rows.drop_first());
    vstd::seq_lib::lemma_concat_associative(frame(rows[0]), tail, suffix);
    recover(rows[0], tail + suffix);
}

/// Equal prefixes of a body can end only on whole markers. There
/// is no ambiguity between consuming another mark and consuming zero
/// bytes, even though marks have two different widths.
pub(super) proof fn prefix(saved: Seq<RestoreMark>, read: Seq<RestoreMark>, rest: Seq<u8>)
    requires ordered(saved), ordered(read), image(read) + rest == image(saved),
    ensures
        read.len() <= saved.len(),
        read == saved.take(read.len() as int),
        rest == image(saved.skip(read.len() as int)),
        rest.len() == 0 <==> read.len() == saved.len(),
    decreases read.len(),
{
    cost(saved);
    cost(read);
    if read.len() == 0 {
        assert(read =~= saved.take(0));
        assert(saved.skip(0) =~= saved);
        assert(image(read) + rest =~= rest);
    } else {
        assert(saved.len() > 0);
        tail_ordered(saved);
        tail_ordered(read);
        let short = read.drop_first();
        let long = saved.drop_first();
        first_row(read, rest);
        first_row(saved, seq![]);
        assert(image(saved) + seq![] =~= image(saved));
        assert(image(long) + seq![] =~= image(long));
        assert(saved[0] == read[0]);
        assert(image(short) + rest == image(long));
        prefix(long, short, rest);
        assert(saved.skip(read.len() as int) =~= long.skip(short.len() as int));
        assert(read =~= seq![read[0]] + short);
        assert(saved.take(read.len() as int) =~= seq![saved[0]] + long.take(short.len() as int));
    }
}
}

/// A surviving interval must end by the new cap. The signed predecessor
/// must itself survive when its marker lies at or below that cap. Zero
/// denotes an empty prefix because every marker strictly follows its cap.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures out == (at <= cap && at <= previous && (previous > cap || at == previous)),
))]
pub(super) fn closes(previous: u64, cap: u64, at: u64) -> bool {
    at <= cap && (previous > cap || at == previous)
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
spec fn progress(rows: Seq<RestoreMark>, seen: Seq<RestoreMark>, rest: Seq<u8>) -> bool {
    &&& seen.len() <= rows.len()
    &&& seen == rows.take(seen.len() as int)
    &&& rest == image(rows.skip(seen.len() as int))
}

proof fn next_row(rows: Seq<RestoreMark>, seen: Seq<RestoreMark>, rest: Seq<u8>)
    requires ordered(rows), progress(rows, seen, rest), seen.len() < rows.len(),
    ensures ({
        let mark = rows[seen.len() as int];
        let tail = image(rows.skip(seen.len() as int + 1));
        &&& first(rest) == Some((mark, tail))
        &&& frontier(seen) <= mark.position
        &&& progress(rows, seen.push(mark), tail)
    }),
{
    let n = seen.len() as int;
    let more = rows.skip(n);
    let mark = rows[n];
    assert(more[0] == mark);
    assert(more.drop_first() =~= rows.skip(n + 1));
    assert(seen.push(mark) =~= rows.take(n + 1));
    if n > 0 { assert(seen[n - 1] == rows[n - 1]); }
    reveal(image);
    recover(mark, image(more.drop_first()));
}

proof fn completed(rows: Seq<RestoreMark>, seen: Seq<RestoreMark>, rest: Seq<u8>)
    requires progress(rows, seen, rest), rows.len() == seen.len(),
    ensures seen == rows, rest.len() == 0,
{
    reveal(image);
    assert(rows.take(rows.len() as int) =~= rows);
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out == admitted(rows@, previous, cap),
        out ==> final(bytes)@ == old(bytes)@ + image(rows@),
))]
pub(super) fn write(bytes: &mut Vec<u8>, rows: &[RestoreMark], previous: u64, cap: u64) -> bool {
    let mut at = 0u64;
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        reveal(image);
        assert(old(bytes)@ + image(rows@.take(0)) =~= old(bytes)@);
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rows@.len(),
            ordered(rows@.take(i as int)),
            at == frontier(rows@.take(i as int)),
            bytes@ == old(bytes)@ + image(rows@.take(i as int)),
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        let mark = rows[i];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let prefix = rows@.take(i as int);
            if ordered(rows@) {
                if i > 0 { assert(prefix.last() == rows@[i - 1]); }
                assert(at <= mark.position && canonical(mark));
            }
            extend(prefix, mark);
            assert(rows@.take(i + 1) =~= prefix.push(mark));
            append_image(prefix, mark);
            vstd::seq_lib::lemma_concat_associative(old(bytes)@, image(prefix), frame(mark));
        }
        if mark.position < at || !append(bytes, mark) { return false; }
        at = mark.at;
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(rows@.take(i as int) =~= rows@);
        boundary(rows@, previous, cap);
    }
    closes(previous, cap, at)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Some(rows) ==> represents(rows@, bytes@, count, previous, cap),
        forall|rows: Seq<RestoreMark>| #[trigger] represents(rows, bytes@, count, previous, cap)
            ==> (out matches Some(got) && got@ == rows),
))]
pub(super) fn read(bytes: &[u8], count: usize, previous: u64, cap: u64) -> Option<Vec<RestoreMark>> {
    let mut seen = Vec::with_capacity(if count < 64 { count } else { 64 });
    let mut rest = bytes;
    let mut at = 0u64;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        reveal(image);
        assert(image(seen@) + rest@ =~= bytes@);
        assert forall|rows: Seq<RestoreMark>| #[trigger] represents(rows, bytes@, count, previous, cap)
            implies progress(rows, seen@, rest@) by {
            assert(rows.skip(0) =~= rows);
            assert(rows.take(0) =~= seen@);
        }
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            seen@.len() <= count, ordered(seen@), frontier(seen@) == at,
            bytes@ == image(seen@) + rest@,
            forall|rows: Seq<RestoreMark>| #[trigger] represents(rows, bytes@, count, previous, cap)
                ==> progress(rows, seen@, rest@),
        decreases count - seen@.len(),
    ))]
    while seen.len() < count {
        let decoded = split(rest);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|rows: Seq<RestoreMark>| #[trigger] represents(rows, bytes@, count, previous, cap)
                implies (decoded matches Some((mark, tail))
                    && mark.position >= at && progress(rows, seen@.push(mark), tail@)) by {
                next_row(rows, seen@, rest@);
            }
        }
        let (mark, tail) = decoded?;
        if mark.position < at { return None; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            extend(seen@, mark);
            append_image(seen@, mark);
            vstd::seq_lib::lemma_concat_associative(image(seen@), frame(mark), tail@);
        }
        seen.push(mark);
        at = mark.at;
        rest = tail;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        boundary(seen@, previous, cap);
        assert forall|rows: Seq<RestoreMark>| #[trigger] represents(rows, bytes@, count, previous, cap)
            implies rows == seen@ && rest@.len() == 0 by {
            completed(rows, seen@, rest@);
        }
    }
    if !rest.is_empty() || !closes(previous, cap, at) { return None; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(bytes@ =~= image(seen@)); }
    Some(seen)
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn framed(seal: Seq<u8>, rows: Seq<RestoreMark>) -> Seq<u8> {
    evidence::field(seal) + (big_endian::bytes32(rows.len() as u32) + image(rows))
}

pub(super) open spec fn payload(rest: Seq<u8>) -> Seq<u8> {
    evidence::remaining(rest).skip(4)
}

pub(super) proof fn recover_history(seal: Seq<u8>, rows: Seq<RestoreMark>)
    requires seal.len() <= u32::MAX, rows.len() <= u32::MAX,
    ensures ({
        let bytes = framed(seal, rows);
        &&& evidence::complete(bytes)
        &&& evidence::content(bytes) == seal
        &&& evidence::remaining(bytes).len() >= 4
        &&& big_endian::value32(evidence::remaining(bytes)) == rows.len()
        &&& payload(bytes) == image(rows)
        &&& bytes.len() == 8 + seal.len() + image(rows).len()
    }),
{
    let count = rows.len() as u32;
    let suffix = big_endian::bytes32(count) + image(rows);
    evidence::field_inverse(seal, suffix);
    big_endian::value_bytes32(count);
    assert(suffix.take(4) =~= big_endian::bytes32(count));
    assert(suffix.skip(4) =~= image(rows));
}
}

/// The newest authenticated restore remains opaque to the list
/// codec. The caller opens its predecessor and cap in the database
/// and replication scope before reading the older marks.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Some <==> evidence::complete(raw@) && evidence::remaining(raw@).len() >= 4,
        out matches Some((seal, count, body)) ==> {
            &&& seal@ == evidence::content(raw@)
            &&& count == big_endian::value32(evidence::remaining(raw@))
            &&& body@ == payload(raw@)
            &&& raw@ == evidence::field(seal@) + (big_endian::bytes32(count as u32) + body@)
        },
))]
pub(super) fn unpack(raw: &[u8]) -> Option<(&[u8], usize, &[u8])> {
    let (seal, tail) = evidence::take_evidence(raw)?;
    let (count, body) = evidence::split_length(tail)?;
    Some((seal, count as usize, body))
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Some <==> seal@.len() <= u32::MAX && rows@.len() <= u32::MAX
            && admitted(rows@, previous, cap),
        out matches Some(bytes) ==> bytes@ == framed(seal@, rows@)
            && bytes@.len() == 8 + seal@.len() + 16 * rows@.len() + 8 * timed(rows@),
))]
pub(super) fn pack(seal: &[u8], rows: &[RestoreMark], previous: u64, cap: u64) -> Option<Vec<u8>> {
    if seal.len() > u32::MAX as usize || rows.len() > u32::MAX as usize { return None; }
    let mut bytes = Vec::new();
    evidence::append_field(&mut bytes, seal);
    evidence::append_length(&mut bytes, rows.len() as u32);
    if !write(&mut bytes, rows, previous, cap) { return None; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        cost(rows@);
        recover_history(seal@, rows@);
        vstd::seq_lib::lemma_concat_associative(
            evidence::field(seal@), big_endian::bytes32(rows@.len() as u32), image(rows@),
        );
        assert(bytes@ =~= framed(seal@, rows@));
    }
    Some(bytes)
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn retained(
    full: Seq<RestoreMark>, cap: u64, kept: Seq<RestoreMark>,
) -> bool {
    &&& kept.len() <= full.len()
    &&& kept == full.take(kept.len() as int)
    &&& forall|i: int| 0 <= i < kept.len() ==> (#[trigger] full[i]).at <= cap
    &&& forall|i: int| kept.len() <= i < full.len() ==> cap <= (#[trigger] full[i]).position
}

proof fn surviving(full: Seq<RestoreMark>, cap: u64, kept: Seq<RestoreMark>)
    requires full.len() > 0, ordered(full), retained(full, cap, kept),
    ensures
        clear(history(full), cap, 0),
        admitted(kept, full.last().at, cap),
{
    assert forall|i: int| 0 <= i < full.len()
        implies !covers(#[trigger] history(full)[i], cap) by {
        assert(history(full)[i] == span(full[i]));
    }
    assert forall|i: int| 0 <= i < kept.len()
        implies (#[trigger] kept[i]).at <= cap && kept[i].at <= full.last().at by {
        assert(kept[i] == full[i]);
        if i < full.len() - 1 { assert(full[i].at <= full[full.len() - 1].position); }
    }
    assert forall|i: int, j: int| 0 <= i < j < kept.len()
        implies (#[trigger] kept[i]).at <= (#[trigger] kept[j]).position by {
        assert(kept[i] == full[i] && kept[j] == full[j]);
    }
    if full.last().at <= cap {
        assert(canonical(full[full.len() - 1]));
        assert(kept.len() == full.len());
        assert(kept =~= full);
    }
}
}

/// Reuse the opened list. A newly subsumed last mark never has to
/// enter the vector, even temporarily.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires ordered(prior@), frontier(prior@) <= last.position, canonical(last),
    ensures
        out is Some <==> clear(history(prior@.push(last)), cap, 0),
        out matches Some(kept) ==> retained(prior@.push(last), cap, kept@)
            && admitted(kept@, last.at, cap),
))]
pub(super) fn prune(mut prior: Vec<RestoreMark>, last: RestoreMark, cap: u64) -> Option<Vec<RestoreMark>> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        extend(prior@, last);
        let full = prior@.push(last);
        assert(history(full)[prior@.len() as int] == span(last));
        assert forall|i: int| 0 <= i < prior@.len()
            implies (#[trigger] history(prior@)[i]) == history(full)[i] by {
            assert(full[i] == prior@[i]);
        }
    }
    if last.at <= cap {
        prior.push(last);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(prior@.take(prior@.len() as int) =~= prior@);
            assert forall|i: int| 0 <= i < prior@.len() implies (#[trigger] prior@[i]).at <= cap by {
                if i < prior@.len() - 1 { assert(prior@[i].at <= prior@[prior@.len() - 1].position); }
            }
            surviving(prior@, cap, prior@);
        }
        return Some(prior);
    }
    if last.position < cap { return None; }
    let project = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == span(*mark)))]
        |mark: &RestoreMark| -> UndoneSpan { mark.span() }
    };
    let keep = UndoneSpan::retained_prefix(
        &prior, cap, project,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] verus_exec_expr! { Ghost(history(prior@)) },
    )?;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let full = prior@.push(last);
        assert(full.take(keep as int) =~= prior@.take(keep as int));
        assert forall|i: int| 0 <= i < keep implies (#[trigger] full[i]).at <= cap by {
            assert(full[i] == prior@[i] && history(prior@)[i] == span(prior@[i]));
        }
        assert forall|i: int| keep <= i < full.len() implies cap <= (#[trigger] full[i]).position by {
            if i < prior@.len() {
                assert(full[i] == prior@[i] && history(prior@)[i] == span(prior@[i]));
            }
        }
        surviving(full, cap, prior@.take(keep as int));
    }
    prior.truncate(keep);
    Some(prior)
}

/// What a head's restores say of one restore whose record is committed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum RestoreShown {
    /// The head lists it.
    Listed,
    /// The head does not list it, and lists a later restore to its cut or below. Such a restore drops the marks above its
    /// cut from the list, so the list alone no longer says whether this one was shown.
    Covered,
    /// The head never showed it.
    Absent,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn covered(full: Seq<RestoreMark>, mark: RestoreMark) -> bool {
    exists|i: int| 0 <= i < full.len() && (#[trigger] full[i]).position <= mark.position && mark.at < full[i].at
}

/// The restore that drops a mark covers it.
pub(super) proof fn dropped_is_covered(
    full: Seq<RestoreMark>, next: RestoreMark, kept: Seq<RestoreMark>, i: int,
)
    requires
        ordered(full), retained(full, next.position, kept), kept.len() <= i < full.len(), full.last().at < next.at,
    ensures covered(kept.push(next), full[i]),
{
    if i < full.len() - 1 {
        assert(full[i].at <= full[full.len() - 1].position);
        assert(canonical(full[full.len() - 1]));
    }
    let shown = kept.push(next);
    assert(shown[kept.len() as int] == next);
}

/// A covered mark stays covered by every later list.
pub(super) proof fn covered_stays(
    full: Seq<RestoreMark>, next: RestoreMark, kept: Seq<RestoreMark>, mark: RestoreMark,
)
    requires
        ordered(full), retained(full, next.position, kept), full.len() > 0, full.last().at < next.at, covered(full, mark),
    ensures covered(kept.push(next), mark),
{
    let i = choose|i: int| 0 <= i < full.len() && (#[trigger] full[i]).position <= mark.position && mark.at < full[i].at;
    let shown = kept.push(next);
    if i < kept.len() {
        assert(shown[i] == full[i]);
    } else {
        if i < full.len() - 1 {
            assert(full[i].at <= full[full.len() - 1].position);
            assert(canonical(full[full.len() - 1]));
        }
        assert(shown[kept.len() as int] == next);
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (a == b)))]
fn same(a: RestoreMark, b: RestoreMark) -> bool {
    a.position == b.position && a.at == b.at && a.cap.0 == b.cap.0
}

/// Whether the head that lists `prior` and then `last` shows the restore of `mark`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Listed <==> prior@.push(last).contains(mark),
        out is Covered <==> !prior@.push(last).contains(mark) && covered(prior@.push(last), mark),
))]
pub(super) fn shown(prior: &[RestoreMark], last: RestoreMark, mark: RestoreMark) -> RestoreShown {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(prior@.push(last)[prior@.len() as int] == last); }
    if same(last, mark) { return RestoreShown::Listed; }
    let mut covers = last.position <= mark.position && mark.at < last.at;
    let mut i = 0usize;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= prior@.len(), last != mark,
            forall|j: int| 0 <= j < i ==> (#[trigger] prior@[j]) != mark,
            covers ==> covered(prior@.push(last), mark),
            !covers ==> !(last.position <= mark.position && mark.at < last.at),
            !covers ==> forall|j: int| 0 <= j < i
                ==> !((#[trigger] prior@[j]).position <= mark.position && mark.at < prior@[j].at),
        decreases prior@.len() - i,
    ))]
    while i < prior.len() {
        let row = prior[i];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(prior@.push(last)[i as int] == row); }
        if same(row, mark) { return RestoreShown::Listed; }
        if row.position <= mark.position && mark.at < row.at { covers = true; }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let full = prior@.push(last);
        assert forall|j: int| 0 <= j < full.len() implies (#[trigger] full[j]) != mark by {
            if j < prior@.len() { assert(full[j] == prior@[j]); }
        }
        if !covers {
            assert forall|j: int| 0 <= j < full.len()
                implies !((#[trigger] full[j]).position <= mark.position && mark.at < full[j].at) by {
                if j < prior@.len() { assert(full[j] == prior@[j]); }
            }
        }
    }
    if covers { RestoreShown::Covered } else { RestoreShown::Absent }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn projected_mark(link: RestoreLink) -> RestoreMark {
    RestoreMark {
        position: link.cap.0, at: link.marker.0,
        cap: match link.cap_time { Some(t) => t, None => Timestamp(i64::MIN) },
    }
}
}

/// Admission shares predecessor, version and clock order with the
/// checkpoint fold. The signed log position advances independently.
/// The stored predecessor can be subsumed after this check.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        held matches Some((rows, last, _)) ==> {
            &&& ordered(rows@) && frontier(rows@) <= last.cap.0
            &&& last.canonical() && last.cap.0 < last.marker.0
        },
    ensures
        out is Some <==> at > 0 && match held {
            None => RestoreLink::successor(None, named, next),
            Some((rows, last, slot)) => {
                &&& slot < at
                &&& RestoreLink::successor(Some(last), named, next)
                &&& clear(history(rows@.push(projected_mark(last))), next.cap.0, 0)
            },
        },
        out matches Some(kept) ==> {
            &&& next.record(named)
            &&& admitted(kept@, named.unwrap_or(0), next.cap.0)
            &&& match held {
                None => kept@.len() == 0,
                Some((rows, last, _)) => retained(rows@.push(projected_mark(last)), next.cap.0, kept@),
            }
        },
))]
pub(super) fn advance(
    held: Option<(Vec<RestoreMark>, RestoreLink, u64)>, named: Option<u64>, next: RestoreLink, at: u64,
) -> Option<Vec<RestoreMark>> {
    if at == 0 { return None; }
    match held {
        None => {
            if !next.follows(None, named) { return None; }
            Some(Vec::new())
        }
        Some((rows, last, slot)) => {
            if slot >= at || !next.follows(Some(last), named) { return None; }
            prune(rows, last.mark(), next.cap.0)
        }
    }
}
