//! Admission after the descriptor walk, before allocating a reply or yielding a page.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::erase_observation::{Sent, observed};
use rtdb_value::lex;
use std::cmp::Ordering;

use super::request_step::Scalar;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!too_many && frame <= 67108864 && memory <= 134217728),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.decoderBudget
pub(super) fn within_budget(too_many: bool, frame: usize, memory: usize) -> bool {
    !too_many && frame <= 64 * 1024 * 1024 && memory <= 128 * 1024 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (answers == 1 && complete && !(speculative || audit)),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.committedPage
pub(super) fn one_page(complete: bool, speculative: bool, audit: bool, answers: usize) -> bool {
    complete && !speculative && !audit && answers == 1
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.addressed
pub(super) open spec fn same_database_spec(received: Seq<u8>, requested: Seq<u8>) -> bool {
    requested.len() == 16 && received == requested
}

// lean-link: wire_evidence = RTDB.Read.WireEvidence.addressedOutcome
pub(super) open spec fn envelope_spec(received: Seq<u8>, requested: Seq<u8>, present: bool) -> bool {
    same_database_spec(received, requested) && present
}

// lean-link: wire_evidence = RTDB.Read.WireEvidence.exactCut
pub(super) open spec fn select_cut_spec(
    database: Seq<u8>, request: Seq<u8>, position: u64, requested: u64, timed: bool,
) -> bool {
    same_database_spec(database, request) && position == requested && (position > 0 || !timed)
}
}

/// Both the envelope and the nested cut must name the requested database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_database_spec(received@, requested@),
))]
fn same_database(received: &[u8], requested: &[u8]) -> bool {
    received.len() == 16 && matches!(lex::compare(received, requested), Ordering::Equal)
}

pub(super) enum Envelope<T> {
    Foreign,
    Missing,
    Addressed(T),
}

/// A foreign envelope cannot supply a refusal or even report a missing outcome for this request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Foreign <==> requested@.len() != 16 || received@ != requested@,
        out is Missing <==> requested@.len() == 16 && received@ == requested@ && outcome is None,
        (out is Addressed) == envelope_spec(received@, requested@, outcome is Some),
        out matches Envelope::Addressed(value) ==> outcome == Some(value),
))]
pub(super) fn envelope<T>(received: &[u8], requested: &[u8], outcome: Option<T>) -> Envelope<T> {
    if !same_database(received, requested) {
        return Envelope::Foreign;
    }
    match outcome {
        Some(value) => Envelope::Addressed(value),
        None => Envelope::Missing,
    }
}

/// A certificate is optional. When supplied, it must open a single log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (certificate is None || certificate == Some(true)),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.knownOpening
fn known_opening(certificate: Option<bool>) -> bool {
    match certificate {
        None => true,
        Some(single_log) => single_log,
    }
}

#[derive(Clone, Copy)]
pub(super) enum Selection {
    Unavailable,
    TimedGenesis,
    Exact(u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unavailable <==> request@.len() != 16 || database@ != request@ || position != requested,
        out is TimedGenesis <==> request@.len() == 16 && database@ == request@
            && position == requested && position == 0 && timed,
        (out is Exact) == select_cut_spec(database@, request@, position, requested, timed),
        out matches Selection::Exact(at) ==> at == position && at == requested,
))]
pub(super) fn select_cut(database: &[u8], request: &[u8], position: u64, requested: u64, timed: bool) -> Selection {
    let database_matches = same_database(database, request);
    if !database_matches || position != requested {
        Selection::Unavailable
    } else if position == 0 && timed {
        Selection::TimedGenesis
    } else {
        Selection::Exact(position)
    }
}

pub(super) enum Evidence {
    UnknownOpening,
    Insufficient,
    Observed(Option<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.pageEvidence
pub(super) open spec fn page_evidence_spec(
    certificate: Option<bool>, position: u64, version: Option<u64>, through: Option<u64>,
) -> bool {
    certificate != Some(false) && (match through {
        None => version is Some,
        Some(looked) => version is None && position <= looked,
    })
}
}

/// A negative observation must cover the selected cut, even when no certificate was sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnknownOpening <==> certificate == Some(false),
        out is Insufficient <==> certificate != Some(false)
            && !rtdb_domain::erase_observation::covers(sent, position),
        (out is Observed) == page_evidence_spec(certificate, position,
            match sent { Sent::Version(v) => Some(v), _ => None },
            match sent { Sent::NoneThrough(n) => Some(n), _ => None }),
        out matches Evidence::Observed(Some(v)) ==> sent == Sent::Version(v),
        out matches Evidence::Observed(None) ==> (sent matches Sent::NoneThrough(n) && position <= n),
))]
pub(super) fn page_evidence(certificate: Option<bool>, position: u64, sent: Sent) -> Evidence {
    #[cfg(verus_keep_ghost)]
    proof! {
        match certificate {
            None | Some(true) | Some(false) => {}
        }
    }
    if !known_opening(certificate) {
        return Evidence::UnknownOpening;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        match sent {
            Sent::Nothing | Sent::Unnamed | Sent::Version(_) | Sent::NoneThrough(_) => {}
        }
    }
    match observed(sent, position) {
        Ok(version) => Evidence::Observed(version),
        Err(_) => Evidence::Insufficient,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes > 0 && !(ranked_resume || ranked_meta)),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.primaryPayload
fn primary_rows(bytes: usize, ranked_resume: bool, ranked_meta: bool) -> bool {
    bytes != 0 && !ranked_resume && !ranked_meta
}

pub(super) struct Rows<T> {
    pub(super) bytes: usize,
    pub(super) ranked_resume: bool,
    pub(super) ranked_meta: bool,
    pub(super) payload: T,
}

pub(super) enum Answer<T> {
    Unwitnessed,
    WrongShape,
    Invalid,
    Usable(T),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.witnessedPayload
pub(super) open spec fn answer_spec(
    witnessed: bool, bytes: Option<usize>, ranked_resume: bool, ranked_meta: bool,
) -> bool {
    witnessed && (match bytes {
        Some(n) => n > 0 && !ranked_resume && !ranked_meta,
        None => false,
    })
}
}

/// Witness agreement precedes shape checks. Only the original Arrow bytes and resume can pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Usable) == answer_spec(witnessed,
            match rows { Some(r) => Some(r.bytes), None => None },
            (rows matches Some(r) && r.ranked_resume),
            (rows matches Some(r) && r.ranked_meta)),
        out is Unwitnessed <==> !witnessed,
        out is WrongShape <==> witnessed && rows is None,
        out is Invalid <==> witnessed && (rows matches Some(r) && (r.bytes == 0 || r.ranked_resume || r.ranked_meta)),
        out is Usable <==> witnessed && (rows matches Some(r) && r.bytes > 0 && !r.ranked_resume && !r.ranked_meta),
        out matches Answer::Usable(value) ==> (rows matches Some(r) && value == r.payload),
))]
pub(super) fn answer<T>(witnessed: bool, rows: Option<Rows<T>>) -> Answer<T> {
    if !witnessed {
        return Answer::Unwitnessed;
    }
    let rows = match rows {
        Some(rows) => rows,
        None => return Answer::WrongShape,
    };
    if primary_rows(rows.bytes, rows.ranked_resume, rows.ranked_meta) {
        Answer::Usable(rows.payload)
    } else {
        Answer::Invalid
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn strictly_later(
    old_key: Seq<u8>, new_key: Seq<u8>, previous: Option<i64>, next: Option<i64>,
) -> bool {
    match (previous, next) {
        (None, None) => lex::before(old_key, new_key),
        (Some(a), Some(b)) => lex::before(old_key, new_key) || (old_key == new_key && b > a),
        _ => false,
    }
}
}

/// The byte order comes from the storage keys. Only equal keys compare their valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> strictly_later(old_key@, new_key@, previous, next),
))]
pub(super) fn advances(old_key: &[u8], new_key: &[u8], previous: Option<i64>, next: Option<i64>) -> bool {
    let order = lex::compare(old_key, new_key);
    let greater = matches!(order, Ordering::Less);
    let equal = matches!(order, Ordering::Equal);
    after_key(greater, equal, previous, next)
}

/// Key order cannot change the arity of a continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match previous {
        None => greater && next is None,
        Some(old) => match next { None => false, Some(new) => greater || (equal && old < new) },
    }),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.afterKey
fn after_key(greater: bool, equal: bool, previous: Option<i64>, next: Option<i64>) -> bool {
    match (previous, next) {
        (None, None) => greater,
        (Some(a), Some(b)) => greater || (equal && a < b),
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (length > 0 && ((arity == 1 && !timed) || (arity == 2 && timed))),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.cursorShape
fn cursor_shape(arity: usize, length: usize, timed: bool) -> bool {
    let expected = if timed { 2usize } else { 1usize };
    length != 0 && arity == expected
}

#[derive(Clone, Copy)]
pub(super) enum Cursor<'a> {
    Malformed,
    Key(&'a [u8], Option<i64>),
}

#[cfg(verus_keep_ghost)]
verus! {
/// A wrong tag projects to None. An omitted time projects to Some(None).
// lean-link: wire_evidence = RTDB.Read.WireEvidence.cursorPosition
pub(super) open spec fn cursor_position_spec(
    arity: usize, key: Option<Seq<u8>>, tail: Option<Option<i64>>,
) -> Option<(Seq<u8>, Option<i64>)> {
    match key {
        None => None,
        Some(bytes) => match tail {
            None => None,
            Some(start) => if bytes.len() > 0 && arity == (match start {
                None => 1usize,
                Some(_) => 2usize,
            }) {
                Some((bytes, start))
            } else {
                None
            },
        },
    }
}
}

/// Only a nonempty binary key, optionally followed by one valid time, can resume a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (match out {
            Cursor::Malformed => None,
            Cursor::Key(key, time) => Some((key@, time)),
        }) == cursor_position_spec(arity,
            match first { Some(Scalar::Binary(key)) => Some(key@), _ => None },
            match second {
                None => Some(None),
                Some(Scalar::TimestampMicros(start)) => Some(Some(start)),
                _ => None,
            }),
        out is Key <==> (first matches Some(Scalar::Binary(bytes)) && bytes@.len() > 0)
            && ((arity == 1 && second is None)
                || (arity == 2 && (second matches Some(Scalar::TimestampMicros(_))))),
        out matches Cursor::Key(key, time) ==> first == Some(Scalar::Binary(key))
            && second == match time {
                None => None,
                Some(start) => Some(Scalar::TimestampMicros(start)),
            },
))]
pub(super) fn cursor_position<'a>(
    arity: usize, first: Option<Scalar<'a>>, second: Option<Scalar<'a>>,
) -> Cursor<'a> {
    let bytes = match first {
        Some(Scalar::Binary(bytes)) => bytes,
        _ => return Cursor::Malformed,
    };
    let start = match second {
        Some(Scalar::TimestampMicros(time)) => Some(time),
        None => None,
        _ => return Cursor::Malformed,
    };
    if !cursor_shape(arity, bytes.len(), start.is_some()) {
        return Cursor::Malformed;
    }
    Cursor::Key(bytes, start)
}

pub(super) enum Progress {
    Malformed,
    Stalled,
    Forward,
}

/// Only an absent predecessor starts a scan. A malformed predecessor cannot reset progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Malformed <==> next is Malformed || previous == Some(Cursor::Malformed),
        out is Forward <==> match (previous, next) {
            (None, Cursor::Key(_, _)) => true,
            (Some(Cursor::Key(a, x)), Cursor::Key(b, y)) => strictly_later(a@, b@, x, y),
            _ => false,
        },
))]
pub(super) fn progress(previous: Option<Cursor<'_>>, next: Cursor<'_>) -> Progress {
    let (key, time) = match next {
        Cursor::Malformed => return Progress::Malformed,
        Cursor::Key(key, time) => (key, time),
    };
    match previous {
        None => Progress::Forward,
        Some(Cursor::Malformed) => Progress::Malformed,
        Some(Cursor::Key(old, start)) => {
            if advances(old, key, start, time) { Progress::Forward } else { Progress::Stalled }
        }
    }
}
