//! Pure wire-request framing, resume-budget, witness, and cut-evidence decisions
//! for `adapter-services/src/protocol/decode/data.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnswerWitnessKind {
    Unasked,
    Recorded,
    Inline,
}

/// Whether a thread-local decode scratch buffer may be retained (at most 64 KiB).
#[cfg_attr(verus_keep_ghost, verus_spec(keep =>
    ensures
        keep == (capacity <= 65536),
))]
pub fn scratch_buffer_reusable(capacity: usize) -> bool {
    capacity <= 65536
}

/// Only a nonempty bounded token with a full database address receives section credit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (token > 0 && token <= maximum && database == Some(16usize)),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.sectionCredit
pub(super) fn section_credit(token: usize, maximum: usize, database: Option<usize>) -> bool {
    matches!(database, Some(16)) && token != 0 && token <= maximum
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: wire_evidence = RTDB.Read.WireEvidence.payloadCharge
pub(super) open spec fn payload_bytes_spec(frame: usize, credit: usize, charged: usize) -> bool {
    (credit <= frame && charged + credit == frame) || (credit > frame && charged == 0)
}

}

/// Count bytes against the original receive length, including fields discarded by decoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    payload_bytes_spec(frame, credit, out),
    credit <= frame ==> out + credit == frame,
    credit > frame ==> out == 0,
    out <= frame,
))]
pub(super) fn payload_bytes(frame: usize, credit: usize) -> usize {
    frame.saturating_sub(credit)
}

/// A whole-commit cursor omits only its event. Even genesis carries a position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(position), event),
))]
pub(super) fn write_feed_cursor<E>(position: u64, event: Option<E>) -> (Option<u64>, Option<E>) {
    (Some(position), event)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match position {
        Some(at) => out == Some((at, event)),
        None => out is None,
    },
))]
pub(super) fn read_feed_cursor<E>(position: Option<u64>, event: Option<E>) -> Option<(u64, Option<E>)> {
    match position {
        Some(at) => Some((at, event)),
        None => None,
    }
}

/// Whether an admitted live change feed must carry Exact seal cut evidence on each page.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (require_seal_evidence || has_through || has_owner_scope),
))]
pub fn changes_open_needs_cut_evidence(
    require_seal_evidence: bool,
    has_through: bool,
    has_owner_scope: bool,
) -> bool {
    require_seal_evidence || has_through || has_owner_scope
}

/// What an open of a sealed range names that only a live feed has.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LiveFeedAsks {
    pub named: bool,
    pub seal_evidence: bool,
    pub event_pages: bool,
}

/// Whether an open of a sealed range names anything that an archive cannot give.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures
        live == (asks.named || asks.seal_evidence || asks.event_pages),
))]
pub fn asks_live_feed(asks: LiveFeedAsks) -> bool {
    asks.named || asks.seal_evidence || asks.event_pages
}

/// What an exact read of a named database asks for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ArchiveReadAsks {
    pub queries: usize,
    pub describes: bool,
    pub at_epoch: bool,
    pub signed_cut: bool,
    pub versions: bool,
    /// The answers come with the page, and the server neither records them nor leaves their witness out.
    pub inline: bool,
}

/// Whether the archive of a sealed database can answer the read. It has rows and no writer.
#[cfg_attr(verus_keep_ghost, verus_spec(answers =>
    ensures
        answers == (asks.queries > 0 && asks.inline && !asks.describes && !asks.at_epoch && !asks.signed_cut && !asks.versions),
))]
pub fn archive_answers(asks: ArchiveReadAsks) -> bool {
    asks.queries > 0 && asks.inline && !asks.describes && !asks.at_epoch && !asks.signed_cut && !asks.versions
}

/// Selects the answer-witness mode for a decoded read request (`unwitnessed` takes precedence).
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        unwitnessed ==> (kind is Unasked),
        (!unwitnessed && request_query_witnesses) ==> (kind is Recorded),
        (!unwitnessed && !request_query_witnesses) ==> (kind is Inline),
))]
pub fn answer_witness_kind(unwitnessed: bool, request_query_witnesses: bool) -> AnswerWitnessKind {
    if unwitnessed {
        AnswerWitnessKind::Unasked
    } else if request_query_witnesses {
        AnswerWitnessKind::Recorded
    } else {
        AnswerWitnessKind::Inline
    }
}

/// Whether an optional `max_page_bytes` ceiling is valid (absent or strictly positive).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !(max_page_bytes matches Some(0u64)),
))]
pub fn max_page_bytes_valid(max_page_bytes: Option<u64>) -> bool {
    !matches!(max_page_bytes, Some(0u64))
}

/// Whether a decoded read records answers over an all-place-series query.
#[cfg_attr(verus_keep_ghost, verus_spec(records =>
    ensures
        records == (is_recorded && queries_ok && has_all_place_series),
))]
pub fn read_records_all_place_series(
    is_recorded: bool,
    queries_ok: bool,
    has_all_place_series: bool,
) -> bool {
    is_recorded && queries_ok && has_all_place_series
}

/// Whether a decoded read consists of exactly one strict-scan query.
#[cfg_attr(verus_keep_ghost, verus_spec(strict =>
    ensures
        strict == (queries_ok && query_count == 1 && first_is_strict_scan),
))]
pub fn read_is_strict_scan(
    queries_ok: bool,
    query_count: usize,
    first_is_strict_scan: bool,
) -> bool {
    queries_ok && query_count == 1 && first_is_strict_scan
}

/// Whether a query reads over staged edits either at top level or in a nested child component.
#[cfg_attr(verus_keep_ghost, verus_spec(staged =>
    ensures
        staged == (top_staged || child_staged),
))]
pub fn query_has_staged_edits(top_staged: bool, child_staged: bool) -> bool {
    top_staged || child_staged
}

/// Clamps a caller's read wait timeout in milliseconds to `max_millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= max_millis,
        (wait_millis as u64) <= max_millis ==> out == wait_millis as u64,
        (wait_millis as u64) > max_millis ==> out == max_millis,
))]
pub fn clamp_read_wait_millis(wait_millis: u32, max_millis: u64) -> u64 {
    let asked = wait_millis as u64;
    if asked <= max_millis {
        asked
    } else {
        max_millis
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> length == Some(32usize),
))]
pub(super) fn formed_event(length: Option<usize>) -> bool {
    matches!(length, Some(32))
}

/// A description anywhere in the batch affects the read, including before a non-description.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (prior || current),
))]
pub(super) fn describes_any(prior: bool, current: bool) -> bool {
    prior || current
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Default)]
pub(super) struct QueryFacts {
    pub(super) strict: bool,
    pub(super) staged: bool,
    pub(super) resumed: bool,
    pub(super) complete: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.strict <==> (prior.strict || next.strict),
    out.staged <==> (prior.staged || next.staged),
    out.resumed <==> (prior.resumed || next.resumed),
    out.complete <==> (prior.complete || next.complete),
))]
pub(super) fn include_query(prior: QueryFacts, next: QueryFacts) -> QueryFacts {
    QueryFacts {
        strict: prior.strict || next.strict,
        staged: prior.staged || next.staged,
        resumed: prior.resumed || next.resumed,
        complete: prior.complete || next.complete,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_ordinary_query_does_not_clear_a_staged_description() {
    let first = QueryFacts { staged: true, ..Default::default() };
    assert!(include_query(first, QueryFacts::default()).staged);
    assert!(describes_any(true, false));
    assert!(!formed_event(Some(31)));
    assert!(formed_event(Some(32)));
}
