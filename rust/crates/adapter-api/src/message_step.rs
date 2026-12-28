//! Message routing, list counts and the durable effect of a refusal.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stops at its greatest value.
pub(crate) open spec fn capped(count: int) -> u64 {
    if count <= u64::MAX { count as u64 } else { u64::MAX }
}
}

/// The wire count covers exactly the guards that accompany the submission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == guards@.len()))]
pub(crate) fn guard_count<G>(guards: &[G]) -> u64 {
    guards.len() as u64
}

/// The entries of a message after one more of its lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(entries + list), out >= entries,
))]
pub(crate) fn with_list(entries: u64, list: usize) -> u64 {
    let more = list as u64;
    if more <= u64::MAX - entries { entries + more } else { u64::MAX }
}

/// Whether an operation that was refused may still have changed durable state. A recorded refusal is final: it applied nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (uncertain && !recorded),
))]
// lean-link: write_told = RTDB.Core.WriteTold.refusalOpen
pub(crate) fn may_have_applied(recorded: bool, uncertain: bool) -> bool {
    uncertain && !recorded
}

/// The two non-default tags of Refusal.Effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if uncertain && !recorded { 2i32 } else { 1i32 }),
))]
pub(crate) fn effect_tag(recorded: bool, uncertain: bool) -> i32 {
    if may_have_applied(recorded, uncertain) { 2 } else { 1 }
}

/// An unknown tag cannot settle a write, even on a refusal with a readable reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> (reason && tag == 1),
        out == Some(true) <==> (reason && tag == 2),
        out is None <==> (!reason || (tag != 1 && tag != 2)),
))]
pub(crate) fn status_effect(reason: bool, tag: i32) -> Option<bool> {
    match (reason, tag) {
        (true, 1) => Some(false),
        (true, 2) => Some(true),
        _ => None,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum QueryProgram {
    Statement,
    Structured,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Selector {
    At, MinCut, Speculative, Latest, AsOfMicros,
}

/// A SQL statement occupies the whole query list and carries no section inputs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (count == 1 && bytes > 0 && !predicate && !staged && !after),
))]
pub(crate) fn statement_alone(count: usize, bytes: usize, predicate: bool, staged: bool, after: bool) -> bool {
    count == 1 && bytes != 0 && !(predicate || staged || after)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum QueryList {
    Empty,
    Sections,
    Statement,
}

/// A malformed or mixed SQL list cannot fall through to section routing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(QueryList::Empty) <==> (count == 0 && !contains_sql && !standalone),
    out == Some(QueryList::Sections) <==> (count > 0 && !contains_sql && !standalone),
    out == Some(QueryList::Statement) <==> (count == 1 && contains_sql && standalone),
))]
pub(crate) fn query_list(count: usize, contains_sql: bool, standalone: bool) -> Option<QueryList> {
    match (count, contains_sql, standalone) {
        (1, true, true) => Some(QueryList::Statement),
        (0, false, false) => Some(QueryList::Empty),
        (_, false, false) => Some(QueryList::Sections),
        _ => None,
    }
}

/// Presence of every query field that affects routing, including explicitly supplied defaults.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct QueryFields {
    pub identity: bool,
    pub selector: Option<Selector>,
    pub list: QueryList,
    pub require_cut_evidence: bool,
    pub writer_epoch: bool,
    pub wait_millis: u32,
    pub report_work: bool,
    pub require_audit_proof: bool,
    pub max_page_bytes: bool,
    pub request_query_witnesses: bool,
    pub signed_cut: bool,
    pub unwitnessed: bool,
    pub expect_versions: bool,
    pub lookup: bool,
    pub params_ipc: bool,
    pub track: bool,
    pub page: bool,
    pub require_clear_rank_input: bool,
    pub observe_applied_position: bool,
    pub verify_ranked_artefacts: bool,
    pub scoped_hold: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn structured_query(q: QueryFields) -> bool {
    (q.list is Sections) || q.require_cut_evidence || q.writer_epoch || q.wait_millis != 0 || q.report_work
        || q.require_audit_proof || q.max_page_bytes || q.request_query_witnesses || q.signed_cut
        || q.unwitnessed || q.expect_versions || q.lookup
}

pub(crate) open spec fn statement_query(q: QueryFields) -> bool {
    (q.list is Statement) || q.params_ipc || q.track || q.page || q.require_clear_rank_input
        || q.observe_applied_position || q.verify_ranked_artefacts || q.scoped_hold
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(QueryProgram::Statement) <==> ((q.list is Statement) && !structured_query(q)
        && q.selector != Some(Selector::Speculative)),
    out == Some(QueryProgram::Structured) <==> (!statement_query(q)
        && (structured_query(q) || q.identity || q.selector is Some)
        && q.selector != Some(Selector::Latest) && q.selector != Some(Selector::AsOfMicros)),
))]
pub(crate) fn query_program(q: QueryFields) -> Option<QueryProgram> {
    let structured = matches!(q.list, QueryList::Sections) || q.require_cut_evidence || q.writer_epoch || q.wait_millis != 0
        || q.report_work || q.require_audit_proof || q.max_page_bytes || q.request_query_witnesses
        || q.signed_cut || q.unwitnessed || q.expect_versions || q.lookup;
    let sql = matches!(q.list, QueryList::Statement);
    let statement = sql || q.params_ipc || q.track || q.page || q.require_clear_rank_input
        || q.observe_applied_position || q.verify_ranked_artefacts || q.scoped_hold;
    match (structured, statement, q.selector) {
        (true, true, _) | (_, true, Some(Selector::Speculative)) => None,
        (_, false, Some(Selector::Latest | Selector::AsOfMicros)) => None,
        (false, true, _) => if sql { Some(QueryProgram::Statement) } else { None },
        (false, false, None) if !q.identity => None,
        (_, false, _) => Some(QueryProgram::Structured),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TransactionProgram {
    Statement,
    Structured,
    HistoryPin,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Operation {
    Unchanged, Absent, Witnessed, Query, Claim, Version, CountAtMost,
    Define, DropTable, Put, AtomicAdd, Erase, Floor, Retract, RequireUnique, DeleteRow, InstantSeries,
    PutRows, DeleteRows, EraseRows, Declare,
}

/// Both bits may be set. A later operation cannot erase an earlier conflict.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Programs {
    pub structured: bool,
    pub statement: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn statement_operation(op: Operation) -> bool {
    op is Claim || op is Version || op is CountAtMost || op is PutRows
        || op is DeleteRows || op is EraseRows || op is Declare
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.structured == (seen.structured || !statement_operation(op)),
    out.statement == (seen.statement || statement_operation(op)),
))]
pub(crate) fn include_operation(seen: Programs, op: Operation) -> Programs {
    use Operation::*;
    match op {
        Unchanged | Absent | Witnessed | Query | Define | DropTable | Put | AtomicAdd | Erase
        | Floor | Retract | RequireUnique | DeleteRow | InstantSeries =>
            Programs { structured: true, statement: seen.statement },
        Claim | Version | CountAtMost | PutRows | DeleteRows | EraseRows | Declare =>
            Programs { structured: seen.structured, statement: true },
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct TransactionFields {
    pub database: bool,
    pub database_id: bool,
    pub within: bool,
    pub rows: bool,
    pub bound: bool,
    pub basis_generation: bool,
    pub report_work: bool,
    pub incarnation: bool,
    pub retry_identity: bool,
    pub blinding: bool,
    pub conditions: u64,
    pub require_keeper_quorum: bool,
    pub expect_versions: bool,
    pub require: bool,
    pub otherwise: bool,
    pub requires: bool,
    pub anchor: bool,
    pub history_pin: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn structured_write(t: TransactionFields, seen: Programs) -> bool {
    seen.structured || t.database_id || t.rows || t.bound || t.basis_generation || t.report_work
        || t.incarnation || t.blinding || t.require_keeper_quorum || t.expect_versions
}

pub(crate) open spec fn statement_write(t: TransactionFields, seen: Programs) -> bool {
    seen.statement || t.require || t.otherwise || t.requires || t.anchor
}

pub(crate) open spec fn common_write(t: TransactionFields) -> bool {
    t.database || t.within || t.retry_identity || t.conditions != 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(TransactionProgram::HistoryPin) <==> (t.history_pin && !common_write(t)
        && !structured_write(t, seen) && !statement_write(t, seen)),
    out == Some(TransactionProgram::Structured) <==> (!t.history_pin && structured_write(t, seen)
        && !statement_write(t, seen)),
    out == Some(TransactionProgram::Statement) <==> (!t.history_pin && !structured_write(t, seen)
        && (statement_write(t, seen) || common_write(t))),
))]
pub(crate) fn transaction_program(t: TransactionFields, seen: Programs) -> Option<TransactionProgram> {
    let structured = seen.structured || t.database_id || t.rows || t.bound || t.basis_generation
        || t.report_work || t.incarnation || t.blinding || t.require_keeper_quorum || t.expect_versions;
    let statement = seen.statement || t.require || t.otherwise || t.requires || t.anchor;
    let common = t.database || t.within || t.retry_identity || t.conditions != 0;
    match (structured, statement, t.history_pin) {
        (false, false, true) if !common => Some(TransactionProgram::HistoryPin),
        (true, false, false) => Some(TransactionProgram::Structured),
        (false, true, false) => Some(TransactionProgram::Statement),
        (false, false, false) if common => Some(TransactionProgram::Statement),
        _ => None,
    }
}
