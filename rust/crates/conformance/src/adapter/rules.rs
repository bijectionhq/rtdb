#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_adapter_api::v1::tables::Reason;
use rtdb_typed_model::{
    interest::ChangeProjection, model::{F64, TableDef, TableName},
    query::{Answer, FusedHit, RankedPage}, submit::Mutation,
};
use crate::{Database, ReadAnswer};

/// A missing fork must never route its request to the parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if database is Parent { Some(parent) } else { fork },
))]
pub(super) fn target_for<T>(database: Database, parent: T, fork: Option<T>) -> Option<T> {
    match database {
        Database::Parent => Some(parent),
        Database::Fork => fork,
    }
}

/// Each retry ordinal names one operation within a fixture's UUID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == scope@.push(ordinal),
))]
pub(super) fn retry_key(scope: &[u8; 16], ordinal: u8) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    key.extend_from_slice(scope);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= scope@); }
    key.push(ordinal);
    key
}

/// Date the fork retry one second before the fixture clock, in whole milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> micros >= 0,
        out matches Some(ms) ==> ms + 1000 == micros / 1000,
))]
pub(super) fn fork_retry_millis(micros: i64) -> Option<i64> {
    if micros < 0 { None } else { Some(micros / 1000 - 1000) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= timestamp@ + id@ + seq![0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8],
))]
pub(super) fn fork_retry_key(timestamp: [u8; 8], id: &[u8; 16]) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(&timestamp);
    key.extend_from_slice(id);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= timestamp@ + id@); }
    key.extend_from_slice(&[0; 8]);
    key
}

const ORIGINAL_BYTES: usize = 112;

/// Re-signing changes the commit and signature, leaving the span, chain and root intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> bytes@.len() >= 112,
        out matches Some(prefix) ==> prefix@ == bytes@.subrange(0, 112),
))]
pub(super) fn original_seal(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < ORIGINAL_BYTES { None } else { Some(bytes.split_at(ORIGINAL_BYTES).0) }
}

pub(super) enum CatalogueEdit<'a> {
    Install(&'a TableDef),
    Remove(&'a TableName),
    Unchanged,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *op {
        Mutation::Define(schema) | Mutation::DefineGoverned { def: schema, .. }
        | Mutation::DefineWithCoverage { def: schema, .. } =>
            out matches CatalogueEdit::Install(actual) && *actual == schema,
        Mutation::DropTable { table, .. } =>
            out matches CatalogueEdit::Remove(actual) && *actual == table,
        _ => out is Unchanged,
    },
))]
pub(super) fn catalogue_edit(op: &Mutation) -> CatalogueEdit<'_> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. }
        | Mutation::DefineWithCoverage { def, .. } => CatalogueEdit::Install(def),
        Mutation::DropTable { table, .. } => CatalogueEdit::Remove(table),
        _ => CatalogueEdit::Unchanged,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> position > 0,
        out matches Some(at) ==> at == position,
))]
pub(super) fn publication(position: u64) -> Option<u64> {
    if position == 0 { None } else { Some(position) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frame && same_database && (published.is_none() || published == position),
))]
pub(super) fn receipt(frame: bool, same_database: bool, published: Option<u64>, position: Option<u64>) -> bool {
    if !frame || !same_database { return false; }
    match published {
        None => true,
        Some(at) => position == Some(at),
    }
}

/// A capacity refusal with no full bit may carry no other disclosure field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present || empty,
))]
pub(super) fn capacity_payload(present: bool, empty: bool) -> bool {
    if present { true } else { empty }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if keyed_ids == Some(true) { ChangeProjection::Ids } else { ChangeProjection::Full },
))]
pub(super) fn implicit_projection(keyed_ids: Option<bool>) -> ChangeProjection {
    match keyed_ids {
        Some(true) => ChangeProjection::Ids,
        Some(false) | None => ChangeProjection::Full,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id == 1,
))]
pub(super) fn registered_interest(id: u64) -> bool {
    id == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if id == 1 { Some(projection) } else { None },
))]
pub(super) fn projection_for<T>(id: u64, projection: T) -> Option<T> {
    if registered_interest(id) { Some(projection) } else { None }
}

pub(super) enum Transition<T> { Check(T), Absent, Reject }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match registration {
        Some(selection) => Transition::Check(selection),
        None => if supplied { Transition::Reject } else { Transition::Absent },
    },
))]
pub(super) fn transition_for<T>(registration: Option<T>, supplied: bool) -> Transition<T> {
    match registration {
        Some(selection) => Transition::Check(selection),
        None if supplied => Transition::Reject,
        None => Transition::Absent,
    }
}

pub(super) enum Notice<P, I> {
    Authority(u64),
    Registered(u64, u64),
    Ended(u64),
    Floors,
    Invalidated(u64, I),
    Unregistered(u64),
    Page(P),
    Unexpected,
}

pub(super) enum Action<P, I> { Ignore, Record(I), Deliver(P), Finish, Reject }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match notice {
        Notice::Authority(id) | Notice::Ended(id) =>
            if id == 1 { Action::Ignore } else { Action::Reject },
        Notice::Registered(id, start) =>
            if id == 1 && start == after { Action::Ignore } else { Action::Reject },
        Notice::Floors => Action::Ignore,
        Notice::Page(page) => if retiring { Action::Ignore } else { Action::Deliver(page) },
        Notice::Invalidated(id, cut) =>
            if id == 1 && !invalidated { Action::Record(cut) } else { Action::Reject },
        Notice::Unregistered(id) => if id == 1 && retiring { Action::Finish } else { Action::Reject },
        Notice::Unexpected => Action::Reject,
    },
))]
pub(super) fn follow<P, I>(notice: Notice<P, I>, after: u64, retiring: bool, invalidated: bool) -> Action<P, I> {
    match notice {
        Notice::Authority(1) | Notice::Ended(1) | Notice::Floors => Action::Ignore,
        Notice::Registered(1, start) if start == after => Action::Ignore,
        Notice::Invalidated(1, cut) if !invalidated => Action::Record(cut),
        Notice::Unregistered(1) if retiring => Action::Finish,
        Notice::Page(page) => if retiring { Action::Ignore } else { Action::Deliver(page) },
        _ => Action::Reject,
    }
}

/// An ordinary selection cannot return even a prefix after an invalidation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if invalidated.is_none() { Some(events) } else { None },
))]
pub(super) fn ordinary_events<T>(events: Vec<T>, invalidated: Option<u64>) -> Option<Vec<T>> {
    match invalidated {
        None => Some(events),
        Some(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= old, out == old || out <= through,
        out == if complete < through { if old > complete { old } else { complete } }
            else { if old > through { old } else { through } },
))]
pub(super) fn range_progress(old: u64, complete: u64, through: u64) -> u64 {
    old.max(complete.min(through))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end >= through && !partial,
))]
pub(super) fn reached(end: u64, through: u64, partial: bool) -> bool {
    !partial && through <= end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at <= through,
))]
pub(super) fn in_window(at: u64, through: u64) -> bool {
    through >= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reply && reference && pool != Some(false),
))]
pub(super) fn commissioned(reply: bool, reference: bool, pool: Option<bool>) -> bool {
    reply && reference && pool.unwrap_or(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> complete && !extra,
))]
pub(super) fn single_page(complete: bool, extra: bool) -> bool {
    !extra && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> schema && name,
))]
pub(super) fn same_table(schema: bool, name: bool) -> bool {
    schema && name
}

pub(super) enum CompleteRows<R> {
    Rows(Vec<R>),
    Ranked(Vec<(R, F64)>),
    Nearest(Vec<(R, F64)>),
    Fused(Vec<(FusedHit<R>, F64)>),
}

/// Only a final page can stand for the whole answer of a portable vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match answer {
        Answer::Rows { rows, resume: None } => out == Ok(CompleteRows::Rows(rows)),
        Answer::Ranked(RankedPage { rows, resume: None, .. }) => out == Ok(CompleteRows::Ranked(rows)),
        Answer::Nearest { page: RankedPage { rows, resume: None, .. }, .. } => out == Ok(CompleteRows::Nearest(rows)),
        Answer::Fused { page: RankedPage { rows, resume: None, .. }, .. } => out == Ok(CompleteRows::Fused(rows)),
        _ => out matches Err(other) && *other == answer,
    },
))]
pub(super) fn complete_rows<R, C, D>(answer: Answer<R, C, D>) -> Result<CompleteRows<R>, Box<Answer<R, C, D>>> {
    match answer {
        Answer::Rows { rows, resume: None } => Ok(CompleteRows::Rows(rows)),
        Answer::Ranked(RankedPage { rows, resume: None, .. }) => Ok(CompleteRows::Ranked(rows)),
        Answer::Nearest { page: RankedPage { rows, resume: None, .. }, .. } => Ok(CompleteRows::Nearest(rows)),
        Answer::Fused { page: RankedPage { rows, resume: None, .. }, .. } => Ok(CompleteRows::Fused(rows)),
        other => Err(Box::new(other)),
    }
}

pub(super) enum ReadFailure { UnknownTable(bool), InvalidPredicate, Unexpected }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let cut = match at { Some(n) => n, None => 0u64 };
        match failure {
            ReadFailure::UnknownTable(true) => Some((ReadAnswer::UnknownTable, cut)),
            ReadFailure::InvalidPredicate => Some((ReadAnswer::InvalidQuery, cut)),
            ReadFailure::UnknownTable(false) | ReadFailure::Unexpected => None,
        }
    },
))]
pub(super) fn refused_answer(failure: ReadFailure, at: Option<u64>) -> Option<(ReadAnswer, u64)> {
    let position = at.unwrap_or(0);
    match failure {
        ReadFailure::UnknownTable(true) => Some((ReadAnswer::UnknownTable, position)),
        ReadFailure::InvalidPredicate => Some((ReadAnswer::InvalidQuery, position)),
        ReadFailure::UnknownTable(false) | ReadFailure::Unexpected => None,
    }
}

pub(super) enum Coverage { Ready, Expired, Wait }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Ready) <==> pending == 0,
        (out is Expired) <==> pending > 0 && now >= until,
        (out is Wait) <==> pending > 0 && now < until,
))]
pub(super) fn coverage(pending: usize, now: i64, until: i64) -> Coverage {
    if pending == 0 { Coverage::Ready }
    else if now >= until { Coverage::Expired }
    else { Coverage::Wait }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> now <= target,
        out matches Some(micros) ==> micros == if target - now > i64::MAX { i64::MAX as int } else { target - now },
))]
pub(super) fn delay(target: i64, now: i64) -> Option<u64> {
    let remaining = target.saturating_sub(now);
    if remaining < 0 { None } else { Some(remaining as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match reason {
        Some(Reason::UnknownTable(unknown)) => match unknown.table {
            Some(table) => table.schema@ == schema@ && table.name@ == name@,
            None => false,
        },
        _ => false,
    },
))]
pub(super) fn missing_table(reason: Option<Reason>, schema: &str, name: &str) -> bool {
    match reason {
        Some(Reason::UnknownTable(unknown)) => match unknown.table {
            Some(table) => same_table(table.schema.as_str() == schema, table.name.as_str() == name),
            None => false,
        },
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match reason {
        Some(Reason::AssertFailed(failed)) => failed.guard_index == Some(0u32),
        _ => false,
    },
))]
pub(super) fn absent_guard_failed(reason: Option<Reason>) -> bool {
    matches!(reason, Some(Reason::AssertFailed(failed)) if failed.guard_index == Some(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match reason { Some(cause) => cause is InvalidRequest, None => false },
))]
pub(super) fn invalid_request(reason: Option<Reason>) -> bool {
    matches!(reason, Some(Reason::InvalidRequest(_)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == if requested { queries } else { 0usize },
))]
pub(super) fn work_count(requested: bool, queries: usize, count: usize) -> bool {
    if requested { count == queries } else { count == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seek && examined == 2 && returned == 0 && !submit && scan && place,
))]
pub(super) fn count_work(seek: bool, examined: u64, returned: u64, submit: bool, scan: bool, place: bool) -> bool {
    seek && scan && place && !submit && examined == 2 && returned == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> no_access && examined == 0 && returned == 0 && !plan && !join && !submit,
))]
pub(super) fn no_work(no_access: bool, examined: u64, returned: u64, plan: bool, join: bool, submit: bool) -> bool {
    no_access && examined == 0 && returned == 0 && !(plan || join || submit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> access == 0 && examined == 0 && returned == 0 && !plan
        && match guards { Some(n) => n > 0, None => false },
))]
pub(super) fn guard_work(access: i32, examined: u64, returned: u64, plan: bool, guards: Option<u64>) -> bool {
    access == 0 && examined == 0 && returned == 0 && !plan && guards.unwrap_or(0) >= 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !unwitnessed || requested,
))]
pub(super) fn sealed(unwitnessed: bool, requested: bool) -> bool {
    if unwitnessed { requested } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_answer && handle == 0 && recipe == 0,
))]
pub(super) fn unrecorded_count(same_answer: bool, handle: usize, recipe: usize) -> bool {
    handle == 0 && recipe == 0 && same_answer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answers == 0 && definitions == 0,
))]
pub(super) fn join_only(answers: usize, definitions: usize) -> bool {
    answers == 0 && definitions == 0
}

/// The two-by-two self join exhausts its four pairs across a full page and a final singleton.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == 3 && first + rest == 4 && more && !continued,
))]
pub(super) fn join_pages(first: usize, more: bool, rest: usize, continued: bool) -> bool {
    more && first == 3 && !continued && rest == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descending || (tied && ascending),
))]
pub(super) fn join_order(descending: bool, tied: bool, ascending: bool) -> bool {
    if tied { ascending || descending } else { descending }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> not_applied && kind && limit == Some(budget),
))]
pub(super) fn byte_refusal(not_applied: bool, kind: bool, limit: Option<u64>, budget: u64) -> bool {
    match limit { Some(n) => not_applied && kind && n == budget, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> single <= budget < doubled,
))]
pub(super) fn request_crossing(single: usize, doubled: usize, budget: usize) -> bool {
    doubled > budget && single <= budget
}

/// Reserve half the envelope for each copy of the selector list, before wire overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> 8 <= width <= budget / 2,
        out matches Some(count) ==> count == (budget / 2) / width,
))]
pub(super) fn selector_count(budget: usize, width: usize) -> Option<usize> {
    let half = budget / 2;
    if width < 8 || width > half { None } else { Some(half / width) }
}

/// A fixed-width place starts with the entire big-endian ordinal, including leading zeroes.
#[allow(clippy::indexing_slicing, reason = "The ordinal fits in every admitted place.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> width >= 8,
        out matches Some(place) ==> place@.len() == width
            && (forall|i: int| 0 <= i < width ==> #[trigger] place@[i] ==
                if i < 8 { ordinal@[i] } else { 112u8 }),
))]
pub(super) fn selector_place(ordinal: [u8; 8], width: usize) -> Option<Vec<u8>> {
    if width < 8 { return None; }
    let mut place = vec![b'p'; width];
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 8 <= width, place@.len() == width, ordinal@.len() == 8,
            forall|i: int| 0 <= i < width ==> #[trigger] place@[i] ==
                if i < at { ordinal@[i] } else { 112u8 },
        decreases 8 - at,
    ))]
    while at < 8 {
        place[at] = ordinal[at];
        at += 1;
    }
    Some(place)
}

/// Isolate the per-operation limit without crossing the shared read budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> operation < envelope,
        out matches Some(size) ==> size == operation + 1 && size <= envelope,
))]
pub(super) fn single_recipe(operation: usize, envelope: usize) -> Option<usize> {
    if operation < envelope { Some(operation + 1) } else { None }
}

/// The smallest equal recipe size whose pair exceeds the shared envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out > 0, 2 * (out - 1) <= budget < 2 * out,
))]
pub(super) fn recipe_share(budget: usize) -> usize {
    budget / 2 + 1
}

pub(super) enum RecipeProbe { Single, Pair }

/// The first probe excludes both size refusals. The second requires the shared envelope refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match reason {
        Some(Reason::AppendEnvelopeExceeded(_)) => probe is Pair,
        Some(Reason::LimitExceeded(_)) => false,
        _ => probe is Single,
    },
))]
pub(super) fn recipe_refusal(probe: RecipeProbe, reason: Option<Reason>) -> bool {
    match probe {
        RecipeProbe::Single => !matches!(reason, Some(Reason::AppendEnvelopeExceeded(_) | Reason::LimitExceeded(_))),
        RecipeProbe::Pair => matches!(reason, Some(Reason::AppendEnvelopeExceeded(_))),
    }
}
