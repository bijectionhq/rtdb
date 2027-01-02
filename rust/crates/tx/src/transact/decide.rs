//! One decision: the checks, guards and operations of a request, judged at a [`View`].

use rtdb_value::error::public;
use author::{Author, ClearedArm};
use super::candidate::{Candidate, Decided};

use {rtdb_storage_encoding::{coord::TimedCut as Cut}, rtdb_domain::scope::{DecisionSupport, DecisionScope}};
use crate::{claim_step, record_effect::Effect};
use super::state::{Input, Rows, View};
use super::*;

pub(in crate::transact) mod author;
pub(crate) mod resolve;
pub(crate) mod router;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_w41_step;
use decide_w29_step::{self as guard_step, Expected};
use decide_w31_step as judge_step;
use decide_w41_step::is_changed;

pub(crate) enum Decision<'v> {
    Answer(Receipt),
    /// Non-terminal refusal when `witnessed_lo < not_before`: writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// The receipt fixes the record's publication cut.
    /// Typed judgments also carry the staging data that would otherwise require decoding the request and frame.
    Append {
        tx: Box<ResolvedTransact>,
        typed: Option<TypedArtifacts>,
        author: Author,
        /// The time of the receipt, under the grant that covers the head the decision was made at.
        time: AssignedTime,
        /// The lookup that found the record's own receipt slot empty in the view it was decided at.
        vacant: Vacant<'v>,
    },
}

/// What a typed judgment knows of the record it decided, beyond the record itself: transient, never encoded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TypedArtifacts {
    /// The publication intent its receipt row retains ([`GuardedWrite::retained_publication_intent`]).
    pub(crate) publication_intent: Option<[u8; 32]>,
}

fn session_resolution(request: &GuardedWrite) -> bool {
    claim_step::resolution(
        request.request_digest.is_some(), matches!(request.guards.as_slice(), [Guard::Unchanged(_)]), request.otherwise.is_empty(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn decide_adapter_request<'v, S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    view: &View<'v>,
    request: &GuardedWriteOf<S>,
    position: u64,
    time: Option<GrantedTime>,
    census_moment: Option<Timestamp>,
    witnessed_lower: Option<Timestamp>,
    witnessed_upper: Option<Timestamp>,
    now: Timestamp,
    counter_epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    legal_erasure_bound: std::time::Duration,
    answer_replays: Option<&super::answer_replay::AnswerReplays>,
    adapter_receipt_retention: std::time::Duration,
) -> Result<Decision<'v>> {
    let stored = view.receipt_at(request.anchor, None, &request.key)?;
    request.validate_canonical()?;
    let vacant = match stored {
        Slot::Taken(stored) => {
            return adapter_resolve::retry_adapter(view.cut, view.meta(), request, stored, adapter_receipt_retention)
                .map(Decision::Answer);
        }
        Slot::Vacant(vacant) => vacant,
    };
    adapter_resolve::resolve_adapter(view, vacant, adapter_resolve::AdapterResolve {
        request, position, time, census_moment, witnessed_lower, witnessed_upper, now,
        counter_epoch, answer_replays,
        legal_erasure_bound,
    })
}

pub(crate) fn decide_request<'v>(view: &View<'v>, input: Input<'_>, adapter_receipt_retention: std::time::Duration) -> Result<Decision<'v>> {
    let Input { request, position, time, census_moment, witnessed_lower, witnessed_upper, now, authority, counter_epoch, legal_erasure_bound, answer_replays, .. } = input;
    if request.adapter.is_some() {
        return decide_adapter_request(
            view, request, position, time, census_moment, witnessed_lower, witnessed_upper, now,
            counter_epoch, legal_erasure_bound, answer_replays, adapter_receipt_retention,
        );
    }
    let receipt_namespace = authority.map(|authority| authority.receipt_namespace);
    let stored = view.receipt_at(request.anchor, receipt_namespace, &request.key)?;
    decide_plain(view, input, stored, receipt_namespace)
}

fn decide_plain<'v>(
    view: &View<'v>, input: Input<'_>, stored: Slot<'v>, receipt_namespace: Option<[u8; 32]>,
) -> Result<Decision<'v>> {
    let Input { request, now, .. } = input;
    let vacant = match stored {
        Slot::Taken(retained) => return replay_plain(request, retained).map(Decision::Answer),
        Slot::Vacant(vacant) => vacant,
    };
    let canonical_request = request.canonical_request()?;
    let fingerprint = request.retry_fingerprint(&canonical_request);
    if let Some(retry_after) = admit_plain_window(view, request, now)? {
        return Ok(Decision::NotYet { retry_after });
    }
    let validation = request.validates_only();
    let (cut, assigned) = plain_cut(view.cut, input, validation)?;
    let (outcome, decided) = judge_plain(view, input, validation, cut)?;
    let attempt = PlainAttempt { canonical_request, fingerprint, receipt_namespace, vacant };
    finish_plain(view, input, cut, assigned, attempt, outcome, decided)
}

/// A redacted receipt still occupies the key: the request is unverifiable at its position, never executed again.
fn replay_plain(request: &GuardedWrite, retained: super::receipts::Retained<super::receipts::StoredReceipt>) -> Result<Receipt> {
    let stored = retained.body()?;
    if !stored.compare(request.retry_fingerprint(&request.canonical_request()?)) { return Err(super::receipts::conflicting_key()); }
    Ok(stored.receipt.into_replay())
}

struct PlainAttempt<'v> {
    canonical_request: CanonicalRequest,
    fingerprint: [u8; 32],
    receipt_namespace: Option<[u8; 32]>,
    vacant: Vacant<'v>,
}

fn admit_plain_window(view: &View<'_>, request: &GuardedWrite, now: Timestamp) -> Result<Option<std::time::Duration>> {
    let Window { not_before, before: window_before } = request.window;
    if !judge_step::deadline_fits(window_before.map(|t| t.0), request.retry_horizon().map(|t| t.0)) {
        return Err(Anomaly::from_code(
            crate::errors::INVALID_WINDOW,
            "The transaction deadline exceeds its retry key's horizon",
        ));
    }
    request.admit_key(now, view.meta())?;
    if !crate::time_window::is_empty(not_before, window_before)
        && let Some(retry_after) = crate::time_window::check_not_before(not_before, now)
    {
        return Ok(Some(retry_after));
    }
    Ok(None)
}

fn plain_cut(head: Cut, input: Input<'_>, validation: bool) -> Result<(Cut, Option<AssignedTime>)> {
    let Input { request, features, now, time, position, .. } = input;
    require_plain_feature(request, features, validation)?;
    if validation { return Ok((head, None)); }
    if !judge_step::can_append(position, head.basis.position()) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The append must follow the applied prefix"));
    }
    // The grant assigned the time against the database-wide predecessor and this floor (SHARD-v1 §5).
    let assigned = GrantedTime::at_head(head, now, time)?;
    Ok((Cut { basis: Basis::new(head.basis.database_id(), position), system_time: assigned.time() }, Some(assigned)))
}

fn require_plain_feature(request: &GuardedWrite, features: &[&str], validation: bool) -> Result<()> {
    match judge_step::missing_feature(
        validation, request.window.before.is_some(), features.contains(&LINEARIZABLE), features.contains(&TIMED_TRANSACT),
    ) {
        None => Ok(()),
        Some(judge_step::PlainFeature::Linearizable) => Err(feature_required(LINEARIZABLE)),
        Some(judge_step::PlainFeature::Timed) => Err(feature_required(TIMED_TRANSACT)),
    }
}

fn judge_plain(view: &View<'_>, input: Input<'_>, validation: bool, cut: Cut) -> Result<(Outcome, Decided)> {
    let Input { request, claims, features, authority, visibility, now, .. } = input;
    let decision_time = Timestamp(judge_step::judgment_time(validation, now.0, cut.system_time.0));
    let unrestricted = DecisionScope::unrestricted();
    let visibility = visibility.unwrap_or(&unrestricted);
    let result = decide_ops(view, claims, OpsDecisionInput { request, cut, sample: now, time: decision_time, features, visibility });
    let (outcome, decided) = record_judgment(result)?;
    let mut decided = decided;
    let effects = &mut decided.effects;
    if !validation {
        // A model names no row that trained it, so the erase of a row takes the models of its place in the same record.
        let rows = router::erased_row_places(view, effects)?;
        effects.extend(router::erase_models(view, &router::ErasedSamples::Rows(&rows), rtdb_storage_encoding::coord::Version(input.position))?);
    }
    Ok((outcome, decided))
}

fn record_judgment(result: Result<(Outcome, Decided)>) -> Result<(Outcome, Decided)> {
    let error = match result {
        Ok(decision) => return Ok(decision),
        Err(error) => error,
    };
    if !error.is_caller_error() || judge_step::is_undecided(
        db_writer::needs_reads(&error), error.has_detail(public::PROTECTED_ROW_UNREADABLE),
        error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS
    ) {
        return Err(error);
    }
    Ok((super::outcome::record_plain_refusal(&error)?, Decided::default()))
}

fn finish_plain<'v>(
    view: &View<'v>, input: Input<'_>, cut: Cut, assigned: Option<AssignedTime>,
    attempt: PlainAttempt<'v>, outcome: Outcome, decided: Decided,
) -> Result<Decision<'v>> {
    let Input { request, legal_erasure_bound, .. } = input;
    let answer_only = answers_only(request, assigned.is_none(), &outcome);
    let erasure = plain_erasure(cut, &decided.effects, legal_erasure_bound)?;
    let Some(time) = assigned.filter(|_| !answer_only) else {
        return Ok(Decision::Answer(plain_receipt(request, view.cut, outcome, erasure)));
    };
    append_plain(view, input, cut, time, attempt, plain_receipt(request, cut, outcome, erasure), decided)
}

/// A session owns one key for the logical intent. Its internal unchanged guard tests this resolution only, so another
/// resolution of an unread transaction may still use the key.
fn answers_only(request: &GuardedWrite, validation: bool, outcome: &Outcome) -> bool {
    claim_step::answer_only(validation, session_resolution(request), matches!(outcome, Outcome::Otherwise { .. }))
}

fn plain_erasure(cut: Cut, effects: &[Effect], legal_erasure_bound: std::time::Duration) -> Result<Option<Timestamp>> {
    if !effects.iter().any(Effect::records_erasure) { return Ok(None); }
    crate::time_window::erase_by(cut.system_time, legal_erasure_bound).map(Some)
}

fn plain_receipt(request: &GuardedWrite, cut: Cut, outcome: Outcome, erasure: Option<Timestamp>) -> Receipt {
    Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure, adapter: None, reservation_guard: None, decision: None,
    }
}

fn append_plain<'v>(
    view: &View<'v>, input: Input<'_>, cut: Cut, time: AssignedTime, attempt: PlainAttempt<'v>, receipt: Receipt, decided: Decided,
) -> Result<Decision<'v>> {
    let Input { request, witnessed_upper, now, census_moment, .. } = input;
    let PlainAttempt { canonical_request, fingerprint, receipt_namespace, vacant } = attempt;
    let Decided { metadata, effects, author } = decided;
    // An erase's `t_e` is its witness ceiling (Logkeeper `Stamp`): every cutoff armed from it is bounded (R17).
    if receipt.erasure.is_some() {
        crate::time_window::erase_stamp(cut.system_time, witnessed_upper)?;
    }
    let census_moment = census_moment.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint, receipt, metadata, effects, receipt_namespace, admitted_at: now, census_moment,
        request: Some(RecordedRequest::of_canonical(request, &canonical_request, Answered::Refused)?),
        adapter_frame: None,
        opened: super::opened::Opened::requested(&canonical_request), appended: None,
    };
    Ok(Decision::Append { tx: Box::new(tx), typed: None, author, time, vacant })
}

#[derive(Clone, Copy)]
pub(super) struct OpsDecisionInput<'a> {
    pub(super) request: &'a GuardedWrite,
    pub(super) cut: Cut,
    pub(super) sample: Timestamp,
    pub(super) time: Timestamp,
    pub(super) features: &'a [&'a str],
    pub(super) visibility: &'a DecisionScope,
}

/// Refuses a request that uses a feature its caller did not state.
fn require_features(request: &GuardedWrite, features: &[&str]) -> Result<()> {
    if let Some(feature) = request.require.iter().filter(|feature| !features.contains(&feature.as_str())).min() {
        return Err(feature_required(feature));
    }
    require_feature(!request.requires.is_empty(), features, TRANSACT_REQUIRES)?;
    require_feature(declares_side_index(request), features, rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS)
}

fn require_feature(used: bool, features: &[&str], feature: &str) -> Result<()> {
    if guard_step::lacks_feature(used, features.contains(&feature)) { return Err(feature_required(feature)); }
    Ok(())
}

fn declares_side_index(request: &GuardedWrite) -> bool {
    request.then.catalog.iter().chain(&request.otherwise.catalog)
        .any(|effect| matches!(effect, CatalogEffect::Declare { change: Declaration::SideIndex(_), .. }))
}

/// Refuses a request whose window is empty, is over at `time` or is not open at `sample`.
fn require_window(request: &GuardedWrite, time: Timestamp, sample: Timestamp) -> Result<()> {
    let Window { not_before, before, .. } = request.window;
    if crate::time_window::is_empty(not_before, before) {
        return Err(Anomaly::from_code(crate::errors::INVALID_WINDOW, "The transaction window is empty"));
    }
    if (crate::time_window::TimeWindow { not_before: None, before }).fit(time) == crate::time_window::WindowFit::Late {
        return Err(Anomaly::from_code(crate::errors::WINDOW_EXPIRED, "The transaction window has expired"));
    }
    if let Some(retry_after) = crate::time_window::check_not_before(not_before, sample) {
        return Err(crate::time_window::window_pending(retry_after));
    }
    Ok(())
}

/// The requirements, guards and arms of an ordinary request, at `cut`.
pub(super) fn decide_ops(view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'_>) -> Result<(Outcome, Decided)> {
    let OpsDecisionInput { request, sample, time, features, .. } = input;
    require_features(request, features)?;
    require_window(request, time, sample)?;
    let (then_arm, otherwise_arm) = (ClearedArm::of(&request.then)?, ClearedArm::of(&request.otherwise)?);
    let (written, mut failed) = judge_before(view, claims, input)?;
    if judge_step::takes_then(failed.len())
        && let Some(decided) = decide_then(view, claims, input, &then_arm, &written, &mut failed)?
    {
        return Ok((Outcome::Then, decided));
    }
    Ok((Outcome::Otherwise { failed }, decide_otherwise(view, input, &otherwise_arm)?))
}

/// Refuses a request with a requirement that does not hold before its writes.
fn check_requirements(request: &GuardedWrite, evaluate: impl Fn(&Guard) -> Result<bool>) -> Result<()> {
    for (i, requirement) in request.requires.iter().enumerate() {
        if after(requirement) {
            return Err(Anomaly::from_code(crate::errors::INVALID_REQUIREMENT, "A count requirement must use the Before phase"));
        }
        if !evaluate(requirement)? {
            return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, format!("Requirement {i} failed")));
        }
    }
    Ok(())
}

/// The rows that the request writes, and which of its guards fail before it writes them.
fn judge_before<'r>(
    view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'r>,
) -> Result<(WrittenRows<'r>, Vec<usize>)> {
    let OpsDecisionInput { request, time, visibility, .. } = input;
    let written = WrittenRows::of(request, visibility);
    check_requirements(request, |guard: &Guard| evaluate_guard(guard, view, time, claims, visibility, &written))?;
    let mut failed = Vec::new();
    for (i, guard) in request.guards.iter().enumerate().filter(|(_, guard)| !after(guard)) {
        if !holds_before(view, claims, input, guard, &written)? { failed.push(i); }
    }
    Ok((written, failed))
}

fn holds_before(
    view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'_>, guard: &Guard, written: &WrittenRows,
) -> Result<bool> {
    let OpsDecisionInput { request, time, visibility, .. } = input;
    let Guard::Unchanged(token) = guard else { return evaluate_guard(guard, view, time, claims, visibility, written) };
    let claim = claims.verify(token)?;
    let unchanged = claim_unchanged(view, &claim, time, visibility, written);
    if !session_resolution(request) { return unchanged; }
    // A verified resolution without a usable local cut cannot establish that its inputs still hold.
    unchanged.or_else(|error| claim_step::failed_claim(
        error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS,
        claim.basis.database_id() == view.cut.basis.database_id(), error,
    ))
}

/// The first arm, unless a guard over its writes fails. Each such guard is added to `failed`.
fn decide_then(
    view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'_>, arm: &ClearedArm<'_>, written: &WrittenRows,
    failed: &mut Vec<usize>,
) -> Result<Option<Decided>> {
    let OpsDecisionInput { request, cut, time, visibility, .. } = input;
    let then = Candidate::apply_arm(view, cut, arm, visibility, request.guards.iter().any(after))?;
    for (i, guard) in request.guards.iter().enumerate() {
        if after(guard) && !evaluate_guard(guard, &then, time, claims, visibility, written)? { failed.push(i); }
    }
    if !judge_step::takes_then(failed.len()) { return Ok(None); }
    take_then(then, request, visibility).map(Some)
}

fn take_then(then: Candidate<'_>, request: &GuardedWrite, visibility: &DecisionScope) -> Result<Decided> {
    if !request.then.is_empty() { then.check_constraints(visibility)?; }
    Ok(then.into_decided())
}

fn decide_otherwise(view: &View<'_>, input: OpsDecisionInput<'_>, arm: &ClearedArm<'_>) -> Result<Decided> {
    let OpsDecisionInput { request, cut, visibility, .. } = input;
    let otherwise = Candidate::apply_arm(view, cut, arm, visibility, false)?;
    if !request.otherwise.is_empty() { otherwise.check_constraints(visibility)?; }
    Ok(otherwise.into_decided())
}

fn after(guard: &Guard) -> bool {
    matches!(guard, Guard::CountAtMost { when: When::After, .. })
}

fn evaluate_guard(
    guard: &Guard, rows: &dyn Rows, time: Timestamp, claims: &dyn ClaimVerifier, visibility: &DecisionScope, written: &WrittenRows,
) -> Result<bool> {
    match guard {
        Guard::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time, visibility, written),
        Guard::Version { table, id, valid_at, expect } => {
            require_written(rows.head(), expect)?;
            visibility.clear(row_support(written.names(table, id)))?;
            version_holds(rows.row(table, id, guard_step::guard_time(*valid_at, time))?, expect, visibility)
        }
        Guard::CountAtMost { range, .. } => count_at_most(rows, range, time, visibility),
    }
}

/// A restricted caller may test only the rows that its own request writes.
fn row_support(written: bool) -> DecisionSupport {
    if written { DecisionSupport::Written } else { DecisionSupport::Open }
}

fn version_holds(row: Option<db_writer::Version>, expect: &Version, visibility: &DecisionScope) -> Result<bool> {
    if let Some(version) = &row { require_version(visibility, version)?; }
    let at_basis = match expect {
        Version::Absent | Version::Present => false,
        Version::Written(basis) => row.as_ref().and_then(|version| version.written()) == Some(*basis),
    };
    Ok(guard_step::version_stands(expected(expect), row.is_some(), at_basis))
}

fn expected(version: &Version) -> Expected {
    match version {
        Version::Absent => Expected::Absent,
        Version::Present => Expected::Present,
        Version::Written(_) => Expected::Written,
    }
}

/// A guard that names a basis is refused where the history of `head` does not have it.
fn require_written(head: Cut, expect: &Version) -> Result<()> {
    match expect {
        Version::Written(basis) => validate_written_basis(head, *basis),
        Version::Absent | Version::Present => Ok(()),
    }
}

fn validate_written_basis(head: Cut, basis: Basis) -> Result<()> {
    if !claim_step::covered(basis.order(head.basis)) {
        return Err(Anomaly::from_code(crate::errors::WRITTEN_BASIS, "The written basis is not an applied cut of this history"));
    }
    Ok(())
}

pub(super) fn require_version(
    visibility: &DecisionScope, version: &db_writer::Version,
) -> Result<()> {
    if version.cells.is_some() { visibility.require_read()?; }
    Ok(())
}

/// A count over a range names no closed set of rows, so a restricted caller is refused before it counts.
fn count_at_most(rows: &dyn Rows, range: &CountRange, time: Timestamp, visibility: &DecisionScope) -> Result<bool> {
    visibility.clear(DecisionSupport::Open)?;
    rows.count_at_most(range, time)
}

/// A caller without the read right can support a point guard with a row it writes.
/// Keep the request's identities in table order only when that distinction matters.
#[derive(Default)]
pub(super) struct WrittenRows<'a>(Vec<(&'a TableRef, &'a EntityId)>);

impl<'a> WrittenRows<'a> {
    fn of(request: &'a GuardedWrite, visibility: &DecisionScope) -> Self {
        if !visibility.may_write() || visibility.require_read().is_ok()
            || !request.requires.iter().chain(&request.guards).any(|g| matches!(g, Guard::Version { .. } | Guard::Unchanged(_)))
        {
            return Self::default();
        }
        let mut written = Vec::new();
        for effect in request.then.rows.iter().chain(&request.otherwise.rows) {
            let RowEffect::Put { table, rows, .. } = effect else { continue };
            written.extend(rows.iter().map(|row| (table, &row.id)));
        }
        written.sort_unstable();
        written.dedup();
        Self(written)
    }

    fn names(&self, table: &TableRef, id: &EntityId) -> bool {
        self.0.binary_search(&(table, id)).is_ok()
    }

    /// Whether the request writes the row `table` keys at `iid`.
    fn names_iid(&self, rows: &dyn Rows, table: &TableRef, iid: rtdb_storage_encoding::id::Iid) -> bool {
        let start = self.0.partition_point(|(named, _)| *named < table);
        let (_, tail) = self.0.split_at(start);
        tail.iter().copied().take_while(|(named, _)| *named == table)
            .any(|(_, id)| rows.reads().entity_iid(table, id).is_ok_and(|keyed| keyed == iid))
    }
}

/// Whether a claim over the row of `history` still holds. Every stored expiry is read first, so one that cannot be read
/// refuses the claim whatever else changed.
pub(super) fn history_stands(judged: &claim_step::Judged, history: &[db_writer::Version]) -> Result<bool> {
    let seen = history.iter().map(|version| Ok(claim_step::Seen {
        written: version.position, written_at: version.system_from.0, lower: version.valid.lower().0, upper: version.valid.upper().0,
        expires: version.cells.as_ref().map(rtdb_fold_persisted::persisted::stored_expiry).transpose()?.flatten(),
    })).collect::<Result<Vec<_>>>()?;
    Ok(claim_step::unchanged(judged, &seen))
}

/// Nothing in the claim's footprint changed between its cut and `now`: no write, no erase, no
/// redeclaration, and no row's valid time or lifetime begins or ends between the instant its statements judged it at and
/// `now`, whichever of the two is later. A read judges the two rules at different instants, so each has its own.
/// A restricted caller's claim is judged only over rows it writes; a footprint over a table, an index range or the whole
/// database names no closed set of rows and refuses before any version is read.
pub(super) fn claim_unchanged(
    rows: &dyn Rows, claim: &ClaimEvidence, now: Timestamp, visibility: &DecisionScope, written: &WrittenRows,
) -> Result<bool> {
    clear_claim(rows, claim, visibility, written)?;
    let cut = state::claim_cut(rows.meta(), rows.reads(), rows.head(), claim.basis)?;
    let judged = claim_step::Judged {
        position: cut.basis.position(), time: cut.system_time.0, now: now.0,
        live_at: decide_w41_step::claim_clock(claim.live_at, cut.system_time).0,
        valid_at: decide_w41_step::claim_clock(claim.valid_at, cut.system_time).0,
    };
    let changed = |_: &TableRef, history: &[db_writer::Version]| -> Result<bool> {
        for version in history { require_version(visibility, version)?; }
        Ok(!history_stands(&judged, history)?)
    };
    match claim.footprint.regions() {
        None => database_unchanged(rows, claim, cut, &changed),
        Some(regions) => regions_unchanged(rows, claim, regions, cut, &changed),
    }
}

fn regions_unchanged(
    rows: &dyn Rows, claim: &ClaimEvidence, regions: &BTreeSet<ClaimRegion>, cut: Cut,
    changed: &impl Fn(&TableRef, &[db_writer::Version]) -> Result<bool>,
) -> Result<bool> {
    for region in regions {
        if is_changed(rows.meta().defined_at(region.table()).map(|at| claim_step::covered(at.order(claim.basis)))) { return Ok(false); }
        if !region_unchanged(rows, region, cut, changed)? { return Ok(false); }
    }
    Ok(true)
}

fn clear_claim(rows: &dyn Rows, claim: &ClaimEvidence, visibility: &DecisionScope, written: &WrittenRows) -> Result<()> {
    match claim.footprint.regions() {
        None => for _ in rows.meta().tables(rows.meta().head().basis) {
            visibility.clear(DecisionSupport::Open)?;
        },
        Some(regions) => for region in regions {
            visibility.clear(row_support(writes_region(rows, region, written)))?;
        },
    }
    Ok(())
}

/// Whether the request writes the whole of a region. Only one row can be.
fn writes_region(rows: &dyn Rows, region: &ClaimRegion, written: &WrittenRows) -> bool {
    matches!(region, ClaimRegion::Row { table, iid, .. } if written.names_iid(rows, table, *iid))
}

fn database_unchanged(
    rows: &dyn Rows, claim: &ClaimEvidence, cut: Cut,
    changed: &impl Fn(&TableRef, &[db_writer::Version]) -> Result<bool>,
) -> Result<bool> {
    let meta = rows.meta();
    if is_changed(meta.changed_catalog().map(|at| claim_step::covered(at.order(claim.basis)))) { return Ok(false); }
    let tables: BTreeSet<_> = meta.tables(meta.head().basis).map(|(table, _)| table)
        .chain(rows.reads().head().snapshot().table_names()).collect();
    for table in tables {
        if !table_unchanged(rows, table, cut, None, changed)? { return Ok(false); }
    }
    Ok(true)
}

type ClaimRange = (String, Option<Vec<u8>>, Option<Vec<u8>>);

fn region_unchanged(
    rows: &dyn Rows, region: &ClaimRegion, cut: Cut,
    changed: &impl Fn(&TableRef, &[db_writer::Version]) -> Result<bool>,
) -> Result<bool> {
    let meta = rows.meta();
    let table = region.table();
    if let ClaimRegion::Row { iid, standing, .. } = region {
        let Some(history) = rows.reads().claimed(table, *iid, *standing, cut)? else { return Ok(false); };
        let history = state::current_generation(meta, table, history);
        return Ok(!changed(table, &history)?);
    }
    table_unchanged(rows, table, cut, claim_range(meta, region)?, changed)
}

/// The keys of an index range. Use a table footprint when byte comparisons cannot delimit the key.
fn claim_range(meta: &rtdb_fold_persisted::history::DbHead, region: &ClaimRegion) -> Result<Option<ClaimRange>> {
    let ClaimRegion::IndexRange { table, index, lower, upper } = region else { return Ok(None) };
    let (definition, column) = meta.table(table).and_then(|definition| Some((definition, definition.indexes.get(index)?)))
        .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "Claim names an unknown index"))?;
    Ok(column.uses_byte_keys(&definition.schema).then(|| (column.column.clone(), lower.clone(), upper.clone())))
}

fn table_unchanged(
    rows: &dyn Rows, table: &TableRef, cut: Cut, range: Option<ClaimRange>,
    changed: &impl Fn(&TableRef, &[db_writer::Version]) -> Result<bool>,
) -> Result<bool> {
    if rows.reads().table_erased_after(table, cut)? { return Ok(false); }
    for (_, history) in rows.entities(table)? {
        if meets_range(&history, range.as_ref()) && changed(table, &history)? { return Ok(false); }
    }
    Ok(true)
}

/// A claim without a range covers every row of the table.
fn meets_range(history: &[db_writer::Version], range: Option<&ClaimRange>) -> bool {
    range.is_none_or(|(column, lower, upper)| history_intersects(history, column, lower.as_deref(), upper.as_deref()))
}

fn history_intersects(
    history: &[db_writer::Version], column: &str, lower: Option<&[u8]>, upper: Option<&[u8]>,
) -> bool {
    history.iter().filter_map(|version| version.cells.as_ref())
        .filter_map(|cells| cells.get(column).and_then(db_writer::index_key))
        .any(|key| decide_w41_step::in_claim_range(lower.map(|lo| key.cmp(lo)), upper.map(|hi| key.cmp(hi))))
}

#[test]
fn only_a_restricted_point_guard_indexes_the_rows_of_both_arms() {
    use rtdb_domain::scope::{RowAnswers, RowWrites};
    let table = TableRef::new("public", "docs");
    let put = |name: &str| RowEffect::Put {
        table: table.clone(), if_absent: false,
        rows: vec![Row { id: EntityId::String(name.into()), valid: None, cells: StructFields::new() }],
    };
    let mut request = GuardedWrite {
        key: RetryIdentity::perpetual(vec![1; 16]).unwrap(), window: Window::default(), require: Vec::new(),
        guards: Vec::new(), requires: Vec::new(),
        then: Effects::rows(vec![put("two"), put("two")]), otherwise: Effects::rows(vec![put("one")]),
        adapter: None, request_digest: None, request_memory: None, anchor: Default::default(),
    };
    let restricted = DecisionScope::unrestricted().with_row_answers(RowAnswers::Refused);
    assert!(WrittenRows::of(&request, &restricted).0.is_empty());
    request.requires.push(Guard::Version {
        table: table.clone(), id: EntityId::String("one".into()), valid_at: None, expect: Version::Present,
    });
    assert!(WrittenRows::of(&request, &DecisionScope::unrestricted()).0.is_empty());
    assert!(WrittenRows::of(&request, &restricted.clone().with_row_writes(RowWrites::Refused)).0.is_empty());
    let written = WrittenRows::of(&request, &restricted);
    assert_eq!(written.0.len(), 2);
    assert!(written.names(&table, &EntityId::String("two".into())));
    assert!(!written.names(&table, &EntityId::String("absent".into())));
    let [RowEffect::Put { table: owner, rows, .. }] = request.otherwise.rows.as_slice() else { panic!() };
    let [(named, id), _] = written.0.as_slice() else { panic!() };
    assert!(std::ptr::eq(*named, owner));
    assert!(std::ptr::eq(*id, &rows[0].id));
}

#[test]
fn only_a_missed_local_resolution_leaves_the_write_key_unused() {
    use std::cmp::Ordering;

    assert!(!claim_step::covered(None));
    assert!(!claim_step::covered(Some(Ordering::Greater)));
    assert!(claim_step::covered(Some(Ordering::Equal)));
    assert!(claim_step::covered(Some(Ordering::Less)));
    assert_eq!(claim_step::failed_claim(true, true, 7), Ok(false));
    assert_eq!(claim_step::failed_claim(true, false, 7), Err(7));
    assert_eq!(claim_step::failed_claim(false, true, 8), Err(8));
    let session = claim_step::resolution(true, true, true);
    assert!(claim_step::answer_only(false, session, true));
    assert!(!claim_step::answer_only(false, session, false));
    assert!(!claim_step::answer_only(false, claim_step::resolution(true, true, false), true));
}
