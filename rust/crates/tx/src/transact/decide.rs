//! One decision: the checks, guards and operations of a request, judged at a [`View`].

use author::{Author, ClearedArm};
use super::candidate::{Candidate, Decided};

use {rtdb_value::{coord::TimedCut as Cut, error::{ForbiddenKind, Kind}}, rtdb_domain::scope::{DecisionSupport, DecisionScope}};
use crate::{claim_step, record_effect::Effect};
use super::state::{Input, Rows, View};
use super::*;

pub(in crate::transact) mod author;
pub(crate) mod held_copies;
pub(crate) mod resolve;
pub(crate) mod router;
pub(super) mod sql_indexes;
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
        tx: ResolvedTransact,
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

pub(crate) fn decide_request<'v>(view: &View<'v>, input: Input<'_>, adapter_receipt_retention: std::time::Duration) -> Result<Decision<'v>> {
    let Input { request, position, time, census_moment, witnessed_lower, witnessed_upper, now, authority, typed_places, counter_epoch, legal_erasure_bound, answer_replays, committed_fence_head, .. } = input;
    if let Some((_, submit)) = request.adapter_submit() {
        submit.validate_unit_ids()?;
    }
    // An adapter's receipt has no namespace, under any authority ([`adapter_resolve::resolve_adapter`]).
    let receipt_namespace = authority.filter(|_| request.adapter.is_none()).map(|authority| authority.receipt_namespace);
    // A typed submission on a table placed by its key's place is decided at the place's owner, and its receipt is anchored
    // there (SHARD-v2): an adapter request names the place of its rows as its anchor, as an ordinary transaction does.
    let stored = view.receipt_at(request.anchor, receipt_namespace, &request.key)?;
    if request.adapter.is_some() {
        let canonical_request = request.canonical_request()?;
        let vacant = match stored {
            Slot::Taken(stored) => {
                return adapter_resolve::retry_adapter(view.cut, view.meta(), request, stored, adapter_receipt_retention)
                    .map(Decision::Answer);
            }
            Slot::Vacant(vacant) => vacant,
        };
        return adapter_resolve::resolve_adapter(view, vacant, adapter_resolve::AdapterResolve {
            request, position, time, census_moment, witnessed_lower, witnessed_upper, now,
            canonical_request, typed_places, counter_epoch, answer_replays,
            committed_fence_head, legal_erasure_bound,
        });
    }
    decide_plain(view, input, stored, receipt_namespace)
}

fn decide_plain<'v>(
    view: &View<'v>, input: Input<'_>, stored: Slot<'v>, receipt_namespace: Option<[u8; 32]>,
) -> Result<Decision<'v>> {
    let Input { request, now, .. } = input;
    let vacant = match stored {
        Slot::Taken(retained) => {
            // A redacted receipt still occupies the key: the request is unverifiable at its position, never executed again.
            let stored = retained.body()?;
            if !stored.compare(request.retry_fingerprint(&request.canonical_request()?)) {
                return Err(super::receipts::conflicting_key());
            }
            return Ok(Decision::Answer(stored.receipt.into_replay()));
        }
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
    if validation {
        if !features.contains(&LINEARIZABLE) { return Err(feature_required(LINEARIZABLE)); }
    } else if request.window.before.is_some() && !features.contains(&TIMED_TRANSACT) {
        return Err(feature_required(TIMED_TRANSACT));
    }
    let (cut, assigned) = if validation {
        (head, None)
    } else {
        if !judge_step::can_append(position, head.basis.position()) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The append must follow the applied prefix"));
        }
        // The grant assigned the time against the database-wide predecessor and this floor (SHARD-v1 §5).
        let assigned = GrantedTime::at_head(head, now, time)?;
        (Cut { basis: Basis::new(head.basis.database_id(), position), system_time: assigned.time() }, Some(assigned))
    };
    Ok((cut, assigned))
}

fn judge_plain(view: &View<'_>, input: Input<'_>, validation: bool, cut: Cut) -> Result<(Outcome, Decided)> {
    let Input { request, claims, features, authority, visibility, now, .. } = input;
    let decision_time = Timestamp(judge_step::judgment_time(validation, now.0, cut.system_time.0));
    let scope = authority.and_then(|authority| authority.labels);
    let unrestricted = DecisionScope::unrestricted();
    let visibility = visibility.unwrap_or(&unrestricted);
    let result = decide_ops(view, claims, OpsDecisionInput { request, cut, sample: now, time: decision_time, features, scope, visibility });
    let (outcome, decided) = record_judgment(result)?;
    sql_indexes::check(view, &decided, cut.system_time)?;
    let mut decided = decided;
    let effects = &mut decided.effects;
    if !validation {
        // A model names no row that trained it, so the erase of a row takes the models of its place in the same record.
        let rows = router::erased_row_places(view, effects)?;
        effects.extend(router::erase_models(view, &router::ErasedSamples::Rows(&rows), rtdb_value::coord::Version(input.position))?);
    }
    Ok((outcome, decided))
}

fn record_judgment(result: Result<(Outcome, Decided)>) -> Result<(Outcome, Decided)> {
    Ok(match result {
        Ok(decision) => decision,
        Err(error) if judge_step::is_undecided(
            db_writer::needs_reads(&error), error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)),
            error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS
        ) => return Err(error),
        Err(error) if error.is_caller_error() => (super::outcome::record_plain_refusal(&error)?, Decided::default()),
        Err(error) => return Err(error),
    })
}

fn finish_plain<'v>(
    view: &View<'v>, input: Input<'_>, cut: Cut, assigned: Option<AssignedTime>,
    attempt: PlainAttempt<'v>, outcome: Outcome, decided: Decided,
) -> Result<Decision<'v>> {
    let Input { request, legal_erasure_bound, .. } = input;
    let head = view.cut;
    let validation = assigned.is_none();
    let effects = &decided.effects;
    // A session owns one key for the logical intent. Its internal
    // unchanged guard tests this resolution only, so another resolution
    // of an unread transaction may still use the key.
    let answer_only = claim_step::answer_only(validation, session_resolution(request), matches!(&outcome, Outcome::Otherwise { .. }));
    let answer_cut = if answer_only { head } else { cut };
    let receipt = Receipt {
        key: request.key.clone(), basis: answer_cut.basis, system_time: answer_cut.system_time, outcome, replayed: false,
        erasure: effects.iter().any(Effect::records_erasure)
            .then(|| crate::time_window::erase_by(cut.system_time, legal_erasure_bound)).transpose()?,
        adapter: None, reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    };
    let Some(time) = assigned.filter(|_| !answer_only) else {
        return Ok(Decision::Answer(receipt));
    };
    append_plain(view, input, cut, time, attempt, receipt, decided)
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
        receipt_units: Default::default(), ended_labels: Default::default(), retained_copies: 0, dated_units: Vec::new(),
        fingerprint, receipt, metadata, effects, receipt_namespace, admitted_at: now, census_moment,
        request: Some(RecordedRequest::of_canonical(request, &canonical_request, Answered::Refused)?),
        adapter_frame: None, write_admission: None,
        opened: super::opened::Opened::requested(&canonical_request), appended: None,
    };
    Ok(Decision::Append { tx, typed: None, author, time, vacant })
}

#[derive(Clone, Copy)]
pub(super) struct OpsDecisionInput<'a> {
    pub(super) request: &'a GuardedWrite,
    pub(super) cut: Cut,
    pub(super) sample: Timestamp,
    pub(super) time: Timestamp,
    pub(super) features: &'a [&'a str],
    pub(super) scope: Option<&'a ScopeGrant>,
    pub(super) visibility: &'a DecisionScope,
}

/// Refuses a request that uses a feature its caller did not state.
fn require_features(request: &GuardedWrite, features: &[&str]) -> Result<()> {
    if let Some(feature) = request.require.iter().filter(|feature| !features.contains(&feature.as_str())).min() {
        return Err(feature_required(feature));
    }
    if guard_step::lacks_feature(!request.requires.is_empty(), features.contains(&TRANSACT_REQUIRES)) {
        return Err(feature_required(TRANSACT_REQUIRES));
    }
    let ranked_index = rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS;
    let declares_index = request.then.catalog.iter().chain(&request.otherwise.catalog)
        .any(|effect| matches!(effect, CatalogEffect::Declare { change: Declaration::SideIndex(_), .. }));
    if guard_step::lacks_feature(declares_index, features.contains(&ranked_index)) {
        return Err(feature_required(ranked_index));
    }
    Ok(())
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
        if requirement.after() {
            return Err(Anomaly::from_code(crate::errors::INVALID_REQUIREMENT, "A count requirement must use the Before phase"));
        }
        if !evaluate(requirement)? {
            return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, format!("Requirement {i} failed")));
        }
    }
    Ok(())
}

/// The rows that the request writes, and which of its guards fail before it writes them.
fn judge_before(
    view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'_>,
) -> Result<(WrittenRows, Vec<usize>)> {
    let OpsDecisionInput { request, time, visibility, .. } = input;
    let written = WrittenRows::of(request, view.meta(), visibility);
    let evaluate = |guard: &Guard| guard.evaluate(view, time, claims, visibility, &written);
    check_requirements(request, evaluate)?;
    let mut failed = Vec::new();
    for (i, guard) in request.guards.iter().enumerate().filter(|(_, guard)| !guard.after()) {
        let holds = if let Guard::Unchanged(token) = guard && session_resolution(request) {
            let claim = claims.verify(token)?;
            match claim_unchanged(view, &claim, time, visibility, &written) {
                // A verified resolution without a usable local cut cannot establish that its inputs still hold.
                Err(error) => claim_step::failed_claim(
                    error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS,
                    claim.basis.database_id() == view.cut.basis.database_id(), error,
                )?,
                Ok(holds) => holds,
            }
        } else {
            evaluate(guard)?
        };
        if !holds { failed.push(i); }
    }
    Ok((written, failed))
}

/// The first arm, unless a guard over its writes fails. Each such guard is added to `failed`.
fn decide_then(
    view: &View<'_>, claims: &dyn ClaimVerifier, input: OpsDecisionInput<'_>, arm: &ClearedArm<'_>, written: &WrittenRows,
    failed: &mut Vec<usize>,
) -> Result<Option<Decided>> {
    let OpsDecisionInput { request, cut, time, scope, visibility, .. } = input;
    let mut then = Candidate::new(view, cut, scope)?;
    then.execute(arm, visibility)?;
    for (i, guard) in request.guards.iter().enumerate().filter(|(_, guard)| guard.after()) {
        if !guard.evaluate(&then, time, claims, visibility, written)? { failed.push(i); }
    }
    if !judge_step::takes_then(failed.len()) { return Ok(None); }
    if !request.then.is_empty() { then.check_constraints(visibility)?; }
    Ok(Some(then.into_decided()))
}

fn decide_otherwise(view: &View<'_>, input: OpsDecisionInput<'_>, arm: &ClearedArm<'_>) -> Result<Decided> {
    let OpsDecisionInput { request, cut, scope, visibility, .. } = input;
    let mut otherwise = Candidate::new(view, cut, scope)?;
    otherwise.execute(arm, visibility)?;
    if !request.otherwise.is_empty() { otherwise.check_constraints(visibility)?; }
    Ok(otherwise.into_decided())
}

impl Guard {
    pub(super) fn after(&self) -> bool {
        matches!(self, Self::CountAtMost { when: When::After, .. })
    }

    pub(super) fn evaluate(
        &self, rows: &dyn Rows, time: Timestamp, claims: &dyn ClaimVerifier, visibility: &DecisionScope, written: &WrittenRows,
    ) -> Result<bool> {
        match self {
            Self::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time, visibility, written),
            Self::Version { table, id, valid_at, expect } => {
                require_written(rows.head(), expect)?;
                let support = if written.names(table, id) { DecisionSupport::Written } else { DecisionSupport::Open };
                visibility.clear(rows.meta().visibility(table).is_some(), support)?;
                let row = rows.row(table, id, valid_at.unwrap_or(time))?;
                if let Some(version) = &row {
                    require_version(visibility, rows.meta(), table, version)?;
                }
                Ok(match expect {
                    Version::Absent | Version::Present => guard_step::version_stands(expected(expect), row.is_some(), false),
                    Version::Written(basis) => guard_step::version_stands(
                        expected(expect), row.is_some(), row.as_ref().and_then(|version| version.written()) == Some(*basis),
                    ),
                })
            }
            Self::CountAtMost { range, .. } => count_at_most(rows, range, time, visibility),
        }
    }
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
    visibility: &DecisionScope, meta: &db_writer::DbHead, table: &TableRef, version: &db_writer::Version,
) -> Result<()> {
    if let Some(cells) = &version.cells {
        let declaration = meta.visibility(table);
        visibility.require(declaration.is_some(), declaration.and_then(|column| column.label(cells)))?;
    }
    Ok(())
}

/// A count over a range names no closed set of rows, so a restricted caller is refused before it counts.
fn count_at_most(rows: &dyn Rows, range: &CountRange, time: Timestamp, visibility: &DecisionScope) -> Result<bool> {
    visibility.clear(rows.meta().visibility(&range.table).is_some(), DecisionSupport::Open)?;
    rows.count_at_most(range, time)
}

/// The rows the request puts with a label its own cells carry and the caller may write, by table: the one
/// support beyond the caller's readable rows that a condition may disclose (trust.allium `DecisionScopeSupport`).
#[derive(Default)]
pub(super) struct WrittenRows(BTreeMap<TableRef, BTreeSet<EntityId>>);

impl WrittenRows {
    pub(super) fn of(request: &GuardedWrite, meta: &DbHead, visibility: &DecisionScope) -> Self {
        let mut written: BTreeMap<TableRef, BTreeSet<EntityId>> = BTreeMap::new();
        for effect in request.then.rows.iter().chain(&request.otherwise.rows) {
            let RowEffect::Put { table, rows, .. } = effect else { continue };
            let declaration = meta.visibility(table);
            for row in rows {
                let authorized = declaration.is_none_or(|declaration| {
                    let label = match row.cells.get(declaration.column.as_str()) {
                        Some(Cell::Value(Value::Binary(label) | Value::FixedSizeBinary(label))) => Some(label.as_slice()),
                        _ => None,
                    };
                    rtdb_typed_engine::judge::write_gate::authorized(label, |label| visibility.admits_write_label(label))
                });
                if authorized { written.entry(table.clone()).or_default().insert(row.id.clone()); }
            }
        }
        Self(written)
    }

    pub(super) fn names(&self, table: &TableRef, id: &EntityId) -> bool {
        self.0.get(table).is_some_and(|ids| ids.contains(id))
    }

    /// Whether the request writes the row `table` keys at `iid`.
    fn names_iid(&self, rows: &dyn Rows, table: &TableRef, iid: rtdb_value::id::Iid) -> bool {
        self.0.get(table).is_some_and(|ids| ids.iter().any(|id| rows.reads().entity_iid(table, id).is_ok_and(|keyed| keyed == iid)))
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
    let basis = claim.basis;
    let cut = state::claim_cut(rows.meta(), rows.reads(), rows.head(), basis)?;
    let judged = claim_step::Judged {
        position: cut.basis.position(), time: cut.system_time.0, now: now.0,
        live_at: decide_w41_step::claim_clock(claim.live_at, cut.system_time).0,
        valid_at: decide_w41_step::claim_clock(claim.valid_at, cut.system_time).0,
    };
    let changed = |table: &TableRef, history: &[db_writer::Version]| -> Result<bool> {
        for version in history {
            require_version(visibility, rows.meta(), table, version)?;
        }
        Ok(!history_stands(&judged, history)?)
    };
    let Some(regions) = claim.footprint.regions() else {
        return database_unchanged(rows, claim, cut, &changed);
    };
    for region in regions {
        let table = region.table();
        if is_changed(rows.meta().defined_at(table).map(|at| claim_step::covered(at.order(basis)))) { return Ok(false); }
        if !region_unchanged(rows, region, cut, &changed)? { return Ok(false); }
    }
    Ok(true)
}

fn clear_claim(rows: &dyn Rows, claim: &ClaimEvidence, visibility: &DecisionScope, written: &WrittenRows) -> Result<()> {
    let governed = |table: &TableRef| rows.meta().visibility(table).is_some();
    match claim.footprint.regions() {
        None => for (table, _) in rows.meta().tables(rows.meta().head().basis) {
            visibility.clear(governed(table), DecisionSupport::Open)?;
        },
        Some(regions) => for region in regions {
            let table = region.table();
            let support = match region {
                ClaimRegion::Row { iid, .. } if written.names_iid(rows, table, *iid) => DecisionSupport::Written,
                _ => DecisionSupport::Open,
            };
            visibility.clear(governed(table), support)?;
        },
    }
    Ok(())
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
    let range = match region {
        ClaimRegion::IndexRange { index, lower, upper, .. } => {
            let (definition, column) = meta.table(table).and_then(|definition| Some((definition, definition.indexes.get(index)?)))
                .ok_or_else(|| Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "Claim names an unknown index"))?;
            // Use a table footprint when byte comparisons cannot delimit the key.
            column.uses_byte_keys(&definition.schema).then(|| (column.column.clone(), lower.clone(), upper.clone()))
        }
        _ => None,
    };
    table_unchanged(rows, table, cut, range, changed)
}

fn table_unchanged(
    rows: &dyn Rows, table: &TableRef, cut: Cut, range: Option<ClaimRange>,
    changed: &impl Fn(&TableRef, &[db_writer::Version]) -> Result<bool>,
) -> Result<bool> {
    if rows.reads().table_erased_after(table, cut)? { return Ok(false); }
    for (_, history) in rows.entities(table)? {
        if let Some((column, lower, upper)) = &range
            && !history_intersects(&history, column, lower.as_deref(), upper.as_deref())
        {
            continue;
        }
        if changed(table, &history)? { return Ok(false); }
    }
    Ok(true)
}

fn history_intersects(
    history: &[db_writer::Version], column: &str, lower: Option<&[u8]>, upper: Option<&[u8]>,
) -> bool {
    history.iter().filter_map(|version| version.cells.as_ref())
        .filter_map(|cells| cells.get(column).and_then(db_writer::index_key))
        .any(|key| decide_w41_step::in_claim_range(lower.map(|lo| key.cmp(lo)), upper.map(|hi| key.cmp(hi))))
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
