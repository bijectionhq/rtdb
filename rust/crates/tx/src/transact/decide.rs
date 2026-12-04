//! One decision: the checks, guards and operations of a request, judged at a [`View`].

use super::candidate::Candidate;
use rtdb_format::data::StoredEvent;

use super::db_writer::{Cut, Effect, FoldMetaEffect};
use super::state::{Input, Rows, View};
use super::*;

pub(super) enum Decision {
    Answer(Receipt),
    /// `cut` is where the record publishes: its own position, or the terminal slot of a timed write.
    Append { position: u64, tx: ResolvedTransact, cut: Cut },
}

pub(super) fn decide_request(view: &View<'_>, input: Input<'_>, adapter_receipt_retention: std::time::Duration) -> Result<Decision> {
    let Input { request, position, now, features, claims, authority, workload, funding, timed_store, derive_work_capacity } = input;
    view.meta().require_local_custody()?;
    validate_key(&request.key)?;
    if request.contains_native_custody_transfer() && (authority.is_some() || workload.is_some()) {
        return Err(native_custody_command_error());
    }
    if let [Op::NativeDependentCustody(NativeDependentCustodyOrder::Dispose(disposition))] = request.ops.as_slice() {
        check_native_custody_fence(view, &disposition.fence)?;
    }
    if request.contains_source_command() {
        if authority.is_some() || workload.is_some() || funding.is_some() || timed_store.is_some() {
            return Err(source::source_command_shape());
        }
        request.check_source_command()?;
    }
    let appointment = funding.filter(|input| input.is_appointment());
    let funding = funding.filter(|input| !input.is_appointment());
    let funded_request = funding.is_some() || appointment.is_some();
    let funded_terminal = funding.or(appointment).is_some_and(FundingInput::takes_terminal);
    if appointment.is_some() && (authority.is_some() || workload.is_some()) {
        return Err(appointment_invalid());
    }
    if appointment.is_none() && request.require.iter().any(|feature| feature == FUNDED_APPOINTMENT) {
        return Err(appointment_invalid());
    }
    let hold = if request.ops.iter().chain(&request.otherwise).any(|op| matches!(op, Op::ScopedHold(_))) {
        let [Op::ScopedHold(command)] = request.ops.as_slice() else { return Err(invalid_scoped_hold()); };
        if authority.is_none_or(|authority| authority.receipt_namespace != command.owner())
            || workload.is_some() || request.canonical_request()? != Transact::scoped_hold(command.clone()).canonical_request()?
            || request.custody_request_digest.is_some()
        {
            return Err(invalid_scoped_hold());
        }
        Some(command)
    } else { None };
    let receipt_namespace = request.receipt_namespace(
        workload.map(|admission| admission.namespace).or(authority.map(|authority| authority.receipt_namespace))
            .or(appointment.and_then(FundingInput::managed_appointment_namespace))
    );
    let stored = view.receipt(receipt_namespace, &request.key)?;
    if request.ops.iter().chain(&request.otherwise).any(|op| matches!(op, Op::Adapter { .. })) {
        let (principal, submit) = request.adapter_submit().ok_or_else(adapter_resolve::adapter_shape)?;
        if authority.is_some() || workload.is_some() || funded_request || hold.is_some() || receipt_namespace.is_some()
            || timed_store.is_some()
        {
            return Err(adapter_resolve::adapter_shape());
        }
        return adapter_resolve::resolve_adapter(view, request, principal, submit, stored.as_ref(), position, now,
            request.canonical_request()?, adapter_receipt_retention);
    }
    if let Some(stored) = &stored {
        stored.require_comparable_body()?;
    }
    let family = workload.map(workload::Admission::family);
    let workload_digest = workload.map(workload::Admission::authorization_digest);
    let canonical_request = request.canonical_request()?;
    let fingerprint = if let Some(timing) = timed_store {
        if authority.is_some() || workload.is_some() || funded_request || hold.is_some() || receipt_namespace.is_some() {
            return Err(timed_store_shape());
        }
        timing.check_request(request)?;
        timing.fingerprint(&canonical_request)
    } else {
        request.custody_request_digest.unwrap_or_else(|| Sha256::digest(canonical_request.as_bytes()).into())
    };
    if let Some(command) = request.store_writer_change() {
        if authority.is_some() || workload.is_some() || funded_request || hold.is_some()
            || request.custody_request_digest.is_some()
            || canonical_request != command.transaction().canonical_request()?
        {
            return Err(store_append_shape());
        }
        return store_writer::resolve_change(view, request, command, position, now, fingerprint, canonical_request, stored.as_ref());
    }
    if let Some(stored) = &stored && appointment.is_none() {
        let same_request = match workload_digest {
            Some(digest) => stored.matches_workload_digest(digest)
                && (stored.workload_digest.is_none() || stored.fingerprint == fingerprint),
            None => stored.fingerprint == fingerprint,
        };
        if !same_request || stored.workload != family {
            return Err(conflicting_key());
        }
        if funding.is_none() {
            if stored.receipt.decision_clock.is_some() { return Err(conflicting_key()); }
            return Ok(Decision::Answer(replay(&stored.receipt)));
        }
    }
    if request.ops.iter().chain(&request.otherwise).any(|op| matches!(op, Op::Store(_) | Op::StoreAddressCloses { .. }
        | Op::StoreCloses { .. } | Op::StoreReadmissionEpochs { .. }))
    {
        let append = request.store_append().ok_or_else(store_append_shape)?;
        if authority.is_some() || workload.is_some() || funded_request || hold.is_some() || receipt_namespace.is_some() {
            return Err(store_append_shape());
        }
        return store_resolve::resolve_store(view, request, append, position, now, claims, fingerprint, canonical_request,
            timed_store, derive_work_capacity);
    }
    let funded = if let Some(input) = funding {
        if workload.is_some() { return Err(funding_invalid()); }
        match resolve_funding(view, request, input, stored.as_ref(), authority)? {
            FundingDecision::Replay(receipt) => return Ok(Decision::Answer(receipt)),
            decision => Some(decision),
        }
    } else { None };
    if workload.is_some() {
        for claim in request.claims() { claims.verify(claim)?; }
    }
    if request.has_unsealed_custody() {
        return Err(if !features.contains(&ROW_CUSTODY) {
            feature_required(ROW_CUSTODY)
        } else if request.ops.iter().chain(&request.otherwise).flat_map(Op::put_rows)
            .any(|row| row.custody_group.is_some_and(|group| view.meta().custody_revocation(group).is_some()))
        {
            candidate::erased_custody_group()
        } else {
            Anomaly::incorrect("rtdb/custody-payload", "Protected columns must be sealed before admission")
        });
    }

    if view.pending { return Err(pending_error()); }
    let head = view.cut;
    let validation = !funded_request && workload.is_none() && request.ops.is_empty() && request.otherwise.is_empty();
    let before = if funded_request {
        None
    } else if validation {
        if !features.contains(&LINEARIZABLE) { return Err(feature_required(LINEARIZABLE)); }
        None
    } else {
        if request.window.before.is_some() && !features.contains(&TIMED_TRANSACT) {
            return Err(feature_required(TIMED_TRANSACT));
        }
        workload.map_or(request.window.before, |admission| admission.cutoff())
    };
    let cut = if validation {
        head
    } else {
        if position <= head.basis.position() {
            return Err(Anomaly::fault("rtdb/transaction-order", "The append must follow the applied prefix"));
        }
        let receipt_position = if before.is_some() || funded_terminal {
            position.checked_add(1).ok_or_else(|| {
                Anomaly::fault("rtdb/transaction-order", "The proposed transaction has no terminal position")
            })?
        } else {
            position
        };
        let receiver_time = appointment.filter(|input| input.managed_appointment_namespace().is_some())
            .and_then(FundingInput::appointment_observed_at).unwrap_or(Timestamp::MIN);
        let system_time = crate::system_time::assign(
            None,
            (head.basis.position() > 0).then_some(head.system_time.0),
            crate::system_time::TimeReq::Observed(now.max(receiver_time).0),
        ).map(Timestamp).map_err(crate::system_time::time_refusal)?;
        Cut { basis: Basis::new(head.basis.database_id(), receipt_position), system_time }
    };
    let appointment = match appointment {
        Some(FundingInput::Appointment { owner, command, sample, .. }) => {
            match resolve_appointment(view, request, owner, command, sample, stored.as_ref(), cut, fingerprint)? {
                AppointmentDecision::Replay(receipt) => return Ok(Decision::Answer(receipt)),
                decision => Some(decision),
            }
        }
        _ => None,
    };
    if appointment.is_some() && receipt_namespace.is_some() {
        for claim in request.claims() { claims.verify(claim)?; }
    }
    let decision_time = now.max(cut.system_time);
    let scope = authority.map(|authority| authority.labels);
    let mut decision_clock = None;
    let decide = |sample, time, scope, terms_time| {
        decide_ops(request, view, cut, sample, time, features, claims, scope, terms_time)
    };
    let result = if let Some(appointment) = appointment {
        let (offer, decision) = match appointment {
            AppointmentDecision::Prepare(offer) => {
                let address = offer.appointment_address().ok_or_else(invalid_record)?;
                (offer, (Outcome::Then, vec![funding::appointment::address_marker(address, &request.key)]))
            }
            AppointmentDecision::Activate { appointment, sample } => (appointment, decide(sample, sample, None, Some(sample))?),
            AppointmentDecision::Consume { appointment, sample } =>
                (appointment, decide(sample, sample, None, Some(appointment.reading()))?),
            AppointmentDecision::Replay(_) => unreachable!("replay answered above"),
        };
        if receipt_namespace.is_some() && !offer.managed_appointment_time_valid(cut) {
            return Err(appointment_unavailable());
        }
        check_appointment_effects(request, offer, &decision.0, &decision.1)?;
        decision_clock = Some(offer);
        Ok(decision)
    } else if let Some(funded) = funded {
        match funded {
            FundingDecision::Book(offer) => {
                decision_clock = Some(offer);
                Ok((Outcome::Then, Vec::new()))
            }
            FundingDecision::Consume { receipt, sample, refusal } => {
                decision_clock = Some(receipt);
                match refusal {
                    Some(error) => Err(error),
                    None => decide(sample, sample, scope, Some(receipt.reading())),
                }
            }
            FundingDecision::Replay(_) => unreachable!("replay answered above"),
        }
    } else if let Some(command) = hold {
        let labels = scope.ok_or_else(invalid_scoped_hold)?;
        let publication = scoped_publication(view, command, labels)?;
        view.meta().check_scoped_hold(command, now, publication.as_ref(), &view.head.snapshot.addresses()).map(|()| {
            let floor = view.head.catalog.fold().read_floor();
            (Outcome::Then, vec![Effect::Meta(FoldMetaEffect::ScopedHold { command: command.clone(), observed_at: now, floor })])
        })
    } else if let Some(outcome) = workload.and_then(workload::Admission::settlement) {
        Ok((outcome, Vec::new()))
    } else if workload.is_some() && before.is_some_and(|deadline| decision_time >= deadline) {
        return Err(workload::denied());
    } else {
        decide(now, decision_time, scope, None)
    };
    let (outcome, effects) = match result {
        Ok(decision) => decision,
        Err(error) if error.code == db_writer::NEED_READS => return Err(error),
        Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Vec::new()),
        Err(error) => return Err(error),
    };
    let mut effects = effects;
    if family == Some(workload::Family::AdvancePlacement) && matches!(outcome, Outcome::Then) {
        effects.push(workload::placement_marker());
    }
    if address_close::has_owned_effects(&effects) || address_close::has_protected_append_effects(&effects)
        || address_close::changes_owned_store_table(view.meta(), &effects)
    {
        return Err(Anomaly::incorrect("rtdb.store/closure-contribution", "An ordinary transaction cannot change native closure state"));
    }
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: effects.iter().any(Effect::is_erase).then_some(Erasure::Pending),
        decision_clock, store_reading: None, adapter: None,
    };
    if validation {
        return Ok(Decision::Answer(receipt));
    }
    let mut tx = ResolvedTransact {
        fingerprint, receipt, effects, before, receipt_namespace, admitted_at: now, workload: family,
        workload_digest, request: Some(canonical_request), timed_store: None, adapter_frame: None,
    };
    if funded_terminal {
        // The original stays pending until its terminal settles its durability against the log cutoff.
        tx.before = Some(tx.funded_before()?.unwrap_or(cut.system_time));
    }
    Ok(Decision::Append { position, tx, cut })
}

/// The requirements, guards and arms of an ordinary request, at `cut`.
#[allow(clippy::too_many_arguments)]
pub(super) fn decide_ops(
    request: &Transact, view: &View<'_>, cut: Cut, sample: Timestamp, time: Timestamp,
    features: &[&str], claims: &dyn ClaimVerifier, scope: Option<&LabelScope>, terms_time: Option<Timestamp>,
) -> Result<(Outcome, Vec<Effect>)> {
    if let Some(feature) = request.require.iter().filter(|feature| {
        !features.contains(&feature.as_str())
            && !(feature.as_str() == REVIEWED_CUSTODY_PLACEMENT && features.contains(&ROW_CUSTODY))
            && !(matches!(feature.as_str(), DECISION_CLOCK_OFFER | FUNDED_APPOINTMENT) && terms_time.is_some())
    }).min() {
        return Err(feature_required(feature));
    }
    if !request.requires.is_empty() && !features.contains(&TRANSACT_REQUIRES) {
        return Err(feature_required(TRANSACT_REQUIRES));
    }
    let ranked_index = rtdb_types::rtdb_v1::RANKED_INDEX_DECLARATIONS;
    if !features.contains(&ranked_index) && request.ops.iter().chain(&request.otherwise)
        .any(|op| matches!(op, Op::Declare { change: Declaration::RankedIndex { .. }, .. }))
    {
        return Err(feature_required(ranked_index));
    }
    let response_release = request.is_response_release();
    let reviewed_custody = request.uses_reviewed_custody();
    if reviewed_custody && (
        scope.is_some() || request.otherwise.iter().any(Op::is_reviewed_custody)
            || !matches!(request.requires.first(), Some(Guard::Version { valid_at: Some(_), expect: Version::Written(_), .. }))
            || !request.require.iter().any(|feature| feature == REVIEWED_CUSTODY_PLACEMENT)
    ) {
        return Err(Anomaly::incorrect("rtdb/custody-review", "A reviewed placement requires original writer authority and the accepting arm"));
    }
    if request.contains_native_custody_transfer() {
        let key = match request.ops.as_slice() {
            [Op::NativeCustodyTransfer { custody, destination }] => native_custody_key(custody, destination.is_some()),
            [Op::NativeDependentCustody(order)] => dependent_custody_key(order),
            _ => return Err(native_custody_command_error()),
        };
        if scope.is_some() || !request.otherwise.is_empty() || !request.guards.is_empty()
            || !request.requires.is_empty() || request.window != Window::default()
            || request.custody_request_digest.is_some() || request.key != key
        {
            return Err(native_custody_command_error());
        }
    }
    if request.uses_custody() {
        if request.contains_response_release() && (!response_release || scope.is_some()) {
            return Err(Anomaly::incorrect("rtdb/custody-release", "Response release requires its original writer and private receipt namespace"));
        }
        if !response_release && !features.contains(&ROW_CUSTODY) {
            return Err(feature_required(ROW_CUSTODY));
        }
    }
    if let [Op::AdmitCustodyResponse(admission)] = request.ops.as_slice()
        && request.key.as_slice() != admission.part_key()?.as_slice()
    {
        return Err(Anomaly::incorrect("rtdb/custody-release", "Response admission requires the original part key"));
    }
    let Window { not_before, before } = request.window;
    if not_before.zip(before).is_some_and(|(start, end)| start >= end) {
        return Err(Anomaly::incorrect("rtdb/invalid-window", "The transaction window is empty"));
    }
    if before.is_some_and(|before| time >= before) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/window-expired", "The transaction window has expired"));
    }
    if let Some(start) = not_before.filter(|start| sample < *start) {
        return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/window-pending", "The transaction window has not opened")
            .with_context("retry_after_micros", start.0.saturating_sub(sample.0).into()));
    }

    let guard_time = if request.require.iter().any(|feature| feature == FUNDED_APPOINTMENT) {
        time
    } else {
        terms_time.unwrap_or(time)
    };
    let funded_scope = terms_time.is_some() && scope.is_some();
    let evaluate = |guard: &Guard, rows: &dyn Rows| {
        if funded_scope && guard.is_store_guard() { return Err(funding_invalid()); }
        guard.evaluate(rows, guard_time, claims)
    };
    for (i, requirement) in request.requires.iter().enumerate() {
        if requirement.after() {
            return Err(Anomaly::incorrect("rtdb/invalid-requirement", "A count requirement must use the Before phase"));
        }
        let valid = if response_release || (reviewed_custody && i == 0) {
            CustodyWriterFence::check_requirement(requirement, view, time)?
        } else {
            evaluate(requirement, view)?
        };
        if !valid {
            return Err(Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, format!("Requirement {i} failed")));
        }
    }

    let mut failed = Vec::new();
    for (i, guard) in request.guards.iter().enumerate().filter(|(_, guard)| !guard.after()) {
        if !evaluate(guard, view)? { failed.push(i); }
    }
    if failed.is_empty() {
        let mut then = Candidate::new(view, cut, scope)?;
        then.terms_time = terms_time;
        then.execute(&request.ops, &request.key)?;
        for (i, guard) in request.guards.iter().enumerate().filter(|(_, guard)| guard.after()) {
            if !evaluate(guard, &then)? { failed.push(i); }
        }
        if failed.is_empty() {
            if !request.ops.is_empty() { then.check_constraints()?; }
            return Ok((Outcome::Then, then.into_effects()));
        }
    }
    let mut otherwise = Candidate::new(view, cut, scope)?;
    otherwise.terms_time = terms_time;
    otherwise.execute(&request.otherwise, &request.key)?;
    if !request.otherwise.is_empty() { otherwise.check_constraints()?; }
    Ok((Outcome::Otherwise { failed }, otherwise.into_effects()))
}

pub(super) fn check_native_custody_fence(view: &View<'_>, fence: &NativeCustodyFence) -> Result<()> {
    let receipt = exact_original_receipt(view, &fence.revoke_key, Some(native_checkpoint_namespace()), fence.revoked_at,
        original_custody_family)?;
    if receipt.outcome != Outcome::Then || receipt.erasure.is_some() {
        return Err(native_custody_command_error());
    }
    Ok(())
}

/// The original, applied, non-refused receipt under `(namespace, key)` at exactly `basis`.
pub(super) fn exact_original_receipt(
    view: &View<'_>, key: &[u8], namespace: Option<[u8; 32]>, basis: Basis, allows_family: impl Fn(WorkloadFamily) -> bool,
) -> Result<Receipt> {
    validate_key(key)?;
    let stored = view.receipt(namespace, key)?.ok_or_else(unknown_receipt)?;
    if stored.receipt.basis != basis
        || !(namespace.is_none() || stored.workload.is_some_and(&allows_family))
        || stored.receipt.decision_clock.is_some_and(|offer| offer.booked())
        || stored.receipt.erasure == Some(Erasure::Pending)
        || matches!(stored.receipt.outcome, Outcome::Refused { .. } | Outcome::StoreDenied)
    {
        return Err(unknown_receipt());
    }
    Ok(replay(&stored.receipt))
}

pub(super) fn original_custody_family(family: WorkloadFamily) -> bool {
    matches!(family, WorkloadFamily::CustodyWrite | WorkloadFamily::OriginalFamilyWrite)
}

impl Guard {
    pub(super) fn after(&self) -> bool {
        matches!(self, Self::CountAtMost { when: When::After, .. })
    }

    fn is_store_guard(&self) -> bool {
        matches!(self, Self::Unwritten { .. } | Self::RetainedStoreBasis { .. } | Self::StoreWriter { .. }
            | Self::SetStoreWriter { .. } | Self::HandoffStoreWriter { .. } | Self::ClaimStoreWriter { .. }
            | Self::StoreWriterGeneration { .. })
    }

    pub(super) fn evaluate(&self, rows: &dyn Rows, time: Timestamp, claims: &dyn ClaimVerifier) -> Result<bool> {
        match self {
            Self::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time),
            Self::Version { table, id, valid_at, expect } => {
                if let Version::Written(basis) = expect { validate_written_basis(rows.head(), *basis)?; }
                let row = rows.row(table, id, valid_at.unwrap_or(time))?;
                Ok(match expect {
                    Version::Absent => row.is_none(),
                    Version::Present => row.is_some(),
                    Version::Written(basis) => row.is_some_and(|version| version.written() == Some(*basis)),
                })
            }
            Self::CountAtMost { range, .. } => rows.count_at_most(range, time),
            Self::Unwritten { range, since } => {
                let store = rows.reads().store(rows.meta(), rows.head());
                store.require_store_closure_ready_at(std::slice::from_ref(range), *since)?;
                Ok(store.store_written_since(range, *since)?.is_none())
            }
            Self::RetainedStoreBasis { .. } | Self::StoreWriter { .. } | Self::SetStoreWriter { .. }
            | Self::HandoffStoreWriter { .. } | Self::ClaimStoreWriter { .. } | Self::StoreWriterGeneration { .. } =>
                Err(store_append_shape()),
        }
    }
}

fn validate_written_basis(head: Cut, basis: Basis) -> Result<()> {
    if basis.database_id() != head.basis.database_id() || basis.position() > head.basis.position() {
        return Err(Anomaly::incorrect("rtdb/written-basis", "The written basis is not an applied cut of this history"));
    }
    Ok(())
}

/// Nothing in the claim's footprint changed between its cut and `now`: no write, no erase, no
/// redeclaration, and no valid-time boundary crossed the reader's clock.
fn claim_unchanged(rows: &dyn Rows, claim: &ClaimEvidence, now: Timestamp) -> Result<bool> {
    let basis = claim.scope.basis;
    let cut = state::exact(rows.reads(), rows.head(), basis)?;
    let meta = rows.meta();
    if meta.custody_revocations().any(|(_, at)| at > basis) {
        return Ok(false);
    }
    let crossed = |at: Timestamp| cut.system_time < at && at <= now;
    let changed = |history: &[db_writer::Version]| history.iter().any(|version| {
        version.system_from > cut.system_time || crossed(version.valid.lower()) || crossed(version.valid.upper())
    });
    let redeclared = |table: &TableRef| meta.defined_at(table).is_some_and(|at| at > basis);
    let Some(regions) = claim.footprint.regions() else {
        if meta.changed_catalog().is_some_and(|at| at > basis) { return Ok(false); }
        for (table, _) in meta.tables(meta.head().basis) {
            if rows.reads().table_erased_after(table, cut.system_time)?
                || rows.entities(table)?.iter().any(|(_, history)| changed(history))
            {
                return Ok(false);
            }
        }
        return Ok(true);
    };
    for region in regions {
        let table = region.table();
        if redeclared(table) { return Ok(false); }
        if let ClaimRegion::Row { iid, .. } = region {
            if rows.reads().erased_after(table, *iid, cut.system_time)? { return Ok(false); }
            let history = state::current_generation(meta, table, rows.reads().history_iid(table, *iid)?);
            if changed(&history) { return Ok(false); }
            continue;
        }
        let range = match region {
            ClaimRegion::IndexRange { index, lower, upper, .. } => {
                let column = meta.table(table).and_then(|definition| definition.indexes.get(index))
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-index", "Claim names an unknown index"))?;
                // A table footprint covers changes to any component of a compound key.
                (!column.is_compound()).then(|| (column.column.clone(), lower.clone(), upper.clone()))
            }
            _ => None,
        };
        if rows.reads().table_erased_after(table, cut.system_time)? { return Ok(false); }
        for (_, history) in rows.entities(table)? {
            if let Some((column, lower, upper)) = &range
                && !history.iter().filter_map(|version| version.cells.as_ref())
                    .filter_map(|cells| cells.get(column).and_then(db_writer::index_key))
                    .any(|key| lower.as_deref().is_none_or(|lower| key >= lower) && upper.as_deref().is_none_or(|upper| key < upper))
            {
                continue;
            }
            if changed(&history) { return Ok(false); }
        }
    }
    Ok(true)
}

/// A retained hold's publication row as the scope sees it at the hold's basis and valid time.
fn scoped_publication(view: &View<'_>, command: &ScopedHoldCommand, labels: &LabelScope) -> Result<Option<StoredEvent>> {
    let ScopedHoldCommand::Retain(hold) = command else { return Ok(None); };
    let table = &hold.publication.table;
    let cut = view.exact(hold.basis)?;
    let Some(visibility) = view.meta().definition_at(table, cut.system_time)
        .filter(|definition| !definition.dropped).and_then(|definition| definition.visibility.clone()) else {
        return Ok(None);
    };
    let events = rtdb_index::store::StoreReads::point(view.reads, table, view.head.snapshot.iids(table).of(&hold.publication.id))?;
    Ok(hold.publication_version(events, cut.system_time, &visibility, labels).cloned())
}
