//! Orders the place owner's router lifecycle rows through the ordinary transaction fold.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_step;

use prost::Message as _;
use rtdb_index::{activation_step, generation::{RouterGeneration, RouterGenerationId, RouterGenerationState}};
use rtdb_storage_encoding::coord::Version;

use rtdb_tx_contract::proto;
use crate::{
    typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit, calibrated_cells, router_namespace, training_cells},
};
use rtdb_fold_persisted::router_rows::{
    decode_calibrated_in, decode_calibration, decode_generation, decode_model, generation_bounds, generation_cells, model_id, router_row_id,
    training_units,
};
use rtdb_index::generation::{router_generations_table, router_models_table, router_models_table_ref};
use rtdb_index::router::invalid_record as invalid_router_record;

use super::*;

const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.router-generation.v1\0";

fn router_fingerprint(key: &RetryIdentity) -> Result<[u8; 32]> {
    let RetryIdentity::Perpetual(perpetual) = key else { return Err(invalid_record()); };
    perpetual.payload().try_into().map_err(|_| invalid_record())
}

pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let payload = tx.request.as_ref().and_then(|request| request.as_bytes().strip_prefix(ADMISSION_DOMAIN))
        .ok_or_else(invalid_record)?;
    let key = proto::RequestKey::decode(payload).map_err(|_| invalid_record())?.key;
    if !router_step::admitted(
        key.as_deref() == Some(tx.receipt.key.as_bytes()), router_fingerprint(&tx.receipt.key)? == tx.fingerprint,
        tx.adapter_frame.is_some(), tx.admitted_at.0, tx.receipt.system_time.0,
        !tx.metadata.is_empty(), matches!(tx.receipt.outcome, Outcome::Then),
    ) {
        return Err(invalid_record());
    }
    check_effects(tx)
}

fn check_effects(tx: &ResolvedTransact) -> Result<()> {
    let written = Version(tx.receipt.basis.position());
    // Only a taint that takes its model with it is an erase.
    if tx.receipt.erasure.is_some() { return check_taints(&tx.effects, written); }
    let [Effect::Put { table, valid, cells }, rest @ ..] = tx.effects.as_slice() else { return Err(invalid_record()); };
    if *valid != Interval::ALL { return Err(invalid_record()); }
    check_row(table, cells, rest, written)
}

fn check_row(table: &TableRef, cells: &StructFields<Value>, rest: &[Effect], written: Version) -> Result<()> {
    if *table == router_models_table() && rest.is_empty() { return check_calibration(cells, written); }
    if *table != router_generations_table() { return Err(invalid_record()); }
    check_generation(cells, rest, written)
}

fn check_calibration(cells: &StructFields<Value>, written: Version) -> Result<()> {
    let id = model_id(cells)?;
    let model = decode_model(cells)?;
    let calibration = decode_calibration(cells, &model)?.ok_or_else(invalid_record)?;
    require_decoded(training_units(cells))?;
    require_decoded(decode_calibrated_in(cells))?;
    if !router_step::calibration_order(id.staged_at.0, calibration.activated_at().0, written.0) {
        return Err(invalid_record());
    }
    Ok(())
}

/// Refuses a row with a field that does not decode, where its value decides nothing.
fn require_decoded<T>(field: Result<T>) -> Result<()> { field.map(drop) }

fn check_generation(cells: &StructFields<Value>, rest: &[Effect], written: Version) -> Result<()> {
    let generation = decode_generation(cells)?;
    match (generation.state(), rest) {
        (RouterGenerationState::Staged, [model]) => check_staged_model(&generation, cells, model, written),
        (RouterGenerationState::Active { activated_at: at }
            | RouterGenerationState::Tainted { tainted_at: at }
            | RouterGenerationState::Retired { retired_at: at }, []) if at == written => Ok(()),
        _ => Err(invalid_record()),
    }
}

fn check_staged_model(generation: &RouterGeneration, cells: &StructFields<Value>, model: &Effect, written: Version) -> Result<()> {
    let Effect::Put { table, valid, cells: model } = model else { return Err(invalid_record()) };
    if !router_step::stage_pair(generation.id().staged_at.0, written.0, *table == router_models_table(),
        *valid == Interval::ALL, cells.get("_id") == model.get("_id"), matches!(model.get("model"), Some(Value::Binary(_)))) {
        return Err(invalid_record());
    }
    check_training(model)
}

fn check_training(model: &StructFields<Value>) -> Result<()> {
    require_decoded(training_units(model))?;
    let decoded = decode_model(model)?;
    if decode_calibration(model, &decoded)?.is_some() { return Err(invalid_record()); }
    Ok(())
}

/// Checks the record at `written` that erases models: the taint of each lifecycle row and then its model by its versions, each
/// generation once and in order.
fn check_taints(effects: &[Effect], written: Version) -> Result<()> {
    let (pairs, tail) = effects.as_chunks::<2>();
    if !router_step::taint_batch(pairs.len(), tail.len()) { return Err(invalid_record()); }
    let mut last = None;
    for pair in pairs {
        let [lifecycle, model] = pair;
        let generation = check_pair(lifecycle, model, written, None)?;
        if !router_step::taint_follows(last.as_ref().map(|prior| prior < generation.id())) { return Err(invalid_record()); }
        last = Some(generation.id().clone());
    }
    Ok(())
}

pub(in crate::transact) fn retry_receipt<'v>(view: &View<'v>, key: &TxKey) -> Result<Slot<'v, Receipt>> {
    let stored = match view.receipt(key.namespace, &key.key)? {
        Slot::Taken(stored) => stored.body()?,
        Slot::Vacant(vacant) => return Ok(Slot::Vacant(vacant)),
    };
    let fingerprint = router_fingerprint(&key.key)?;
    // The key is the request's fingerprint, so a stored row under it with another fingerprint is corrupt, not a conflict.
    if !stored.compare(fingerprint) { return Err(invalid_record()); }
    Ok(Slot::Taken(stored.receipt.into_replay()))
}

pub(crate) fn decide_router<'v>(
    view: &View<'v>, request: &RouterCommit, frame: Frame, now: Timestamp, legal_erasure_bound: std::time::Duration,
) -> Result<Decision<'v>> {
    let key = request.retry()?;
    let vacant = match retry_receipt(view, &key)? {
        Slot::Taken(receipt) => return Ok(Decision::Answer(receipt)),
        Slot::Vacant(vacant) => vacant,
    };
    let generation = target_generation(view, request)?;
    let effects = change_effects(view, &request.change, generation, frame.position)?;
    let erases = match &request.change {
        RouterChange::Taint { erase_by, .. } => Some((legal_erasure_bound, *erase_by)),
        RouterChange::Stage { .. } | RouterChange::Activate { .. } | RouterChange::Retire { .. } => None,
    };
    append_router(view, vacant, key, effects, frame, now, erases)
}

/// The lifecycle row that a change leaves at `at`, with the model that it stages or erases.
fn change_effects(view: &View<'_>, change: &RouterChange, generation: Option<RouterGeneration>, at: Version) -> Result<Vec<Effect>> {
    match change {
        RouterChange::Stage { scope, training } => {
            check_stage(view, scope, training)?;
            generation_effects(&RouterGeneration::staged(scope.clone(), at), Some(training))
        }
        RouterChange::Activate { id, coverage } => {
            check_activation(view, id)?;
            generation_effects(&generation.ok_or_else(invalid_router_record)?.activate(at, *coverage)?, None)
        }
        RouterChange::Taint { ids, .. } => taint_effects(view, ids, at),
        RouterChange::Retire { id, erased_at } =>
            generation_effects(&check_retirement(view, id, *erased_at, generation)?.retire(at)?, None),
    }
}

fn taint_effects(view: &View<'_>, ids: &BTreeSet<RouterGenerationId>, at: Version) -> Result<Vec<Effect>> {
    let effects = erase_models(view, &ErasedSamples::Models(ids), at)?;
    if effects.is_empty() {
        return Err(Anomaly::from_code(rtdb_index::errors::NO_STAGED_INDEX, "No named router generation has a model to erase"));
    }
    Ok(effects)
}

fn target_generation(view: &View<'_>, request: &RouterCommit) -> Result<Option<RouterGeneration>> {
    // An erase of models reads all that it takes here, so writes since its plan do not make it wrong.
    if !router_step::plan_current(matches!(request.change, RouterChange::Taint { .. }), request.basis == view.cut.basis) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The router plan's basis is no longer the writer's head"));
    }
    request.target().map(|id| {
        let history = view.reads.history(&router_generations_table(), &router_row_id(id)?)?;
        let cells = db_writer::visible(&history, view.cut.system_time).and_then(|version| version.cells.as_ref())
            .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::NO_STAGED_INDEX, "The place has no such router generation"))?;
        decode_generation(cells)
    }).transpose()
}

fn generation_effects(generation: &RouterGeneration, training: Option<&crate::typed::routers::RouterTraining>) -> Result<Vec<Effect>> {
    let mut effects = vec![Effect::Put { table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(generation)? }];
    if let Some(training) = training {
        effects.push(Effect::Put { table: router_models_table(), valid: Interval::ALL, cells: training_cells(generation.id(), training)? });
    }
    Ok(effects)
}

fn check_stage(view: &View<'_>, scope: &rtdb_index::generation::RouterScope, training: &crate::typed::routers::RouterTraining) -> Result<()> {
    rtdb_index::router::RouterModel::decode(&training.model)?;
    if view.head.snapshot().iter_segments(&scope.table).next().is_some() {
        return Err(Anomaly::from_code(rtdb_domain::errors::STAGED_INDEX_UNCOVERED, "The place's pre-stage rows must be flushed for the router backfill"));
    }
    if view.head.snapshot().closes_one(training.units.iter().copied())? {
        return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The router model uses erased training units"));
    }
    Ok(())
}

fn check_activation(view: &View<'_>, id: &RouterGenerationId) -> Result<()> {
    let table = router_models_table();
    let entity = router_row_id(id)?;
    let history = view.reads.history(&table, &entity)?;
    let model = db_writer::visible(&history, view.cut.system_time).and_then(|version| version.cells.as_ref())
        .ok_or_else(invalid_router_record)?;
    if view.head.snapshot().closes_one(training_units(model)?)? {
        return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The router uses erased training units"));
    }
    if !is_backfilled(view, id, view.reads.entity_iid(&table, &entity)?) {
        return Err(Anomaly::from_code(rtdb_domain::errors::STAGED_INDEX_UNCOVERED, "The learned router's backfill is incomplete"));
    }
    Ok(())
}

/// Whether the section of a model covers every row of its table up to the cut.
fn is_backfilled(view: &View<'_>, id: &RouterGenerationId, model: rtdb_storage_encoding::id::Iid) -> bool {
    let key = rtdb_index::section::SectionKey {
        table: id.scope.table.clone(),
        identity: rtdb_index::generation::router_section_identity(model),
        generation: id.scope.table_generation,
    };
    let resident = view.head.unresident([&key.table]).is_empty();
    let complete = resident && rtdb_fold_persisted::index::section_coverage(view.head.snapshot(), &key, view.cut.basis.position()).complete();
    router_step::backfilled(resident, complete)
}

fn check_retirement(view: &View<'_>, id: &RouterGenerationId, erased_at: Version, generation: Option<RouterGeneration>) -> Result<RouterGeneration> {
    let history = view.reads.unmasked_router_models(&router_row_id(id)?, view.head.snapshot().lineage_erasures())?;
    if db_writer::visible(&history, view.cut.system_time).is_some() {
        return Err(Anomaly::from_code(rtdb_domain::errors::STAGED_INDEX_UNCOVERED, "The router model still has an admitted row"));
    }
    let generation = generation.ok_or_else(invalid_router_record)?;
    if generation.state() != (RouterGenerationState::Tainted { tainted_at: erased_at }) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The erase does not name this router's taint"));
    }
    Ok(generation)
}

pub(crate) fn decide_calibration<'v>(
    view: &View<'v>, request: &RouterCalibrationCommit, frame: Frame, now: Timestamp,
) -> Result<Decision<'v>> {
    let key = request.retry()?;
    let vacant = match retry_receipt(view, &key)? {
        Slot::Taken(receipt) => return Ok(Decision::Answer(receipt)),
        Slot::Vacant(vacant) => vacant,
    };
    let entity = check_measurement(view, request)?;
    let cells = calibration_cells(view, request, &entity)?;
    append_router(view, vacant, key, vec![Effect::Put { table: router_models_table(), valid: Interval::ALL, cells }], frame, now, None)
}

fn check_measurement(view: &View<'_>, request: &RouterCalibrationCommit) -> Result<EntityId> {
    if request.restored != view.meta().last_restore_marker() {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The database was restored after the calibration was measured"));
    }
    let active_at = request.calibration.activated_at();
    if !router_step::measurement_retained(
        request.basis.order(view.cut.basis).is_some_and(|order| !order.is_gt()), active_at.0, request.basis.version().0,
    )
    {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The calibration does not name a retained activation of this writer"));
    }
    let entity = router_row_id(&request.id)?;
    require_active(view, &entity, active_at)?;
    Ok(entity)
}

fn require_active(view: &View<'_>, entity: &EntityId, active_at: Version) -> Result<()> {
    let history = view.reads.history(&router_generations_table(), entity)?;
    let generation = db_writer::visible(&history, view.cut.system_time)
        .and_then(|row| row.cells.as_ref()).ok_or_else(invalid_router_record)?;
    if decode_generation(generation)?.state() != (RouterGenerationState::Active { activated_at: active_at }) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The router is no longer active at the measured generation"));
    }
    Ok(())
}

fn calibration_cells(view: &View<'_>, request: &RouterCalibrationCommit, entity: &EntityId) -> Result<StructFields<Value>> {
    let table = router_models_table();
    let model_history = view.reads.history(&table, entity)?;
    let row = db_writer::visible(&model_history, view.cut.system_time)
        .and_then(|row| row.cells.as_ref()).ok_or_else(invalid_router_record)?;
    let model = decode_model(row)?;
    // A calibration another owner measured, copied here with the model row by a handoff, only seeds this owner (SHARD-v2 R57
    // §3): this owner replaces it with its own measurement, and refuses only a second one of its own.
    let measured_in = view.cut.basis.database_id();
    if decode_calibration(row, &model)?.is_some() && router_step::already_local(decode_calibrated_in(row)?.map(|database| database == measured_in)) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The activation already has a committed calibration"));
    }
    if view.head.snapshot().closes_one(training_units(row)?.chain(request.units.iter().copied()))? {
        return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The calibration uses erased sample units"));
    }
    calibrated_cells(row, request, measured_in)
}

/// The record of a router change. One that takes a model is an erase: `erases` has the legal bound, and the deadline of an
/// erase that waits for it, which it keeps where it still can.
fn append_router<'v>(
    view: &View<'v>, vacant: Vacant<'v>, key: TxKey, effects: Vec<Effect>, frame: Frame, now: Timestamp,
    erases: Option<(std::time::Duration, Option<Timestamp>)>,
) -> Result<Decision<'v>> {
    let time = frame.assigned_at(view.cut)?;
    let erasure = erases.map(|(bound, waiting)| {
        crate::time_window::erase_stamp(time.time(), frame.witnessed_upper)?;
        let erase_by = crate::time_window::erase_by(time.time(), bound)?;
        Ok::<_, Anomaly>(Timestamp(router_step::erase_deadline(time.time().0, erase_by.0, waiting.map(|at| at.0))))
    }).transpose()?;
    let census_moment = frame.census_moment.ok_or_else(invalid_record)?;
    let fingerprint = router_fingerprint(&key.key)?;
    let canonical = proto::RequestKey { key: Some(key.key.as_bytes().to_vec()) }.encode_to_vec();
    let receipt = Receipt {
        key: key.key, basis: Basis::new(view.cut.basis.database_id(), frame.position.0), system_time: time.time(), outcome: Outcome::Then, replayed: false,
        erasure, adapter: None, reservation_guard: None, decision: None, 
    };
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), dated_units: Vec::new(),
        fingerprint, receipt, metadata: Metadata::default(), effects, receipt_namespace: Some(router_namespace()),
        admitted_at: now, census_moment, request: Some(RecordedRequest::order([ADMISSION_DOMAIN, &canonical].concat())),
        adapter_frame: None, opened: Default::default(), appended: None,
    };
    Ok(Decision::Append { tx: Box::new(tx), typed: None, author: super::author::Engine::writes(), time, vacant })
}

/// The rows that an erase names by their id, with the places where they stood. A learned model does not say which rows trained
/// it, so such an erase takes the model of each of these places.
#[derive(Default)]
pub(in crate::transact) struct ErasedRowPlaces(BTreeMap<TableRef, ErasedPlaces>);

#[derive(Default)]
struct ErasedPlaces {
    known: BTreeSet<Vec<u8>>,
    /// A row whose every version is gone, or whose place cannot be read. It may have stood anywhere.
    unknown: bool,
}

impl ErasedPlaces {
    /// Adds the place of one version, and answers whether it could be read.
    fn add(&mut self, place: Result<Vec<u8>>) -> bool {
        let Ok(place) = place else {
            self.unknown = true;
            return false;
        };
        self.known.insert(place);
        true
    }

    fn include(&self, place: &[u8]) -> bool { router_step::includes_place(self.unknown, self.known.contains(place)) }
}

/// The rows of `effects` that an erase takes whole. A database without a router reads none of them.
pub(in crate::transact) fn erased_row_places(view: &View<'_>, effects: &[Effect]) -> Result<ErasedRowPlaces> {
    let mut rows = ErasedRowPlaces::default();
    if !has_models(view) { return Ok(rows); }
    for effect in effects {
        let Some((table, iid)) = erased_row(view, effect)? else { continue };
        collect_places(view, table, iid, rows.0.entry(table.clone()).or_default())?;
    }
    Ok(rows)
}

/// The row that an effect erases whole.
fn erased_row<'e>(view: &View<'_>, effect: &'e Effect) -> Result<Option<(&'e TableRef, rtdb_storage_encoding::id::Iid)>> {
    match effect {
        Effect::Erase { table, id } => Ok(Some((table, view.reads.entity_iid(table, id)?))),
        Effect::EraseIid { table, iid, .. } => Ok(Some((table, *iid))),
        _ => Ok(None),
    }
}

fn collect_places(view: &View<'_>, table: &TableRef, iid: rtdb_storage_encoding::id::Iid, places: &mut ErasedPlaces) -> Result<()> {
    let shown = view.reads.shown(&db_writer::shown_read(view.meta(), view.head.snapshot(), table, iid))?;
    let class = view.head.snapshot().placement(table);
    let mut found = false;
    for event in &shown.versions {
        let rtdb_format::event::StoredOperation::Put(cells) = &event.operation else { continue };
        found |= places.add(rtdb_fold_persisted::index::sql::put_place(table, class, cells));
    }
    places.unknown = router_step::unknown_place(places.unknown, found, !shown.lacks.is_empty());
    Ok(())
}

/// What an erase takes, as far as it can have trained a model.
pub(in crate::transact) enum ErasedSamples<'a> {
    /// The units that it closes.
    Units(&'a BTreeSet<[u8; 32]>),
    Rows(&'a ErasedRowPlaces),
    /// Models that can hold a row which another database of the lineage erased, or which the history no longer keeps.
    Models(&'a BTreeSet<RouterGenerationId>),
}

impl ErasedSamples<'_> {
    /// Every version of each model that it can take. A named model is read alone.
    fn candidates<'v>(&self, view: &'v View<'_>) -> Result<Vec<&'v [rtdb_format::event::StoredEvent]>> {
        let table = router_models_table();
        if let Self::Models(ids) = self {
            return found(ids.iter().map(|id| {
                view.reads.point(&table, view.reads.entity_iid(&table, &router_row_id(id)?)?)
            }));
        }
        let ranges = self.ranges()?;
        let held = found(ranges.iter().map(|(lo, hi)| view.reads.range(&table, lo, hi)))?;
        Ok(held.into_iter().flatten().map(|(_, events)| events.as_slice()).collect())
    }

    /// The bounds of the model rows that the erase can take. Units can train a model of any place, and none train no model.
    fn ranges(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        match self {
            Self::Units(units) if units.is_empty() => Ok(Vec::new()),
            Self::Units(_) => Ok(vec![Default::default()]),
            Self::Rows(rows) => rows.0.keys().map(generation_bounds).collect(),
            Self::Models(_) => Ok(Vec::new()),
        }
    }

    fn takes(&self, view: &View<'_>, model: &StructFields<Value>) -> Result<bool> {
        let id = model_id(model)?;
        let (closed, places) = match self {
            Self::Units(units) => (training_units(model)?.any(|unit| units.contains(&unit)), None),
            Self::Rows(rows) => (false, rows.0.get(&id.scope.table)),
            Self::Models(ids) => return Ok(ids.contains(&id)),
        };
        let here = places.is_some_and(|places| places.include(&id.scope.place));
        Ok(activation_step::takes_model(closed, places.is_some(), table_stands(view, &id), here))
    }
}

/// What `reads` hold. Each of them is asked, so that one more round of reads supplies all that is missing.
fn found<T>(reads: impl Iterator<Item = Result<T>>) -> Result<Vec<T>> {
    let mut held = Vec::new();
    let mut missing = false;
    for read in reads {
        match read {
            Err(error) if db_writer::needs_reads(&error) => missing = true,
            read => held.push(read?),
        }
    }
    if missing { Err(db_writer::need_reads()) } else { Ok(held) }
}

fn has_models(view: &View<'_>) -> bool {
    let table = router_models_table_ref();
    view.head.snapshot().contains_table(table) || view.head.catalog().contains_table(table)
}

/// Include each affected learned model in the same version-exact erase and taint its lifecycle row.
pub(in crate::transact) fn erase_models(view: &View<'_>, samples: &ErasedSamples<'_>, at: Version) -> Result<Vec<Effect>> {
    if !has_models(view) { return Ok(Vec::new()); }
    let mut effects = Vec::new();
    let mut missing = false;
    for events in samples.candidates(view)? {
        let Some(affected) = affected_model(view, samples, events)? else { continue };
        missing |= !append_erased(view, samples, affected, at, &mut effects)?;
    }
    if missing { Err(db_writer::need_reads()) } else { Ok(effects) }
}

/// Taints and erases one affected model, or answers false where its lifecycle row is still to be read.
fn append_erased(
    view: &View<'_>, samples: &ErasedSamples<'_>, affected: AffectedModel, at: Version, effects: &mut Vec<Effect>,
) -> Result<bool> {
    let history = match view.reads.history(&router_generations_table(), &affected.0) {
        Err(error) if db_writer::needs_reads(&error) => return Ok(false),
        history => history?,
    };
    let lifecycle = db_writer::visible(&history, view.cut.system_time).and_then(|row| row.cells.as_ref())
        .ok_or_else(invalid_router_record)?;
    append_taint(samples, lifecycle, affected, at, effects)?;
    Ok(true)
}

/// Whether the table that a model was trained for still stands in its generation.
fn table_stands(view: &View<'_>, id: &RouterGenerationId) -> bool {
    view.meta().table(&id.scope.table).is_some_and(|definition| {
        router_step::standing_table(definition.dropped, definition.generation == id.scope.table_generation)
    })
}

fn append_taint(
    samples: &ErasedSamples<'_>, lifecycle: &StructFields<Value>, affected: AffectedModel, at: Version, effects: &mut Vec<Effect>,
) -> Result<()> {
    let (id, iid, versions) = affected;
    let generation = decode_generation(lifecycle)?;
    if router_step::skip_taint(matches!(samples, ErasedSamples::Models(_)), matches!(generation.state(), RouterGenerationState::Tainted { .. })) { return Ok(()); }
    let tainted = generation.taint(at)?;
    effects.push(Effect::Put { table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(&tainted)? });
    effects.push(Effect::EraseVersions { table: router_models_table(), id, iid, versions, ends_visible: true, kept_counts: Default::default() });
    Ok(())
}

type AffectedModel = (EntityId, rtdb_storage_encoding::id::Iid, Vec<rtdb_fold_core::erasure::EraseMark>);

fn affected_model(
    view: &View<'_>, samples: &ErasedSamples<'_>, events: &[rtdb_format::event::StoredEvent],
) -> Result<Option<AffectedModel>> {
    let mut versions = Vec::new();
    let mut affected = None;
    for event in events {
        let Some((model, mark)) = standing_model(view, event) else { continue };
        versions.push(mark);
        if samples.takes(view, model)? {
            let id = model.get("_id").ok_or_else(invalid_router_record)?.entity_id()?;
            affected = Some((id, event.iid));
        }
    }
    Ok(affected.map(|(id, iid)| (id, iid, versions)))
}

/// The cells and the mark of a put that no erase of the lineage names.
fn standing_model<'e>(
    view: &View<'_>, event: &'e rtdb_format::event::StoredEvent,
) -> Option<(&'e StructFields<Value>, rtdb_fold_core::erasure::EraseMark)> {
    let rtdb_format::event::StoredOperation::Put(model) = &event.operation else { return None };
    let mark = rtdb_fold_core::erasure::EraseMark { time: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
    let slot = view.head.snapshot().lineage_erasures().slot(&router_models_table(), event.iid, mark.time, mark.version, mark.ordinal);
    if slot.is_some() { None } else { Some((model, mark)) }
}

/// Checks that `effects` are what [`erase_models`] writes at `at`: each learned model by its versions, after the taint of its
/// lifecycle row. A follower reads no model, so it cannot tell which units trained one or whether one is missing.
pub(in crate::transact) fn check_erased_models<'e>(
    mut effects: impl Iterator<Item = &'e Effect>, at: Version, iid: impl Fn(&EntityId) -> rtdb_storage_encoding::id::Iid,
) -> Result<()> {
    while let Some(lifecycle) = effects.next() {
        let model = effects.next().ok_or_else(invalid_record)?;
        check_pair(lifecycle, model, at, Some(&iid))?;
    }
    Ok(())
}

fn check_pair(
    lifecycle: &Effect, model: &Effect, at: Version, resolve: Option<&dyn Fn(&EntityId) -> rtdb_storage_encoding::id::Iid>,
) -> Result<RouterGeneration> {
    let Effect::Put { table, valid, cells } = lifecycle else { return Err(invalid_record()) };
    let Effect::EraseVersions { table: models, id, iid, versions, ends_visible, kept_counts } = model
        else { return Err(invalid_record()) };
    let generation = decode_generation(cells)?;
    check_lifecycle(&generation, cells, *table == router_generations_table(), *valid == Interval::ALL, at, resolve.is_none())?;
    let own_row = resolve.map(|resolve| *iid == resolve(id));
    if !router_step::names_own_model(*models == router_models_table(), *id == router_row_id(generation.id())?, own_row) { return Err(invalid_record()); }
    check_versions(versions, *ends_visible, !kept_counts.is_empty(), at)?;
    Ok(generation)
}

fn check_lifecycle(
    generation: &RouterGeneration, cells: &StructFields<Value>, table: bool, whole: bool, at: Version, exact: bool,
) -> Result<()> {
    if !router_step::lifecycle_row(table, whole) || !reads_back(generation, cells, exact)? { return Err(invalid_record()); }
    let RouterGenerationState::Tainted { tainted_at } = generation.state() else { return Err(invalid_record()) };
    if !router_step::taint_time(tainted_at.0, at.0, exact) { return Err(invalid_record()); }
    Ok(())
}

/// An erase of another lineage has to carry the cells that its generation is written as.
fn reads_back(generation: &RouterGeneration, cells: &StructFields<Value>, exact: bool) -> Result<bool> {
    Ok(exact || generation_cells(generation)? == *cells)
}

fn check_versions(versions: &[rtdb_fold_core::erasure::EraseMark], ends: bool, kept: bool, at: Version) -> Result<()> {
    if !router_step::erase_shape(versions.len(), ends, kept) || versions.iter().any(|mark| !router_step::older(mark.version, at.0)) {
        return Err(invalid_record());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::EraseMark;
    use rtdb_index::generation::{RouterGenerationId, RouterScope};
    use rtdb_storage_encoding::id::Iid;

    use super::*;

    #[test]
    fn a_replayed_erase_takes_only_whole_pairs_of_a_taint_and_its_model() -> Result<()> {
        let scope = RouterScope { table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 0, place: b"alpha".to_vec() };
        let pair = |staged: u64, tainted: u64| -> Result<[Effect; 2]> {
            let generation = RouterGeneration::staged(scope.clone(), Version(staged)).taint(Version(tainted))?;
            let id = router_row_id(&RouterGenerationId { scope: scope.clone(), staged_at: Version(staged) })?;
            Ok([
                Effect::Put { table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(&generation)? },
                Effect::EraseVersions {
                    table: router_models_table(), id, iid: Iid([3; 16]),
                    versions: vec![EraseMark { time: Timestamp(staged as i64), version: staged, ordinal: 0 }],
                    ends_visible: true, kept_counts: Default::default(),
                },
            ])
        };
        let check = |effects: &[Effect]| check_erased_models(effects.iter(), Version(9), |_| Iid([3; 16]));
        let [taint, model] = pair(4, 9)?;
        let strict = |effects: &[Effect]| check_taints(effects, Version(9));
        strict(&[pair(2, 9)?, pair(4, 9)?].concat())?;
        assert!(strict(&[]).is_err());
        assert!(strict(&[taint.clone(), model.clone(), taint.clone()]).is_err());
        assert!(strict(&[pair(4, 9)?, pair(4, 9)?].concat()).is_err());
        assert!(strict(&[pair(4, 9)?, pair(2, 9)?].concat()).is_err());
        assert!(strict(&pair(4, 8)?).is_err());
        check(&pair(4, 8)?)?;
        check(&[])?;
        check(&[taint.clone(), model.clone()])?;
        check(&[pair(2, 9)?, pair(4, 9)?].concat())?;
        let [_, other] = pair(5, 9)?;
        let [late, _] = pair(4, 10)?;
        for (effects, why) in [
            (vec![taint.clone()], "a taint without its model"), (vec![model.clone()], "a model without its taint"),
            (vec![model.clone(), taint.clone()], "the wrong order"), (vec![taint.clone(), other], "the model of another generation"),
            (vec![late, model.clone()], "a taint from after the record"), (vec![taint.clone(), taint.clone()], "a second taint"),
        ] {
            assert!(check(&effects).is_err(), "{why}");
        }
        assert!(check_erased_models([taint, model].iter(), Version(9), |_| Iid([4; 16])).is_err(), "the row of another lineage");
        Ok(())
    }
}
