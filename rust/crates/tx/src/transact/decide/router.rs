//! Orders the place owner's router lifecycle rows through the ordinary transaction fold.

use prost::Message as _;
use rtdb_index::{activation_step, generation::{RouterGeneration, RouterGenerationId, RouterGenerationState}};
use rtdb_value::coord::Version;

use crate::{family::proto, typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit, calibrated_cells, decode_calibrated_in, decode_calibration, decode_generation, decode_model, generation_bounds, generation_cells, model_id, router_generations_table, router_models_table, router_namespace, router_row_id, training_cells, training_units}};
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
    if key.as_deref() != Some(tx.receipt.key.as_bytes()) || router_fingerprint(&tx.receipt.key).ok() != Some(tx.fingerprint)
        || tx.adapter_frame.is_some() || tx.admitted_at > tx.receipt.system_time
        || !tx.metadata.is_empty() || !matches!(tx.receipt.outcome, Outcome::Then)
    {
        return Err(invalid_record());
    }
    let [Effect::Put { table, valid, cells }, rest @ ..] = tx.effects.as_slice() else { return Err(invalid_record()); };
    // Only a taint that takes its model with it is an erase.
    if tx.receipt.erasure.is_some() != matches!(rest, [Effect::EraseVersions { .. }]) { return Err(invalid_record()); }
    if *valid != Interval::ALL { return Err(invalid_record()); }
    let written = Version(tx.receipt.basis.position());
    if *table == router_models_table() && rest.is_empty() {
        let id = model_id(cells)?;
        let model = decode_model(cells)?;
        let calibration = decode_calibration(cells, &model)?.ok_or_else(invalid_record)?;
        let _ = training_units(cells)?;
        let _ = decode_calibrated_in(cells)?;
        if id.staged_at >= calibration.activated_at() || calibration.activated_at() >= written {
            return Err(invalid_record());
        }
        return Ok(());
    }
    if *table != router_generations_table() { return Err(invalid_record()); }
    let generation = decode_generation(cells)?;
    match (generation.state(), rest) {
        (RouterGenerationState::Staged, [Effect::Put { table, valid, cells: model }])
            if generation.id().staged_at == written && *table == router_models_table() && *valid == Interval::ALL
                && cells.get("_id") == model.get("_id") && matches!(model.get("model"), Some(Value::Binary(_))) => {
            let _ = training_units(model)?;
            let decoded = decode_model(model)?;
            if decode_calibration(model, &decoded)?.is_some() { return Err(invalid_record()); }
        }
        (RouterGenerationState::Active { activated_at }, []) if activated_at == written => {}
        (RouterGenerationState::Tainted { tainted_at }, []) if tainted_at == written => {}
        (RouterGenerationState::Tainted { tainted_at }, [Effect::EraseVersions { table, id, versions, ends_visible, kept_counts, .. }])
            if tainted_at == written && *table == router_models_table() && *id == router_row_id(generation.id())?
                && !versions.is_empty() && versions.iter().all(|version| version.version < written.0) && *ends_visible && kept_counts.is_empty() => {}
        (RouterGenerationState::Retired { retired_at }, []) if retired_at == written => {}
        _ => return Err(invalid_record()),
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
    if request.basis != view.cut.basis {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The router plan's basis is no longer the writer's head"));
    }
    let at = frame.position;
    let erasures = view.head.snapshot().lineage_erasures();
    let generation = if let Some(id) = request.target() {
        let history = view.reads.history(&router_generations_table(), &router_row_id(id)?)?;
        let cells = db_writer::visible(&history, view.cut.system_time).and_then(|version| version.cells.as_ref())
            .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::NO_STAGED_INDEX, "The place has no such router generation"))?;
        Some(decode_generation(cells)?)
    } else { None };
    let (generation, training) = match &request.change {
        RouterChange::Stage { scope, training } => {
            rtdb_index::router::RouterModel::decode(&training.model)?;
            if view.head.snapshot().iter_segments(&scope.table).next().is_some() {
                return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The place's pre-stage rows must be flushed for the router backfill"));
            }
            if training.units.iter().any(|unit| erasures.closes(unit)) {
                return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The router model uses erased training units"));
            }
            (RouterGeneration::staged(scope.clone(), at), Some(training))
        }
        RouterChange::Activate { id, coverage } => {
            let table = router_models_table();
            let entity = router_row_id(id)?;
            let history = view.reads.history(&table, &entity)?;
            let model = db_writer::visible(&history, view.cut.system_time).and_then(|version| version.cells.as_ref())
                .ok_or_else(invalid_router_record)?;
            if training_units(model)?.any(|unit| erasures.closes(&unit)) {
                return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The router uses erased training units"));
            }
            let model_iid = view.reads.entity_iid(&table, &entity)?;
            let key = rtdb_index::section::SectionKey {
                table: id.scope.table.clone(),
                identity: rtdb_index::generation::router_section_identity(model_iid),
                generation: id.scope.table_generation,
            };
            if !view.head.unresident([&key.table]).is_empty()
                || !rtdb_fold_persisted::index::section_coverage(view.head.snapshot(), &key, view.cut.basis.position()).complete()
            {
                return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The learned router's backfill is incomplete"));
            }
            (generation.ok_or_else(invalid_router_record)?.activate(at, *coverage)?, None)
        }
        RouterChange::Taint { id } => {
            let generation = generation.ok_or_else(invalid_router_record)?;
            if matches!(generation.state(), RouterGenerationState::Tainted { .. }) {
                return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The router generation is already tainted"));
            }
            let effects = erase_models(view, &ErasedSamples::Model(id), at)?;
            if effects.is_empty() {
                return Err(Anomaly::from_code(rtdb_index::errors::NO_STAGED_INDEX, "The router generation has no model to erase"));
            }
            return append_router(view, vacant, key, effects, frame, now, Some(legal_erasure_bound));
        }
        RouterChange::Retire { id, erased_at } => {
            let history = view.reads.unmasked_router_models(&router_row_id(id)?, erasures)?;
            if db_writer::visible(&history, view.cut.system_time).is_some() {
                return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED, "The router model still has an admitted row"));
            }
            let generation = generation.ok_or_else(invalid_router_record)?;
            if generation.state() != (RouterGenerationState::Tainted { tainted_at: *erased_at }) {
                return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The erase does not name this router's taint"));
            }
            (generation.retire(at)?, None)
        }
    };
    let mut effects = vec![Effect::Put { table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(&generation)? }];
    if let Some(training) = training {
        effects.push(Effect::Put { table: router_models_table(), valid: Interval::ALL, cells: training_cells(generation.id(), training)? });
    }
    append_router(view, vacant, key, effects, frame, now, None)
}

pub(crate) fn decide_calibration<'v>(
    view: &View<'v>, request: &RouterCalibrationCommit, frame: Frame, now: Timestamp,
) -> Result<Decision<'v>> {
    let key = request.retry()?;
    let vacant = match retry_receipt(view, &key)? {
        Slot::Taken(receipt) => return Ok(Decision::Answer(receipt)),
        Slot::Vacant(vacant) => vacant,
    };
    if request.restored != view.meta().last_restore_marker() {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The database was restored after the calibration was measured"));
    }
    let active_at = request.calibration.activated_at();
    if request.basis.order(view.cut.basis).is_none_or(std::cmp::Ordering::is_gt)
        || active_at > request.basis.version()
    {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The calibration does not name a retained activation of this writer"));
    }
    let entity = router_row_id(&request.id)?;
    let generation_history = view.reads.history(&router_generations_table(), &entity)?;
    let generation = db_writer::visible(&generation_history, view.cut.system_time)
        .and_then(|row| row.cells.as_ref()).ok_or_else(invalid_router_record)?;
    if decode_generation(generation)?.state() != (RouterGenerationState::Active { activated_at: active_at }) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The router is no longer active at the measured generation"));
    }
    let table = router_models_table();
    let model_history = view.reads.history(&table, &entity)?;
    let row = db_writer::visible(&model_history, view.cut.system_time)
        .and_then(|row| row.cells.as_ref()).ok_or_else(invalid_router_record)?;
    let model = decode_model(row)?;
    // A calibration another owner measured, copied here with the model row by a handoff, only seeds this owner (SHARD-v2 R57
    // §3): this owner replaces it with its own measurement, and refuses only a second one of its own.
    let measured_in = view.cut.basis.database_id();
    if decode_calibration(row, &model)?.is_some() && decode_calibrated_in(row)?.is_none_or(|database| database == measured_in) {
        return Err(Anomaly::from_code(crate::errors::REQUIREMENT_FAILED, "The activation already has a committed calibration"));
    }
    let erasures = view.head.snapshot().lineage_erasures();
    if training_units(row)?.chain(request.units.iter().copied()).any(|unit| erasures.closes(&unit)) {
        return Err(Anomaly::from_code(rtdb_index::errors::INVALID_PROJECTION, "The calibration uses erased sample units"));
    }
    let cells = calibrated_cells(row, request, measured_in)?;
    append_router(view, vacant, key, vec![Effect::Put { table, valid: Interval::ALL, cells }], frame, now, None)
}

/// The record of a router change. One that takes a model is an erase and has `legal_erasure_bound`.
fn append_router<'v>(
    view: &View<'v>, vacant: Vacant<'v>, key: TxKey, effects: Vec<Effect>, frame: Frame, now: Timestamp,
    legal_erasure_bound: Option<std::time::Duration>,
) -> Result<Decision<'v>> {
    let time = frame.assigned_at(view.cut)?;
    let erasure = legal_erasure_bound.map(|bound| {
        crate::time_window::erase_stamp(time.time(), frame.witnessed_upper)?;
        crate::time_window::erase_by(time.time(), bound)
    }).transpose()?;
    let census_moment = frame.census_moment.ok_or_else(invalid_record)?;
    let fingerprint = router_fingerprint(&key.key)?;
    let canonical = proto::RequestKey { key: Some(key.key.as_bytes().to_vec()) }.encode_to_vec();
    let receipt = Receipt {
        key: key.key, basis: Basis::new(view.cut.basis.database_id(), frame.position.0), system_time: time.time(), outcome: Outcome::Then, replayed: false,
        erasure, adapter: None, reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    };
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint, receipt, metadata: Metadata::default(), effects, receipt_namespace: Some(router_namespace()),
        admitted_at: now, census_moment, request: Some(RecordedRequest::order([ADMISSION_DOMAIN, &canonical].concat(), None)),
        adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    };
    Ok(Decision::Append { tx, typed: None, author: super::author::Engine::writes(), time, vacant })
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

/// The rows of `effects` that an erase takes whole. A database without a router reads none of them.
pub(in crate::transact) fn erased_row_places(view: &View<'_>, effects: &[Effect]) -> Result<ErasedRowPlaces> {
    let mut rows = ErasedRowPlaces::default();
    if !has_models(view) { return Ok(rows); }
    for effect in effects {
        let (table, history) = match effect {
            Effect::Erase { table, id } => (table, view.reads.history(table, id)?),
            Effect::EraseIid { table, iid, .. } => (table, view.reads.history_iid(table, *iid)?),
            _ => continue,
        };
        let class = view.head.snapshot().placement(table);
        let places = rows.0.entry(table.clone()).or_default();
        let mut found = false;
        for cells in history.iter().filter_map(|version| version.cells.as_ref()) {
            match rtdb_fold_persisted::index::sql::put_place(table, class, cells) {
                Ok(place) => { places.known.insert(place); found = true; }
                Err(_) => places.unknown = true,
            }
        }
        places.unknown |= !found;
    }
    Ok(rows)
}

/// What an erase takes, as far as it can have trained a model.
pub(in crate::transact) enum ErasedSamples<'a> {
    /// The units that it closes.
    Units(&'a BTreeSet<[u8; 32]>),
    Rows(&'a ErasedRowPlaces),
    /// One model whose samples another database of the lineage erased.
    Model(&'a RouterGenerationId),
}

impl ErasedSamples<'_> {
    /// The ranges of the router tables that hold every model it can take.
    fn ranges(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        match self {
            Self::Units(units) if units.is_empty() => Ok(Vec::new()),
            Self::Units(_) => Ok(vec![Default::default()]),
            Self::Rows(rows) => rows.0.keys().map(generation_bounds).collect(),
            Self::Model(id) => Ok(vec![generation_bounds(&id.scope.table)?]),
        }
    }

    fn takes(&self, view: &View<'_>, model: &StructFields<Value>) -> Result<bool> {
        let id = model_id(model)?;
        let (closed, places) = match self {
            Self::Units(units) => (training_units(model)?.any(|unit| units.contains(&unit)), None),
            Self::Rows(rows) => (false, rows.0.get(&id.scope.table)),
            Self::Model(named) => return Ok(id == **named),
        };
        let standing = view.meta().table(&id.scope.table).is_some_and(|definition| {
            !definition.dropped && definition.generation == id.scope.table_generation
        });
        let here = places.is_some_and(|places| places.unknown || places.known.contains(&id.scope.place));
        Ok(activation_step::takes_model(closed, places.is_some(), standing, here))
    }
}

fn has_models(view: &View<'_>) -> bool {
    let table = router_models_table();
    view.head.snapshot().contains_table(&table) || view.head.catalog().tables().any(|known| *known == table)
}

/// Include each affected learned model in the same version-exact erase and taint its lifecycle row.
pub(in crate::transact) fn erase_models(view: &View<'_>, samples: &ErasedSamples<'_>, at: Version) -> Result<Vec<Effect>> {
    let ranges = samples.ranges()?;
    if ranges.is_empty() || !has_models(view) { return Ok(Vec::new()); }
    let table = router_models_table();
    let generations = router_generations_table();
    let erasures = view.head.snapshot().lineage_erasures();
    let mut effects = Vec::new();
    let mut missing = false;
    let mut rows = Vec::new();
    for (lo, hi) in &ranges {
        match view.reads.range(&table, lo, hi) {
            Err(error) if db_writer::needs_reads(&error) => missing = true,
            held => rows.extend(held?),
        }
    }
    for (_, events) in rows {
        let mut versions = Vec::new();
        let mut affected = None;
        for event in events {
            let rtdb_format::event::StoredOperation::Put(model) = &event.operation else { continue };
            let mark = rtdb_fold_core::erasure::EraseMark { time: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
            if erasures.slot(&table, event.iid, mark.time, mark.version, mark.ordinal).is_some() { continue; }
            versions.push(mark);
            if samples.takes(view, model)? {
                let id = model.get("_id").ok_or_else(invalid_router_record)?.entity_id()?;
                affected = Some((id, event.iid));
            }
        }
        let Some((id, iid)) = affected else { continue };
        let history = match view.reads.history(&generations, &id) {
            Err(error) if db_writer::needs_reads(&error) => { missing = true; continue; }
            history => history?,
        };
        let lifecycle = db_writer::visible(&history, view.cut.system_time).and_then(|row| row.cells.as_ref())
            .ok_or_else(invalid_router_record)?;
        let tainted = decode_generation(lifecycle)?.taint(at)?;
        effects.push(Effect::Put { table: generations.clone(), valid: Interval::ALL, cells: generation_cells(&tainted)? });
        effects.push(Effect::EraseVersions { table: table.clone(), id, iid, versions, ends_visible: true, kept_counts: Default::default() });
    }
    if missing { return Err(db_writer::need_reads()); }
    Ok(effects)
}

/// Checks that `effects` are what [`erase_models`] writes at `at`: each learned model by its versions, after the taint of its
/// lifecycle row. A follower reads no model, so it cannot tell which units trained one or whether one is missing.
pub(in crate::transact) fn check_erased_models<'e>(
    mut effects: impl Iterator<Item = &'e Effect>, at: Version, iid: impl Fn(&EntityId) -> rtdb_value::id::Iid,
) -> Result<()> {
    while let Some(lifecycle) = effects.next() {
        let (Effect::Put { table, valid, cells }, Some(Effect::EraseVersions { table: models, id, iid: model, versions, ends_visible, kept_counts })) =
            (lifecycle, effects.next()) else { return Err(invalid_record()) };
        let generation = decode_generation(cells)?;
        if *table != router_generations_table() || *valid != Interval::ALL || generation_cells(&generation)? != *cells
            || !matches!(generation.state(), RouterGenerationState::Tainted { tainted_at } if tainted_at <= at)
            || *models != router_models_table() || *id != router_row_id(generation.id())? || *model != iid(id)
            || versions.is_empty() || versions.iter().any(|version| version.version >= at.0) || !*ends_visible || !kept_counts.is_empty()
        {
            return Err(invalid_record());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::EraseMark;
    use rtdb_index::generation::{RouterGenerationId, RouterScope};
    use rtdb_value::id::Iid;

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
