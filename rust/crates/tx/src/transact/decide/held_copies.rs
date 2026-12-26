//! The records that write held copies ahead of their erase, and those that take them away where the erase never came
//! (`spec/erasure.allium` `HeldCopiesGoAhead`, `UnfinishedCopiesAreRemoved`): the writer's own decisions. The head's register
//! says which one may come next, so a record that does not follow the ones before it folds nowhere.

#[path = "held_copies_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_copies_step;

use rtdb_fold_persisted::history::held_copies_step::{HeldCopies as Preparation, HeldCopiesStep};
use rtdb_typed::{erase::ErasedUnits as _, model::{Row, legal_hold_definition}, submit::Write};
use rtdb_value::{retry_identity::same_slot, unit_digest::{UnitDigest, is_held_unit}};

use crate::{record_effect::held_tables, request::{HeldCopies, HeldCopiesWork, held_copies_admission, retry_held_copies}};
use super::super::adapter_resolve::{all_read, erasure::removal_ops, lower};
use super::{*, author::Engine, resolve::resolve_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
use order::{may_remove, may_write};
use held_copies_step as admission;

/// The canonical request of such a record is this tag, then its `rtdb.tx.HeldCopiesAdmission` message. 0xff names wire type
/// 7, which no protobuf key takes, so no client's canonical request begins with it.
const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.held-copies.v1\0";

fn canonical(member: [u8; 16], unit: [u8; 32], part: u64, removes: bool, dependency: Option<u64>) -> RecordedRequest {
    RecordedRequest::order([ADMISSION_DOMAIN, &held_copies_admission(member, unit, part, removes)].concat(), dependency)
}

/// The checks a follower makes of such a record: its request names the preparation and the database whose record it is, its
/// step counts the copies it puts, each of which carries the preparation's unit, and it changes `sys.held` alone.
pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let request = tx.request.as_ref().ok_or_else(invalid_record)?;
    let mut steps = tx.effects.iter().filter_map(|effect| match effect {
        Effect::HeldCopies { unit, step } => Some((*unit, *step)),
        _ => None,
    });
    let (unit, step) = admission::single_step(steps.next(), steps.next().is_some()).ok_or_else(invalid_record)?;
    let member = tx.receipt.basis.database_id();
    let recorded = request.payload()?.strip_prefix(ADMISSION_DOMAIN).ok_or_else(invalid_record)?;
    let recorded = <crate::family::proto::HeldCopiesAdmission as prost::Message>::decode(recorded).map_err(|_| invalid_record())?;
    let part = recorded.part.ok_or_else(invalid_record)?;
    let removes = check_step(&tx.effects, unit, step, part)?;
    let (key, fingerprint) = retry_held_copies(member, unit, part, removes);
    let canonical = canonical(member, unit, part, removes, request.custody_edep()?);
    let slot = same_slot(key.key.as_bytes(), key.namespace, tx.receipt.key.as_bytes(), tx.receipt_namespace);
    if !admission::same_order(request == &canonical, slot, tx.fingerprint == fingerprint) {
        return Err(invalid_record());
    }
    check_receipt(tx)
}

fn check_receipt(tx: &ResolvedTransact) -> Result<()> {
    let matches = admission::receipt_matches(
        matches!(tx.receipt.outcome, Outcome::Then), tx.receipt.erasure.is_some(),
        tx.effects.iter().any(Effect::records_erasure), tx.adapter_frame.is_some(),
    );
    if !matches || !admission::in_time(tx.admitted_at.0, tx.receipt.system_time.0) {
        return Err(invalid_record());
    }
    if !admission::clean_metadata(
        tx.metadata.has_non_staging_edits(), tx.metadata.generation_floors().is_some(), tx.staging_settlement().is_some(),
    ) {
        return Err(invalid_record());
    }
    Ok(())
}

fn check_step(effects: &[Effect], unit: [u8; 32], step: HeldCopiesStep, part: u64) -> Result<bool> {
    match step {
        HeldCopiesStep::Written { copies } => {
            if !admission::copies_match(count_puts(effects, unit)?, copies) { return Err(invalid_record()); }
            Ok(false)
        }
        HeldCopiesStep::Removed { part: removal, .. } => {
            if !admission::removal_matches(removal, part, only_held(effects)) { return Err(invalid_record()); }
            Ok(true)
        }
        HeldCopiesStep::Finished { .. } => Err(invalid_record()),
    }
}

fn count_puts(effects: &[Effect], unit: [u8; 32]) -> Result<u64> {
    let held = legal_hold_definition().table.table_ref();
    let stored = held_tables();
    let mut put = 0;
    for effect in effects {
        let input = match effect {
            Effect::Put { table, cells, .. } if *table == held => {
                let units = crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS));
                let marked = units.iter().any(|carried| UnitDigest::of(carried).0 == unit);
                admission::CopyEffect::Held { marked }
            }
            Effect::Put { table, .. } => admission::CopyEffect::Auxiliary { stored: stored.contains(table) },
            _ => admission::CopyEffect::Other {
                tally: effect.is_tally(), preparation: matches!(effect, Effect::HeldCopies { .. }),
            },
        };
        put = admission::count_effect(put, input).ok_or_else(invalid_record)?;
    }
    Ok(put)
}

fn only_held(effects: &[Effect]) -> bool {
    let held = legal_hold_definition().table.table_ref();
    let stored = held_tables();
    effects.iter().all(|effect| match effect.written_table() {
        Some(table) => admission::removal_write(stored.contains(table), matches!(effect, Effect::Put { table, .. } if *table == held)),
        None => admission::bookkeeping(effect.is_tally(), matches!(effect, Effect::HeldCopies { .. })),
    })
}

pub(crate) fn decide_held_copies<'v>(
    view: &View<'v>, record: &HeldCopies, frame: Frame, now: Timestamp, legal_erasure_bound: std::time::Duration,
) -> Result<Decision<'v>> {
    let vacant = match retry_receipt(view, record)? {
        Slot::Taken(receipt) => return Ok(Decision::Answer(receipt)),
        Slot::Vacant(vacant) => vacant,
    };
    let (key, fingerprint) = record.retry();
    let position = frame.position.0;
    let time = frame.assigned_at(view.cut)?;
    crate::time_window::erase_stamp(time.time(), frame.witnessed_upper)?;
    let census_moment = frame.census_moment.ok_or_else(invalid_record)?;
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: time.time() };
    let mut candidate = Candidate::new(view, cut, None)?;
    let (step, dependency) = apply_work(view, record, cut, &mut candidate)?;
    let Decided { mut metadata, mut effects, author } = candidate.into_decided();
    effects.push(Effect::HeldCopies { unit: record.unit, step });
    metadata.set_custody_edep(dependency, &effects);
    let erasure = effects.iter().any(Effect::records_erasure)
        .then(|| crate::time_window::erase_by(cut.system_time, legal_erasure_bound)).transpose()?;
    let receipt = Receipt {
        key: key.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome: Outcome::Then, replayed: false,
        erasure, adapter: None, reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
    };
    let tx = ResolvedTransact {
        receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(),
        fingerprint, receipt, metadata, effects, receipt_namespace: key.namespace, admitted_at: now, census_moment,
        request: Some(canonical(record.member, record.unit, record.part, record.removes(), dependency)),
        adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
    };
    Ok(Decision::Append { tx, typed: None, author, time, vacant })
}

fn apply_work(
    view: &View<'_>, record: &HeldCopies, cut: Cut, candidate: &mut Candidate<'_>,
) -> Result<(HeldCopiesStep, Option<u64>)> {
    let open = view.meta().open_held_copies();
    let (state, is_of_unit) = (open.map(|open| open.state), open.is_some_and(|open| open.unit == record.unit));
    Ok(match &record.work {
        HeldCopiesWork::Write { copies, custody_edep } => {
            let writes = checked_writes(candidate, record, copies, state, is_of_unit)?;
            let written = writes.len() as u64;
            let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
            let ops = lower(&writes, &Default::default(), cut.basis.position(), cut.system_time, &placed)?;
            candidate.execute_adapter(ops, Engine::writes())?;
            (HeldCopiesStep::Written { copies: written }, *custody_edep)
        }
        HeldCopiesWork::Remove { budget } => {
            if !may_remove(state, is_of_unit, record.part) { return Err(invalid_record()); }
            let (ops, more) = removal_ops(view, &record.unit, cut, *budget)?;
            candidate.execute_adapter(ops, Engine::writes())?;
            (HeldCopiesStep::Removed { part: record.part, more }, None)
        }
    })
}

fn checked_writes(
    candidate: &Candidate<'_>, record: &HeldCopies, copies: &[Row], state: Option<Preparation>, is_of_unit: bool,
) -> Result<Vec<Write>> {
    if !may_write(state, is_of_unit, record.part, 0)
        || copies.iter().any(|copy| !copy.units.iter().any(|unit| UnitDigest::of(unit).0 == record.unit))
    {
        return Err(invalid_record());
    }
    let writes = kept(candidate, copies)?;
    if !may_write(state, is_of_unit, record.part, writes.len() as u64) { return Err(invalid_record()); }
    Ok(writes)
}

/// The puts of the `copies` that an erase before this record did not take from every hold. The closing record judges each
/// source again by the same rule, and its count is the sum of what these records put.
fn kept(candidate: &Candidate<'_>, copies: &[Row]) -> Result<Vec<Write>> {
    let table = legal_hold_definition().table;
    let kept = all_read(copies.iter().map(|copy| {
        for unit in copy.units.iter().filter(|unit| is_held_unit(unit)) {
            if !admission::keep_copy(candidate.is_erased(unit))? { return Ok(None); }
        }
        Ok(Some(Write::Put { table: table.clone(), row: copy.clone() }))
    }))?;
    Ok(kept.into_iter().flatten().collect())
}

impl ResolvedTransact {
    /// Whether this committed record writes or removes held copies ahead of their erase, the writer's own order.
    pub fn is_held_copies_record(&self) -> bool {
        resolve_step::in_namespace(self.receipt_namespace, crate::request::held_copies_namespace())
            && resolve_step::admitted(validate_admission(self))
    }
}

/// The receipt of the same record, where this database committed it. A fork keeps the receipts of its parent, and the key
/// names the database, so it never finds that one's here.
pub(in crate::transact) fn retry_receipt<'v>(view: &View<'v>, record: &HeldCopies) -> Result<Slot<'v, Receipt>> {
    if !resolve_step::names_member(&record.member, &view.cut.basis.database_id()) { return Err(invalid_record()); }
    let (key, fingerprint) = record.retry();
    let stored = match view.receipt(key.namespace, &key.key)? {
        Slot::Taken(stored) => stored.body()?,
        Slot::Vacant(vacant) => return Ok(Slot::Vacant(vacant)),
    };
    let receipt = resolve_step::replay_receipt(stored.compare(fingerprint), stored.receipt)
        .ok_or_else(crate::transact::receipts::conflicting_key)?;
    Ok(Slot::Taken(receipt.into_replay()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::unit_digest::held_preparation;

    fn record(work: HeldCopiesWork, step: HeldCopiesStep, effects: Vec<Effect>) -> ResolvedTransact {
        let unit = UnitDigest::of(&held_preparation(&[3; 32])).0;
        let order = HeldCopies { member: [2; 16], unit, part: 0, work };
        let (key, fingerprint) = order.retry();
        ResolvedTransact {
            receipt: Receipt {
                key: key.key, basis: Basis::new([2; 16], 7), system_time: Timestamp(30), outcome: Outcome::Then, replayed: false,
                erasure: effects.iter().any(Effect::records_erasure).then_some(Timestamp(40)), adapter: None,
                reservation_guard: None, admission: None, decision: None, cancelled_deadlines: Vec::new(),
            },
            fingerprint, receipt_namespace: key.namespace,
            request: Some(canonical([2; 16], unit, 0, order.removes(), None)),
            effects: effects.into_iter().chain([Effect::HeldCopies { unit, step }]).collect(),
            metadata: Metadata::default(), receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(),
            dated_units: Vec::new(), admitted_at: Timestamp(30), census_moment: Timestamp(30), adapter_frame: None, write_admission: None,
            reaction_retirements: None, opened: Default::default(), appended: None,
        }
    }

    fn put(table: TableRef, unit: &[u8]) -> Effect {
        let units = Value::list(vec![Value::Binary(unit.to_vec())]);
        let cells = StructFields::from([("_id".to_owned(), Value::Binary(b"copy".to_vec())), (rtdb_typed::model::UNITS.to_owned(), units)]);
        Effect::Put { table, valid: Interval::ALL, cells }
    }

    fn written(copies: u64) -> HeldCopiesStep { HeldCopiesStep::Written { copies } }
    fn write() -> HeldCopiesWork { HeldCopiesWork::Write { copies: Vec::new(), custody_edep: None } }

    #[test]
    fn a_record_of_copies_counts_what_it_puts_and_changes_the_hold_table_alone() {
        let held = legal_hold_definition().table.table_ref();
        let mark = held_preparation(&[3; 32]);
        let whole = record(write(), written(1), vec![put(held.clone(), &mark)]);
        validate_admission(&whole).unwrap();
        whole.check_owner_sections().unwrap();
        assert!(whole.is_held_copies_record());
        for (false_record, why) in [
            (record(write(), written(2), vec![put(held.clone(), &mark)]), "it counts a copy it does not put"),
            (record(write(), written(1), vec![put(held.clone(), b"other")]), "a copy without the mark would outlast its writer"),
            (record(write(), written(1), vec![put(held.clone(), &mark), put(TableRef::new("app", "jobs"), &mark)]), "it writes another table"),
            (record(write(), HeldCopiesStep::Finished { copies: 1 }, vec![put(held.clone(), &mark)]), "only the erase closes a preparation"),
            (record(HeldCopiesWork::Remove { budget: 1 }, HeldCopiesStep::Removed { part: 1, more: false }, vec![]), "it names another part"),
        ] {
            assert!(validate_admission(&false_record).is_err(), "{why}");
            assert!(false_record.check_owner_sections().is_err(), "{why}");
        }
        validate_admission(&record(HeldCopiesWork::Remove { budget: 1 }, HeldCopiesStep::Removed { part: 0, more: false }, vec![])).unwrap();
        let mut copied = record(write(), written(0), vec![]);
        copied.receipt.basis = Basis::new([4; 16], 7);
        assert!(validate_admission(&copied).is_err(), "the parent's record is not the fork's");
    }

    #[test]
    fn no_two_records_share_a_receipt() {
        let mut keys = std::collections::BTreeSet::new();
        for member in [[2; 16], [4; 16]] {
            for unit in [[1; 32], [9; 32]] {
                for part in [0, 1, u64::MAX] {
                    for removes in [false, true] {
                        assert!(keys.insert(retry_held_copies(member, unit, part, removes).0.key.as_bytes().to_vec()));
                    }
                }
            }
        }
    }
}
