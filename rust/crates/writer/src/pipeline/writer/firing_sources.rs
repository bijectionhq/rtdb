//! The firing gate's writer call site: the inputs of [`firing_gate::gate`], built on the writer's own task against the
//! ordered predecessor of one fresh attempt of a typed Submit, and its verdict as the Submit's decision.
//!
//! The order is fixed (G1): the exact-retry dedupe and the request admission have run; then the structural lane check of
//! every gated edit, read-only; then the sealed prefix of each edit, each source classified from the data that orders it
//! (its mask fact, its committing entry, its recorded admission); then one authority observation for all of them.

use std::collections::BTreeMap;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{head::HeadState, history::{KeyedRetirement, ReactionRetirements}};
use rtdb_format::event::{is_writer_change_key, writer_change_ordinal};
use rtdb_row_deadlines::RowDeadlineIndex;
use rtdb_store::register::{Db, Pool};
use rtdb_tx::{record_effect::Effect, transact::{FiringRefusal, GuardedWrite, ResolvedTransact}};
use rtdb_typed::{
    changes::{ChangeLimits, WriterChangeCursor, lanes::{LaneCommit, LaneRetirement}},
    submit::{SWEEP_PRINCIPAL, Submit, reaction::{SourceConsume, gated_consumes}},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Kind, LimitKind, Result},
    id::{Iid, TableRef},
    position::TxId,
    time::EventPosition,
    value::Value,
};
use sha2::{Digest, Sha256};

use super::{
    WriterCore,
    firing_gate::{self, FiringTarget, GateVerdict, GatedSource, OwnerOrder, SourceEvidence},
    row_deadlines::reactions::ReactionInterests,
};

/// The gate's answer for one fresh attempt of a typed Submit.
pub(super) enum Gated {
    /// The Submit carries no gated arm, or every source of its gated arms is Live: its arm is judged as today.
    Judge,
    /// The definite refusal the Submit is decided as, recorded, with no arm judged.
    Refuse(FiringRefusal),
}

/// One keyed posting or non-keyed commit of a gated edit's sealed prefix, before classification.
struct Source {
    edit: usize,
    enrollment: [u8; 16],
    firing: [u8; 16],
    cursor: WriterChangeCursor,
    hash: Option<u32>,
    table: TableRef,
    version: Version,
    event: SourceEvent,
}

enum SourceEvent {
    Keyed(KeyedEvent),
    Member { transaction: usize, place: Iid },
}

struct KeyedEvent {
    iid: Iid,
    writer_receipt: [u8; 32],
    row_hash: u32,
}

/// The keyed retirement a gated keyed edit would record, before its sources are known.
struct KeyedEdit {
    address: rtdb_typed::submit::reaction::ReactionAddress,
    lane: rtdb_typed::changes::lanes::LaneGuard,
    firing: uuid::Uuid,
}

impl WriterCore {
    /// Runs the firing gate over every gated arm of `request` (G1 steps 3 and 4). An unrecorded refusal (a structural
    /// refusal, a transient Withhold, the definite drift refusal or an anomaly) is an error: nothing is recorded or
    /// retired.
    pub(super) async fn gate_firing(&self, request: &GuardedWrite) -> Result<Gated> {
        let Some((principal, submit)) = request.adapter_submit() else { return Ok(Gated::Judge) };
        let edits = gated_edits(submit)?;
        if edits.is_empty() { return Ok(Gated::Judge); }
        let (log, roots, at) = self.gate_read_head().await?;
        let objects = self.options.row_deadline_store.as_ref().ok_or_else(authority_unavailable)?;
        let pool = Pool::new(log.db.pool.name.as_str());
        let head = self.applied_head()?;
        let index = RowDeadlineIndex::new(objects, &self.options.memory, &pool, Db(log.database()))
            .with_lineage(head.snapshot().lineage_keys());
        if head.cut().basis.version() != at {
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
                "The firing gate's predecessor moved during its structural check"));
        }
        let keys = head.snapshot().lineage_keys();
        let receipts = std::sync::Arc::clone(head.meta.index());
        let limit = ChangeLimits::default().event_limit();
        let mut keyed = BTreeMap::new();
        let mut prefix = Vec::new();
        for (edit, consume) in edits.iter().enumerate() {
            match consume {
                SourceConsume::Keyed(mutation) => {
                    if head.meta.placed() {
                        return Err(Anomaly::from_code(crate::errors::INCOMPLETE,
                            "Keyed Changes requires certified historical owner coverage"));
                    }
                    let gated = index.gated_reaction_lane(roots, mutation.reaction, &mutation.place, *principal, at, mutation.commit).await?;
                    let table = gated.address.row().table.clone();
                    let place = keys.change_place(&table, &mutation.place);
                    let through = mutation.commit.through();
                    head.meta.check_not_undone(through.version().0)?;
                    head.meta.check_retained_version(through.version())?;
                    if matches!(mutation.commit, LaneCommit::CheckFiring { .. })
                        && (gated.lane.is_retired(through)
                            || !receipts.contains_keyed_firing_cursor(&table, place, &gated.key, &gated.lane, through))
                    {
                        return Err(unbound());
                    }
                    let (guard, firing) = mutation.commit.firing();
                    let windows = gated.lane.windows().filter(|(_, after)| *after < through)
                        .map(|(range, after)| (range, after.unconsumed())).collect::<Vec<_>>();
                    for (version, row) in receipts.keyed_lane_row_addresses(&table, place, &gated.key, windows, through) {
                        let cursor = WriterChangeCursor::event(version, row.writer_receipt);
                        if gated.lane.is_retired(cursor) { continue; }
                        let hash = row.coordinate(&gated.key).ok_or_else(invalid_posting)?;
                        prefix.push(Source {
                            edit, enrollment: mutation.reaction.into_bytes(), firing: firing.into_bytes(), cursor, hash: Some(hash),
                            table: table.clone(), version,
                            event: SourceEvent::Keyed(KeyedEvent { iid: row.iid, writer_receipt: row.writer_receipt, row_hash: row.row_hash }),
                        });
                        if prefix.len() > limit { return Err(over_budget()); }
                    }
                    keyed.insert(edit, KeyedEdit { address: gated.address, lane: guard, firing });
                }
                SourceConsume::Member { interest, place, event, through } => {
                    let (address, entry, progress) = index.gated_member(roots, *interest, place, *principal, *event).await?;
                    let (after, through) = progress.sealed(*through).map_err(|_| unbound())?;
                    if through > at {
                        return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
                            "A reaction cursor must consume history committed before its edit"));
                    }
                    if usize::try_from(through.0 - after.0).map_or(true, |span| span > limit) { return Err(over_budget()); }
                    let matcher = ReactionInterests::from_durable(std::slice::from_ref(&entry))?;
                    let table = entry.interest.table.table_ref();
                    for version in (after.0 + 1..=through.0).map(Version) {
                        let transactions = self.retained_transactions(version).await?.ok_or_else(authority_unavailable)?;
                        for (transaction, tx) in transactions.iter().enumerate() {
                            if !matcher.decide(tx, keys)?.slots().contains_key(&address) { continue; }
                            prefix.push(Source {
                                edit, enrollment: interest.into_bytes(), firing: event.into_bytes(),
                                cursor: WriterChangeCursor::commit(version), hash: None, table: table.clone(), version,
                                event: SourceEvent::Member { transaction, place: keys.change_place(&table, place) },
                            });
                            if prefix.len() > limit { return Err(over_budget()); }
                        }
                    }
                }
            }
        }
        if prefix.is_empty() { return Err(unbound()); }
        // The structural check above refuses a stale arm before anything below; a gated Submit without its own recorded
        // admission cannot bound the observation, so it never reaches the port, and a writer without a port fails closed.
        let submit_admission = request.write_admission.as_ref().ok_or_else(unadmitted)?;
        let authority = self.options.firing_authority.clone().ok_or_else(authority_unavailable)?;
        let masks = rtdb_fold_persisted::read::masks(&head);
        let mut sources = Vec::with_capacity(prefix.len());
        for source in prefix {
            let evidence = self.source_evidence(&head, &masks, &source).await?;
            sources.push(GatedSource {
                edit: source.edit, enrollment: source.enrollment, firing: source.firing, cursor: source.cursor, hash: source.hash,
                evidence,
            });
        }
        let effect: [u8; 32] = Sha256::digest(request.canonical_request()?.as_bytes()).into();
        let target = FiringTarget { database: self.database_id(), submit_admission, effect };
        match firing_gate::gate(sources, target, authority.as_ref()).await? {
            GateVerdict::Live => Ok(Gated::Judge),
            GateVerdict::Withhold(refusal) | GateVerdict::Drift(refusal) => Err(refusal),
            GateVerdict::Retire { observation, retired } => {
                let mut by_edit = BTreeMap::<usize, BTreeMap<WriterChangeCursor, u32>>::new();
                for source in retired {
                    // A non-keyed source retires nothing: its refused commit stays in every later sealed prefix.
                    let (Some(_), Some(hash)) = (keyed.get(&source.edit), source.hash) else { continue; };
                    by_edit.entry(source.edit).or_default().insert(source.cursor, hash);
                }
                let mut retirements = by_edit.into_iter().map(|(edit, sources)| {
                    let edit = &keyed[&edit];
                    KeyedRetirement {
                        address: edit.address.clone(),
                        retirement: LaneRetirement { lane: edit.lane, firing: edit.firing, sources },
                    }
                }).collect::<Vec<_>>();
                retirements.sort_by(|left, right| left.address.cmp(&right.address));
                Ok(Gated::Refuse(FiringRefusal {
                    retirements: (!retirements.is_empty()).then_some(ReactionRetirements { retirements, observation }),
                }))
            }
        }
    }

    /// The committed transactions at `version`, `None` beyond retention; a custody wait is not an anomaly.
    async fn retained_transactions(&self, version: Version) -> Result<Option<Vec<ResolvedTransact>>> {
        self.write_view().committed_transactions(version).await
    }

    /// Classifies one source from the data that orders it (G3), in order: its mask fact, its committing entry's owner
    /// order, its recorded admission, else legacy bytes with none.
    async fn source_evidence(&self, head: &HeadState, masks: &LineageErasures, source: &Source) -> Result<SourceEvidence> {
        let transactions = match self.retained_transactions(source.version).await {
            Ok(Some(transactions)) => transactions,
            Ok(None) => return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
                "A retained reaction source has no committed entry in this log")),
            Err(error) if matches!(error.kind, Kind::Busy(_) | Kind::Unavailable(_)) => return Ok(SourceEvidence::CustodyBusy),
            Err(error) => return Err(error),
        };
        let tx = match &source.event {
            SourceEvent::Keyed(event) => transactions.iter().find(|tx| tx.row_addresses().is_some_and(|addresses| {
                addresses.keyed_rows().any(|(table, row)| *table == source.table && row.writer_receipt == event.writer_receipt)
            })),
            SourceEvent::Member { transaction, .. } => transactions.get(*transaction),
        }.ok_or_else(|| Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
            "A retained reaction source has no stored event at its posting"))?;
        let keyed = match &source.event {
            SourceEvent::Keyed(event) => Some(event),
            SourceEvent::Member { place, .. } => {
                if masks.table(&source.table).is_some() {
                    let Some(addresses) = tx.row_addresses() else { return Ok(SourceEvidence::Absent) };
                    for (table, row) in addresses.keyed_rows() {
                        if *table != source.table || row.place_digest != *place
                            || !is_writer_change_key(&row.writer_receipt) { continue; }
                        let event = KeyedEvent { iid: row.iid, writer_receipt: row.writer_receipt, row_hash: row.row_hash };
                        let ordinal = writer_ordinal(table, &event)?.ok_or_else(invalid_posting)?;
                        if masks.slot(table, row.iid, tx.receipt().system_time, source.version.0, ordinal).is_some() {
                            return Ok(SourceEvidence::Masked);
                        }
                    }
                }
                None
            }
        };
        let ordinal = keyed.map(|event| writer_ordinal(&source.table, event)).transpose()?.flatten();
        if let (Some(event), Some(ordinal)) = (keyed, ordinal)
            && masks.slot(&source.table, event.iid, tx.receipt().system_time, source.version.0, ordinal).is_some()
        {
            return Ok(SourceEvidence::Masked);
        }
        if let Some(order) = owner_order(tx)? {
            return Ok(SourceEvidence::Owner(order));
        }
        let Some(admission) = tx.write_admission() else { return Ok(SourceEvidence::Absent) };
        let keys = head.snapshot().lineage_keys();
        let visibility = head.meta.visibility_at(&source.table, tx.receipt().system_time);
        let labels = tx.effects().iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } if *table == source.table => match cells.get(rtdb_typed::model::ID) {
                Some(Value::Binary(key)) if keyed
                    .is_none_or(|event| keys.row_coordinate(table, key) == event.row_hash) => Some(cells),
                _ => None,
            },
            _ => None,
        }).filter_map(|cells| visibility.and_then(|visibility| visibility.label(cells)).map(<[u8]>::to_vec)).collect();
        let transaction = i64::try_from(source.version.0).map(TxId).map_err(|_| {
            Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, "A reaction source version exceeds the event coordinate range")
        })?;
        Ok(SourceEvidence::Recorded {
            event: EventPosition { transaction, ordinal: ordinal.unwrap_or(0) },
            admission: admission.clone(),
            labels,
        })
    }
}

/// The source-consuming edits of every gated arm of `submit`, each once: an arm is gated when it consumes a source and
/// bears an effect, and a Submit consumes one reaction place at most once across its arms.
fn gated_edits(submit: &Submit) -> Result<Vec<SourceConsume<'_>>> {
    let arms = [Some(submit.ops.as_slice()), submit.alternative.as_ref().map(|alternative| alternative.on_false.as_slice())];
    let mut edits = Vec::<SourceConsume<'_>>::new();
    for consume in arms.into_iter().flatten().filter_map(gated_consumes).flatten() {
        match edits.iter().find(|edit| consume_place(edit) == consume_place(&consume)) {
            Some(edit) if *edit == consume => {}
            Some(_) => return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A gated submission consumes one reaction place with one edit")),
            None => edits.push(consume),
        }
    }
    Ok(edits)
}

fn consume_place<'a>(edit: &'a SourceConsume<'_>) -> (uuid::Uuid, &'a [u8]) {
    match edit {
        SourceConsume::Keyed(mutation) => (mutation.reaction, mutation.place.as_slice()),
        SourceConsume::Member { interest, place, .. } => (*interest, *place),
    }
}

/// The writer's own order that committed `tx`, decided from its committed entry and never from timing.
fn owner_order(tx: &ResolvedTransact) -> Result<Option<OwnerOrder>> {
    if tx.is_family_erase_resolution() { return Ok(Some(OwnerOrder::FamilyEraseResolution)); }
    let Some(request) = tx.recorded_request() else { return Ok(None) };
    let Ok(request) = request.decode() else { return Ok(None) };
    let Some(submission) = request.submission().filter(|submission| *submission.principal() == SWEEP_PRINCIPAL) else { return Ok(None) };
    // An order of the writer has no guard and no second arm, so the record of an applied one keeps it whole.
    let Some(submit) = submission.sole() else { return Ok(None) };
    Ok(if submit.names_sweep().is_some() {
        Some(OwnerOrder::ExpirySweep)
    } else if submit.names_bound_reclaim().is_some() {
        Some(OwnerOrder::BoundReclaim)
    } else if submit.names_bound_seed().is_some() {
        Some(OwnerOrder::BoundSeed)
    } else if submit.names_index_expiry().is_some() {
        Some(OwnerOrder::IndexStageExpiry)
    } else {
        None
    })
}

/// The writer ordinal that a keyed posting's change key states; `None` for an erase ledger or repair posting, which is
/// never masked. A writer key that does not name its own event is refused, because its mask cannot be looked up.
fn writer_ordinal(table: &TableRef, event: &KeyedEvent) -> Result<Option<u64>> {
    if !is_writer_change_key(&event.writer_receipt) { return Ok(None); }
    writer_change_ordinal(table, &event.iid, &event.writer_receipt).map(Some).ok_or_else(invalid_posting)
}

fn authority_unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::FIRING_AUTHORITY, "The writer has no grant-root observation to re-authorize a reaction firing")
}

fn unadmitted() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
        "A reaction firing with effects requires its own recorded write admission")
}

fn unbound() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, "The firing cursor does not bind an unconsumed reaction prefix")
}

fn invalid_posting() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_FRAME, "A keyed posting has no coordinate under its reaction's key")
}

fn over_budget() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
        "The firing's sealed prefix exceeds the firing budget; name a smaller cursor")
}
