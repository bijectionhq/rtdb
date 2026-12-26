//! The firing gate's writer call site: the inputs of [`firing_gate::gate`], built on the writer's own task against the
//! ordered predecessor of one fresh attempt of a typed Submit, and its verdict as the Submit's decision.
//!
//! The order is fixed (G1): the exact-retry dedupe and the request admission have run; then the structural lane check of
//! every gated edit, read-only; then the sealed prefix of each edit, each source classified from the data that orders it
//! (its mask fact, its committing entry, its recorded admission); then one authority observation for all of them.
//!
//! The signed row addresses name the sources, so a prefix costs its changes and not the versions it spans. One gate check
//! takes at most [`ChangeLimits::event_limit`] of them: commits that changed the place for a non-keyed reaction, events of
//! the lane for a keyed one. A longer range passes in parts, each an Advance to an earlier cursor under the wake pending
//! then. The progress starts the next part where the last one ended, so no source is skipped or judged twice.
//!
//! An instant series signs no row address. The head retains its edits themselves from the raised history floor on, also
//! after an erase blanks one, so a non-keyed reaction takes its commits from there. An erased edit names its table alone, and
//! the committed entry says whether it was of the place. No keyed reaction follows a series.
//!
//! A range without a source is admitted only where the signed line covers it whole. The line names every row that a write
//! or an exact erase changed. A family erase that names no row of the place is not in it, and is the owner's own order.
//!
//! A range can start with changes that this writer cannot name: below the raised history floor, in what a fork inherits, or
//! before the line signed its addresses. No caller can claim to have consumed them. The caller states instead that it gives
//! them up, exactly those and for the reason that holds, and the rest is judged.
//!
//! The wake of a whole enrollment holds a loss alone. Its firing names exactly that loss, and has no source to judge.

use std::{collections::BTreeMap, ops::Bound};

use rtdb_domain::cell::{KeyHashRange, PLACE_CELLS};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{head::HeadState, history::{AddressCoverage, DbHead, IndexHead, InstantSeriesManifest, KeyedRetirement, Misstated, NamedLine, ReactionRetirements}};
use rtdb_format::event::{is_writer_change_key, writer_change_ordinal};
use rtdb_keys::lineage::LineageKeys;
use rtdb_tx::{record_effect::Effect, transact::{FiringRefusal, GuardedWrite, ResolvedTransact}};
use rtdb_typed::{
    changes::{ChangeLimits, KeySelector, LostHistory, WriterChangeCursor, lanes::{LaneCommit, LaneRetirement}, series_label},
    instant::{Edit, Op},
    submit::{Mutation, Submit, reaction::{OwedWork, ReactionMutation, SourceConsume, gated_consumes}},
};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Kind, LimitKind, Result},
    id::{Iid, TableRef},
    position::TxId,
    time::EventPosition,
    unit_digest::UnitDigest,
    value::Value,
};
use sha2::{Digest, Sha256};

use super::{
    WriterCore,
    member_start::woken,
    firing_gate::{self, FiringTarget, GateVerdict, GatedSource, OwnerOrder, SourceEvidence},
    row_deadlines::{ReactionHead, reactions::ReactionInterests},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod firing_sources_step;
use firing_sources_step::{Names, Repeat};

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
    /// Refuses a withdrawal that would end work its caller did not give up, unrecorded, so that the same Submit can be sent
    /// again. Every arm is judged before one is selected, as a gated firing is. The append judges the selected arm once more
    /// (`DeadlineEdits::stage`): it sees what its own group commits before, but there a refusal ends the whole group.
    async fn refuse_owed_withdrawals(&self, principal: [u8; 32], submit: &Submit) -> Result<()> {
        let withdrawn = withdrawals(submit);
        if withdrawn.is_empty() { return Ok(()); }
        let ReactionHead { index, roots, .. } = self.gate_read_head().await?;
        for id in withdrawn {
            let Some(enrollment) = index.reaction_enrollment(roots, id).await? else { continue };
            enrollment.require_principal(principal)?;
            OwedWork::Refuse.admit(!index.reaction_slots(roots, &enrollment).await?.is_empty())?;
        }
        Ok(())
    }

    /// Runs the firing gate over every gated arm of `request` (G1 steps 3 and 4). An unrecorded refusal (a structural
    /// refusal, a transient Withhold, the definite drift refusal or an anomaly) is an error: nothing is recorded or
    /// retired.
    pub(super) async fn gate_firing(&self, request: &GuardedWrite) -> Result<Gated> {
        let Some((principal, submit)) = request.adapter_submit() else { return Ok(Gated::Judge) };
        self.refuse_owed_withdrawals(*principal, submit).await?;
        let edits = gated_edits(submit)?;
        if edits.is_empty() { return Ok(Gated::Judge); }
        let ReactionHead { index, roots, at, .. } = self.gate_read_head().await?;
        let head = self.applied_head()?;
        if super::row_deadlines::last_record(&head) != at {
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
                "The firing gate's predecessor moved during its structural check").with_remedy(rtdb_value::error::Remedy::PredecessorMoved));
        }
        let keys = head.snapshot().lineage_keys();
        let receipts = std::sync::Arc::clone(head.meta.index());
        let limit = ChangeLimits::default().event_limit();
        let mut keyed = BTreeMap::new();
        let mut prefix = Vec::new();
        let mut unnamed = Vec::new();
        // The home's signed line does not name what another owner of a placed database committed.
        if head.meta.placed() {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE,
                "A reaction firing requires certified historical owner coverage"));
        }
        for (edit, consume) in edits.iter().enumerate() {
            match consume {
                SourceConsume::Keyed(mutation) => {
                    let gated = index.gated_reaction_lane(roots, mutation.reaction, &mutation.place, *principal, at, mutation.commit).await?;
                    let table = gated.address.row().table.clone();
                    // No posting names a change of an instant series, so an empty lane would read as one without a change.
                    if head.meta.instant_series().is_instant_series_table(&table) { return Err(unsigned()); }
                    let place = keys.change_place(&table, &mutation.place);
                    let through = mutation.commit.through();
                    head.meta.check_not_undone(through.version().0)?;
                    if matches!(mutation.commit, LaneCommit::CheckFiring { .. })
                        && firing_sources_step::is_unowed(gated.lane.is_retired(through),
                            receipts.contains_keyed_firing_cursor(&table, place, &gated.key, &gated.lane, through))
                    {
                        return Err(unbound());
                    }
                    let (guard, firing) = mutation.commit.firing();
                    let judged = judged_after(&head.meta, head.meta.named_line(), gated.lane.retained_after(), through.version(), mutation.commit.lost())?;
                    let all_lost = mutation.commit.lost().is_some_and(|lost| lost.through == through.version());
                    let windows = gated.lane.windows().filter(|(_, after)| *after < through)
                        .map(|(range, after)| (range, after.max(judged).unconsumed())).collect::<Vec<_>>();
                    let earlier = prefix.len();
                    for (version, row) in receipts.keyed_lane_row_addresses(&table, place, &gated.key, windows, through) {
                        let cursor = WriterChangeCursor::event(version, row.writer_receipt);
                        if gated.lane.is_retired(cursor) { continue; }
                        let hash = row.coordinate(&gated.key).ok_or_else(invalid_posting)?;
                        prefix.push(Source {
                            edit, enrollment: mutation.reaction.into_bytes(), firing: firing.into_bytes(), cursor, hash: Some(hash),
                            table: table.clone(), version,
                            event: SourceEvent::Keyed(KeyedEvent { iid: row.iid, writer_receipt: row.writer_receipt, row_hash: row.row_hash }),
                        });
                        if firing_sources_step::over_limit(prefix.len(), limit) { return Err(over_budget()); }
                    }
                    if prefix.len() == earlier {
                        // An event cursor, and any CheckFiring, names an owed event. Only a complete cut can pass none.
                        if through.receipt().is_some() || matches!(mutation.commit, LaneCommit::CheckFiring { .. }) {
                            return Err(unbound());
                        }
                        if !all_lost { require_signed(&head.meta, judged)?; }
                    }
                    keyed.insert(edit, KeyedEdit { address: gated.address, lane: guard, firing });
                }
                // The loss of a whole enrollment has no source: nothing names what the erase took.
                SourceConsume::Member { interest, place, event, through, .. } if place.is_empty() => {
                    index.gated_loss(roots, *interest, *principal, *event).await?.require_settled_by(*through)?;
                }
                SourceConsume::Member { interest, place, event, through, lost } => {
                    let (address, entry, progress) = index.gated_member(roots, *interest, place, *principal, *event).await?;
                    let (after, through) = progress.sealed(*through).map_err(|_| unbound())?;
                    if firing_sources_step::past_head(through.0, at.0) {
                        return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
                            "A reaction cursor must consume history committed before its edit")
                            .with_remedy(rtdb_value::error::Remedy::CutPastHead { greatest: None }));
                    }
                    head.meta.check_not_undone(through.0)?;
                    let matcher = ReactionInterests::from_durable(std::slice::from_ref(&entry))?;
                    let table = entry.interest.table.table_ref();
                    let series = head.meta.instant_series();
                    let of_series = series.is_instant_series_table(&table);
                    let line = if of_series { head.meta.series_line() } else { head.meta.named_line() };
                    // Before the commit that armed the wake nothing was owed, so nothing is lost there.
                    let quiet = if lost.is_none() && line.lost(WriterChangeCursor::commit(after), through).is_some() {
                        woken(&index, roots, &head.meta, keys, &address, &entry, progress, *event).await?
                    } else { None };
                    let after = quiet.map_or(after, |woken| woken.quiet_through.clamp(after, through));
                    let after = judged_after(&head.meta, line, WriterChangeCursor::commit(after), through, *lost)?.version();
                    if after == through { continue; }
                    // Every commit that the matcher selects changed a row of the place and signed its address, or edited a
                    // series of the place and left the edit in the head.
                    require_signed(&head.meta, WriterChangeCursor::commit(after))?;
                    let digest = keys.change_place(&table, place);
                    let left = limit.saturating_sub(prefix.len().saturating_add(unnamed.len()));
                    let commits = if of_series {
                        changed_series(series, keys, &table, place, entry.interest.range, after, through, left)?
                    } else {
                        changed_commits(&receipts, &table, digest, entry.interest.range, after, through, left)?
                            .into_iter().map(|version| (version, Names::Place)).collect()
                    };
                    for (version, names) in commits {
                        let Some(transactions) = self.retained_transactions(version).await? else {
                            if !firing_sources_step::may_count_as_erased(names) { return Err(authority_unavailable()); }
                            // Nothing says any more whether the erased edit was of this place. It counts as an erased source
                            // of it, so no effect rests on it and the reaction goes on with an Advance that has none.
                            unnamed.push(GatedSource {
                                edit, enrollment: interest.into_bytes(), firing: event.into_bytes(),
                                cursor: WriterChangeCursor::commit(version), hash: None, evidence: SourceEvidence::Masked,
                            });
                            continue;
                        };
                        for (transaction, tx) in transactions.iter().enumerate() {
                            if !matcher.decide(tx, keys)?.slots().contains_key(&address) { continue; }
                            prefix.push(Source {
                                edit, enrollment: interest.into_bytes(), firing: event.into_bytes(),
                                cursor: WriterChangeCursor::commit(version), hash: None, table: table.clone(), version,
                                event: SourceEvent::Member { transaction, place: digest },
                            });
                        }
                    }
                }
            }
        }
        // The structural check above refuses a stale arm before anything below; a gated Submit without its own recorded
        // admission cannot bound the observation, so it never reaches the port, and a writer without a port fails closed.
        let submit_admission = request.write_admission.as_ref().ok_or_else(unadmitted)?;
        let authority = self.options.firing_authority.clone().ok_or_else(authority_unavailable)?;
        let asked = rtdb_fold_persisted::read::WholeHeads::default();
        let mut sources = unnamed;
        sources.reserve(prefix.len());
        for source in prefix {
            // The log can still name a row whose erase left its rows in the ledger, and no reaction fires for an erased row.
            // So the names of such an erase are read first, once for this gate.
            let whole = if head.tables_left_since(source.version).contains(&source.table) {
                asked.of(&head, &source.table, &self.options.memory).await?
            } else {
                None
            };
            let head = whole.as_deref().unwrap_or(&head);
            let masks = rtdb_fold_persisted::read::masks(head);
            let evidence = self.source_evidence(head, &masks, &source, request.looked_up().map(AsRef::as_ref)).await?;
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
                    let edit = keyed.get(&edit).ok_or_else(unbound)?;
                    Ok(KeyedRetirement {
                        address: edit.address.clone(),
                        retirement: LaneRetirement { lane: edit.lane, firing: edit.firing, sources },
                    })
                }).collect::<Result<Vec<_>>>()?;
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
    async fn source_evidence(
        &self, head: &HeadState, masks: &LineageErasures, source: &Source, looked_up: Option<&rtdb_erase_ledger::looked_up::OwnAnswers>,
    ) -> Result<SourceEvidence> {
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
        let keys = head.snapshot().lineage_keys();
        let edits = || tx.metadata().instant_edits().iter().filter(move |edit| edit.table.table_ref() == source.table);
        let keyed = match &source.event {
            SourceEvent::Keyed(event) => Some(event),
            SourceEvent::Member { place, .. } if head.meta.instant_series().is_instant_series_table(&source.table) => {
                // The committed entry keeps the sample that an erase took from the head.
                let units = edits().filter(|edit| keys.change_place(&source.table, &edit.place) == *place)
                    .filter_map(|edit| if let Op::Put(sample) = &edit.op { Some(sample) } else { None })
                    .flat_map(|sample| sample.units.iter().map(|unit| UnitDigest::of(unit).0));
                match rtdb_erase_ledger::erase_ledger::closes_one(masks, looked_up, units) {
                    Ok(true) => return Ok(SourceEvidence::Masked),
                    Ok(false) => None,
                    // Nothing is recorded where a unit has to be looked up. The arm looks it up between its turns and is ordered
                    // again. No erased sample passes for a live one.
                    Err(error) => return Err(error),
                }
            }
            SourceEvent::Member { place, .. } => {
                if masks.table(&source.table).is_some() {
                    let Some(addresses) = tx.row_addresses() else { return Ok(SourceEvidence::Absent) };
                    for (table, row) in addresses.keyed_rows() {
                        if !firing_sources_step::is_change_of_place(*table == source.table, row.place_digest == *place,
                            is_writer_change_key(&row.writer_receipt)) { continue; }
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
        let visibility = rtdb_value::labels::Visibility::builtin(&source.table)
            .or_else(|| head.meta.definition_at_version(&source.table, source.version)?.visibility.as_ref());
        let labels = tx.effects().iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } if *table == source.table => match cells.get(rtdb_typed::model::ID) {
                Some(Value::Binary(key)) if firing_sources_step::is_row_of_source(
                    keyed.map(|event| keys.row_coordinate(table, key) == event.row_hash)) => Some(cells),
                _ => None,
            },
            _ => None,
        }).filter_map(|cells| visibility.and_then(|visibility| visibility.label(cells)))
            .chain(edits().filter_map(|edit| series_label(edit, visibility)))
            .map(<[u8]>::to_vec).collect();
        let transaction = firing_sources_step::transaction_of(source.version.0).map(TxId).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, "A reaction source version exceeds the event coordinate range")
        })?;
        Ok(SourceEvidence::Recorded {
            event: EventPosition { transaction, ordinal: firing_sources_step::event_ordinal(ordinal) },
            admission: admission.clone(),
            labels,
        })
    }
}

#[allow(clippy::expect_used, reason = "`KeyHashRange::new` admits each range that is not empty and ends at `PLACE_CELLS` or before.")]
fn every_key() -> KeyHashRange { KeyHashRange::new(0, PLACE_CELLS).expect("the whole key hash domain") }

/// The first `limit` of `commits`, refused where there are more.
fn within<T>(mut commits: impl Iterator<Item = T>, limit: usize) -> Result<Vec<T>> {
    let taken = commits.by_ref().take(limit).collect();
    if commits.next().is_some() { return Err(over_budget()); }
    Ok(taken)
}

/// As [`place_commits`], at most `limit` of them.
fn changed_commits(
    receipts: &IndexHead, table: &TableRef, place: Iid, range: Option<KeyHashRange>, after: Version, through: Version, limit: usize,
) -> Result<Vec<Version>> {
    within(place_commits(receipts, table, place, range, after, through), limit)
}

/// The commits in `(after, through]` that signed a change of `place` in `range`, in order. Each takes one seek into the
/// postings of the place, so neither the versions between them nor the rows of one commit cost anything.
pub(super) fn place_commits<'a>(
    receipts: &'a IndexHead, table: &'a TableRef, place: Iid, range: Option<KeyHashRange>, after: Version, through: Version,
) -> impl Iterator<Item = Version> + 'a {
    let range = range.unwrap_or_else(every_key);
    let mut last = after;
    std::iter::from_fn(move || {
        last = receipts.keyed_row_addresses(
            table, place, range, &KeySelector::RowId, Bound::Excluded((last, [u8::MAX; 32])), through,
        ).next()?.0;
        Some(last)
    })
}

/// As [`series_commits`], at most `limit` of them. The caller reads the committed entry of each, also of one that names its
/// table alone, so those count against the limit too.
fn changed_series(
    series: &InstantSeriesManifest, keys: &LineageKeys, table: &TableRef, place: &[u8], range: Option<KeyHashRange>,
    after: Version, through: Version, limit: usize,
) -> Result<Vec<(Version, Names)>> {
    within(series_commits(series, keys, table, place, range, after, through), limit)
}

/// The commits in `(after, through]` that edited a series of `place` in `range`, or can have done so, in order. An erased edit
/// stays in its commit and names its table alone, so it counts for every place. This reads every edit that the head retains
/// in the range, as the feed of the table does.
pub(super) fn series_commits<'a>(
    series: &'a InstantSeriesManifest, keys: &'a LineageKeys, table: &'a TableRef, place: &'a [u8], range: Option<KeyHashRange>,
    after: Version, through: Version,
) -> impl Iterator<Item = (Version, Names)> + 'a {
    let names = move |edit: &Edit| edit.place == place && edit.table.table_ref() == *table
        && range.is_none_or(|range| range.contains(keys.row_coordinate(table, &edit.row_key())));
    let erased = move |edit: &Edit| edit.names_no_series() && edit.table.table_ref() == *table;
    let retained = (after < through).then(|| series.events.range((Bound::Excluded(after), Bound::Included(through))));
    retained.into_iter().flatten().filter_map(move |(&version, edits)| {
        let mut found = None;
        for (_, edit) in edits.iter() {
            found = firing_sources_step::series_edit(found, names(edit), erased(edit));
            if matches!(found, Some(Names::Place)) { break; }
        }
        found.map(|name| (version, name))
    })
}

/// Where the judged part of the range `(after, through]` starts ([`NamedLine::judged`]). A refusal names the loss, so the caller
/// can state it, or says that nothing is lost, so the caller consumes the range.
fn judged_after(
    head: &DbHead, line: NamedLine, after: WriterChangeCursor, through: Version, stated: Option<LostHistory>,
) -> Result<WriterChangeCursor> {
    match line.judged(after, through, stated) {
        Ok(judged) => Ok(judged),
        Err(Misstated::NothingLost) =>
            Err(Anomaly::from_code(crate::errors::NOTHING_LOST, "The firing gives up history that is not lost")),
        Err(Misstated::Owed(lost)) => {
            head.check_retained_version(after.first_version()).map_err(|refusal| lost.named_in(refusal))?;
            Err(lost.named_in(unsigned()))
        }
    }
}

/// Refuses a range after `after` whose changes the signed line cannot all name: one that starts below the raised history
/// floor, below the cut a fork inherits or before the writer signed. Without this, history that is missing would read as a
/// range without a change.
///
/// An inherited erase has no address either and does not refuse the range: it is no change that a firing consumes, and no
/// account ordered it here. Its mask wakes the reactions of the places it takes rows from. The feed of each ends for it, and
/// this commit is how the reaction goes on after its rebuild.
fn require_signed(head: &DbHead, after: WriterChangeCursor) -> Result<()> {
    let first = after.first_version();
    head.check_retained_version(first)?;
    if head.index().address_coverage(first) != AddressCoverage::Missing { return Ok(()); }
    Err(unsigned())
}

fn unsigned() -> Anomaly {
    Anomaly::from_code(crate::errors::CHANGES_UNSIGNED, "The row addresses are not signed from the reaction's last consumed change")
}

/// The enrollments that an arm of `submit` withdraws only if they owe nothing.
fn withdrawals(submit: &Submit) -> Vec<uuid::Uuid> {
    submit.all_ops().filter_map(|op| match op {
        Mutation::Reaction(ReactionMutation::Withdraw { id, owed: OwedWork::Refuse }) => Some(*id),
        _ => None,
    }).collect()
}

/// The source-consuming edits of every gated arm of `submit`, each once: an arm is gated when it consumes a source and
/// bears an effect, and a Submit consumes one reaction place at most once across its arms.
fn gated_edits(submit: &Submit) -> Result<Vec<SourceConsume<'_>>> {
    let arms = [Some(submit.ops.as_slice()), submit.alternative.as_ref().map(|alternative| alternative.on_false.as_slice())];
    // A bare consume is not judged, so its record would hold a statement that nobody checked.
    if arms.into_iter().flatten().any(|ops| states_loss(ops) && gated_consumes(ops).is_none()) {
        return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            "Only a firing with effects gives up history"));
    }
    let mut edits = Vec::<SourceConsume<'_>>::new();
    for consume in arms.into_iter().flatten().filter_map(gated_consumes).flatten() {
        match firing_sources_step::repeat_of(repeats(&edits, &consume)) {
            Repeat::Same => {}
            Repeat::Conflict => return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A gated submission consumes one reaction place with one edit")),
            Repeat::New => edits.push(consume),
        }
    }
    Ok(edits)
}

fn states_loss(ops: &[Mutation]) -> bool {
    ops.iter().any(|op| matches!(op, Mutation::Reaction(edit) if edit.lost().is_some()))
}

/// Whether the edit among `edits` that consumes the place of `consume` is `consume` again. `None` where no edit does.
fn repeats(edits: &[SourceConsume<'_>], consume: &SourceConsume<'_>) -> Option<bool> {
    let (reaction, place) = consume_place(consume);
    edits.iter().find(|edit| {
        let (held, held_place) = consume_place(edit);
        firing_sources_step::same_place(held.as_u128(), held_place, reaction.as_u128(), place)
    }).map(|edit| edit == consume)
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
    if tx.is_held_copies_record() { return Ok(Some(OwnerOrder::HeldCopies)); }
    let Some(request) = tx.recorded_request() else { return Ok(None) };
    let Ok(request) = request.decode() else { return Ok(None) };
    let Some(submit) = request.submission().and_then(|submission| submission.maintenance()) else { return Ok(None) };
    Ok(maintenance_order(submit))
}

fn maintenance_order(submit: &Submit) -> Option<OwnerOrder> {
    if submit.names_sweep().is_some() {
        Some(OwnerOrder::ExpirySweep)
    } else if submit.names_bound_reclaim().is_some() {
        Some(OwnerOrder::BoundReclaim)
    } else if submit.names_bound_seed().is_some() {
        Some(OwnerOrder::BoundSeed)
    } else if submit.names_index_expiry().is_some() {
        Some(OwnerOrder::IndexStageExpiry)
    } else {
        None
    }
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

pub(super) fn unbound() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, "The firing cursor does not bind an unconsumed reaction prefix")
}

fn invalid_posting() -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_FRAME, "A keyed posting has no coordinate under its reaction's key")
}

fn over_budget() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
        "The firing's sealed prefix exceeds the firing budget; advance to an earlier cursor first")
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::sections::{KeyedRowAddress, RowAddresses, RowSlot};
    use rtdb_typed::changes::LossReason;
    use rtdb_value::{coord::{Cut as Basis, TimedCut}, error::NotFoundKind, schema::Schema, timestamp::Timestamp};

    use super::*;

    const DATABASE: [u8; 16] = [1; 16];
    const PLACE: Iid = Iid([5; 16]);
    const OTHER: Iid = Iid([6; 16]);

    fn table() -> TableRef { TableRef::new("app", "jobs") }

    fn cut(at: u64) -> TimedCut { TimedCut { basis: Basis::new(DATABASE, at), system_time: Timestamp(at as i64) } }

    /// A head at `head` whose line is signed after `unsigned`, with a change of each place at its versions.
    fn signed(unsigned: u64, changes: impl IntoIterator<Item = (u64, Iid)>, head: u64) -> DbHead {
        let admission = rtdb_history::admission::SchemaAdmitted::from_single(RowAddresses::NAME, RowAddresses::ID);
        let mut meta = DbHead::genesis(DATABASE);
        if unsigned > 0 { meta = meta.advance(cut(unsigned)).unwrap(); }
        meta = meta.admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
        for (at, place) in changes {
            meta = meta.advance(cut(at)).unwrap();
            // Two rows of one commit are one source.
            let receipts = [[1; 32], [2; 32]];
            let slots = receipts.map(|writer_receipt| RowSlot { table: table(), writer_receipt }).to_vec();
            let rows = receipts.map(|writer_receipt| KeyedRowAddress {
                writer_receipt, iid: Iid([writer_receipt[0]; 16]), place_digest: place, row_hash: u32::from(writer_receipt[0]),
                column_coordinates: Default::default(),
            }).to_vec();
            meta.record_row_addresses(RowAddresses::from_local_slots(DATABASE, Version(at), slots).unwrap().with_keyed_rows(rows).unwrap()).unwrap();
        }
        if meta.head().basis.position() < head { meta = meta.advance(cut(head)).unwrap(); }
        meta
    }

    fn commits(head: &DbHead, after: u64, through: u64) -> Result<Vec<u64>> {
        let limit = ChangeLimits::default().event_limit();
        changed_commits(head.index(), &table(), PLACE, None, Version(after), Version(through), limit)
            .map(|commits| commits.into_iter().map(|at| at.0).collect())
    }

    #[test]
    fn a_range_costs_the_changes_of_its_place_and_not_its_versions() {
        let limit = ChangeLimits::default().event_limit() as u64;
        // Another place takes every commit of the quiet span.
        let quiet = (2..limit + 10).map(|at| (at, OTHER));
        let head = signed(0, std::iter::once((1, PLACE)).chain(quiet).chain([(1 << 20, PLACE)]), 1 << 20);
        assert_eq!(commits(&head, 1, 1 << 20).unwrap(), [1 << 20], "the place was quiet for a million versions");
        assert_eq!(commits(&head, 0, 1 << 20).unwrap(), [1, 1 << 20], "the start is excluded and the end included");
        assert!(commits(&head, 1, (1 << 20) - 1).unwrap().is_empty(), "a full window can hold no change of the place");
    }

    fn at(version: u64) -> WriterChangeCursor { WriterChangeCursor::commit(Version(version)) }

    fn lost(through: u64, reason: LossReason) -> Option<LostHistory> { Some(LostHistory { through: Version(through), reason }) }

    #[test]
    fn only_the_exact_statement_passes_a_loss_and_the_refusal_names_it() {
        let head = signed(4, [(7, PLACE)], 9);
        let judged = |after, stated| judged_after(&head, head.named_line(), at(after), Version(9), stated);
        let owed = lost(4, LossReason::Unsigned);
        for stated in [None, lost(3, LossReason::Unsigned), lost(5, LossReason::Unsigned), lost(4, LossReason::BelowFloor), lost(4, LossReason::Inherited), lost(4, LossReason::Erased)] {
            let refused = judged(1, stated).unwrap_err();
            assert_eq!((refused.code.clone(), LostHistory::of_anomaly(&refused)), (crate::errors::CHANGES_UNSIGNED, owed), "{stated:?}");
        }
        assert_eq!(judged(1, owed).unwrap(), at(4), "a change after the loss is judged");
        assert_eq!(judged(4, None).unwrap(), at(4));
        let refused = judged(4, owed).unwrap_err();
        assert_eq!((refused.code.clone(), LostHistory::of_anomaly(&refused)), (crate::errors::NOTHING_LOST, None),
            "history that can be judged is never given up");
    }

    #[test]
    fn a_loss_is_stated_only_beside_an_effect() {
        let submit = |ops| Submit {
            database_id: [7; 32], retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), guards: vec![], ops,
            alternative: None, within: None, fence_lineage: None, blinding: None,
        };
        let advance = Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Advance {
            interest: uuid::Uuid::from_u128(1), place: b"p".to_vec(), event: uuid::Uuid::from_u128(2), through: Version(3),
            lost: lost(2, LossReason::Inherited),
        });
        let effect = Mutation::Reaction(ReactionMutation::Withdraw { id: uuid::Uuid::from_u128(9), owed: OwedWork::Refuse });
        assert!(gated_edits(&submit(vec![advance.clone()])).is_err());
        assert_eq!(gated_edits(&submit(vec![advance, effect])).unwrap().len(), 1);
    }

    #[test]
    fn a_range_over_the_limit_passes_in_parts_that_neither_skip_nor_repeat_a_commit() {
        let limit = ChangeLimits::default().event_limit() as u64;
        let head = signed(0, (1..=limit + 1).map(|at| (at, PLACE)), limit + 1);
        assert_eq!(commits(&head, 0, limit).unwrap().len() as u64, limit, "exactly the limit passes");
        let refused = commits(&head, 0, limit + 1).unwrap_err();
        assert_eq!(refused.kind, Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(LimitKind::RowCount)));
        let parts = [(0, limit / 2), (limit / 2, limit + 1)].map(|(after, through)| commits(&head, after, through).unwrap());
        assert_eq!(parts.concat(), (1..=limit + 1).collect::<Vec<_>>());
    }

    #[test]
    fn a_named_edit_requires_the_commit_even_beside_an_erased_one() {
        use firing_sources_step::{may_count_as_erased, series_edit};
        assert_eq!(series_edit(None, false, false), None);
        let erased = series_edit(None, false, true);
        assert!(may_count_as_erased(erased.unwrap()));
        assert_eq!(series_edit(erased, false, false), erased);
        let named = series_edit(None, true, false);
        for order in [series_edit(erased, true, false), series_edit(named, false, true), series_edit(None, true, true)] {
            assert_eq!(order, Some(Names::Place));
            assert!(!may_count_as_erased(order.unwrap()));
        }
    }

    #[test]
    fn a_series_is_judged_from_the_edits_that_the_head_retains() {
        use rtdb_typed::{instant::Sample, model::TableName};

        let keys = rtdb_keys::memory::lineage_keys();
        let name = TableName::new("app", "jobs").unwrap();
        let edit = |place: &[u8], id: &[u8], op| Edit {
            table: name.clone(), place: place.to_vec(), series_id: id.to_vec(), op, key_payload: Vec::new(), label: b"l".to_vec(),
        };
        let sample = Sample {
            at_micros: 4, accepted_micros: Some(1), expires_after_micros: None, expires_micros: None, value: b"v".to_vec(),
            label: b"l".to_vec(), units: [b"unit".to_vec()].into(),
        };
        let mut series = InstantSeriesManifest::default();
        // Two edits of one commit are one source, and another place or table is none.
        series.record_edits(Version(2), &[edit(b"p", b"a", Op::Put(sample)), edit(b"p", b"b", Op::Point(5))]);
        series.record_edits(Version(3), &[edit(b"q", b"a", Op::Point(5))]);
        series.record_edits(Version(4), &[Edit { table: TableName::new("app", "others").unwrap(), ..edit(b"p", b"a", Op::Point(5)) }]);
        series.record_edits(Version(6), &[edit(b"p", b"b", Op::Span { from: 1, to: None })]);
        let commits = |series: &InstantSeriesManifest, range, after, through, limit| {
            changed_series(series, &keys, &table(), b"p", range, Version(after), Version(through), limit)
                .map(|commits| commits.into_iter().map(|(at, _)| at.0).collect::<Vec<_>>())
        };
        assert_eq!(commits(&series, None, 0, 9, 2).unwrap(), [2, 6], "exactly the limit passes");
        assert_eq!(commits(&series, None, 2, 6, 2).unwrap(), [6], "the start is excluded and the end included");
        assert!(commits(&series, None, 2, 5, 0).unwrap().is_empty(), "a quiet range costs nothing of the limit");
        assert!(commits(&series, None, 6, 6, 2).unwrap().is_empty());
        assert_eq!(commits(&series, None, 0, 9, 1).unwrap_err().kind,
            Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(LimitKind::RowCount)));
        let only_b = keys.row_coordinate(&table(), &edit(b"p", b"b", Op::Point(0)).row_key());
        let range = KeyHashRange::new(only_b, u64::from(only_b) + 1);
        assert_eq!(commits(&series, range, 0, 9, 2).unwrap(), [2, 6]);
        let only_a = keys.row_coordinate(&table(), &edit(b"p", b"a", Op::Point(0)).row_key());
        assert_eq!(commits(&series, KeyHashRange::new(only_a, u64::from(only_a) + 1), 0, 9, 2).unwrap(), [2]);

        let series = series.rewrite_excluding(&[rtdb_value::unit_digest::UnitDigest::of(b"unit")].into()).unwrap();
        assert_eq!(commits(&series, None, 0, 9, 2).unwrap(), [2, 6], "an erased sample leaves its commit named");
        assert_eq!(commits(&series, KeyHashRange::new(only_a, u64::from(only_a) + 1), 0, 9, 2).unwrap(), [2], "in each range");
        let other = |place: &[u8]| changed_series(&series, &keys, &table(), place, None, Version(0), Version(9), 2).unwrap();
        assert_eq!(other(b"p")[0], (Version(2), Names::Place), "its other edit still names the place");
        assert_eq!(other(b"q"), [(Version(2), Names::Table), (Version(3), Names::Place)], "the erased edit can be of any place");
    }

    #[test]
    fn a_ranged_interest_counts_only_the_rows_it_selects() {
        let head = signed(0, [(1, PLACE)], 1);
        let count = |start, end| changed_commits(head.index(), &table(), PLACE, KeyHashRange::new(start, end), Version(0), Version(1), 1)
            .unwrap().len();
        assert_eq!((count(0, 1), count(1, 2), count(0, 9)), (0, 1, 1));
    }

    #[test]
    fn missing_history_is_refused_and_never_reads_as_a_range_without_a_change() {
        let head = signed(4, [(7, PLACE)], 9);
        let from = |after| require_signed(&head, after);
        for after in [WriterChangeCursor::commit(Version(3)), WriterChangeCursor::event(Version(4), [1; 32])] {
            let refused = from(after).unwrap_err();
            assert_eq!((refused.code, refused.kind), (crate::errors::CHANGES_UNSIGNED, Kind::NotFound(NotFoundKind::IncompleteHistory)));
        }
        from(WriterChangeCursor::commit(Version(4))).unwrap();
        from(WriterChangeCursor::event(Version(5), [1; 32])).unwrap();
        assert!(commits(&head, 3, 6).unwrap().is_empty(), "the postings alone cannot tell missing from empty");
    }
}
