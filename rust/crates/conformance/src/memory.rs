use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_embedded::Directory as EmbeddedDirectory;
use rtdb_typed_memory::durable::LocalDatabase;
use rtdb_typed_memory::memory::{CursorPin, ForkShare, IndexedSealedChanges, MemoryDatabase, SubmitOrder, WitnessChanges};
use rtdb_history::{history_pin::{FeedPinRequest, feed_pin_name}, row_deadline::RowRange};
use rtdb_typed::{
    changes::{ChangeCursor, ChangeLimits, Changes, HeldFeed, lanes::LaneCount},
    erase::binding::{MemberSubjectPosition, SubjectPage},
    errors::{INVALID_PREDICATE, UNKNOWN_TABLE},
    filter::Predicate,
    interest::{IndexedSelection, Selection},
    model::TableName,
    place_census::{Request, Start},
    query::{Answer, Query},
    reservation::Order,
    submit::reaction::{ReactionAddress, ReactionDebtSelection, ReactionFiring},
    submit::{Evidence, GlobalRef, Submit, global_changes},
};
use rtdb_value::{
    coord::{Cut, DatabaseId, LogId, Version},
    labels::{DecisionVisibility, ReaderScope},
    place::{place_key_range, split_key},
    timestamp::Timestamp,
};

use crate::{Batch, CensusPage, Change, Database, Decision, Due, Interest, InterestEvents, ReactionDue, ReactionLane, Read, ReadAnswer, Receipt, Result, Runner, SealedWindow};

/// The one principal that submits, holds and enrolls in the embedded runner.
const PRINCIPAL: [u8; 32] = [9; 32];

/// Both schedules drop the writer after each mutation and recorded read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reopen {
    Wal,
    Checkpoint,
}

/// LocalDatabase owns one unsealed root. Family and terminal lifecycle
/// transitions require the native family runner or a hosted deployment.
pub fn standalone_exclusion(vector: &crate::Vector) -> Option<&'static str> {
    use crate::Operation;
    vector.operation.iter().find_map(|check| match &check.operation {
        Operation::Fork { .. } | Operation::MintBoundUnit { .. }
        | Operation::FamilySubjectPage { .. } => Some("linked family"),
        Operation::Seal | Operation::SealedIndexedChanges { .. } => Some("terminal seal"),
        _ => None,
    })
}

struct Directory {
    path: std::path::PathBuf,
    schedule: Reopen,
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Directory {
    fn open(&self, now: Timestamp) -> Result<LocalDatabase> {
        Ok(LocalDatabase::open(EmbeddedDirectory::new(&self.path), [1; 16], [7; 32], || now)?)
    }

    /// The detached parent is used only for observations. Replace it with
    /// what was actually recovered, even for refusals and stationary cuts.
    fn recover(&self, mut writer: LocalDatabase, parent: &mut MemoryDatabase, now: Timestamp) -> Result<()> {
        if self.schedule == Reopen::Checkpoint {
            writer.checkpoint(|| now)?;
        }
        // Physical settlement can date a new receipt at the checkpoint barrier.
        let image = writer.snapshot()?.export_full_snapshot_bytes()?;
        drop(writer);
        *parent = self.open(now)?.snapshot()?;
        if parent.export_full_snapshot_bytes()? != image {
            return Err("reopen changed retained state, receipts or evidence".into());
        }
        Ok(())
    }
}

/// Owns the fixture's parent and optional fork on the caller's task.
pub struct Memory {
    parent: MemoryDatabase,
    directory: Option<Directory>,
    fork: Option<MemoryDatabase>,
    now: Timestamp,
    cursors: BTreeMap<u64, CursorPin>,
}

impl Memory {
    pub fn new(parent: MemoryDatabase) -> Self {
        let now = parent.cut().system_time;
        Self {
            parent,
            directory: None,
            fork: None,
            now,
            cursors: BTreeMap::new(),
        }
    }

    pub fn reopening(schedule: Reopen) -> Result<Self> {
        let path = std::env::temp_dir().join(format!("rtdb-vectors-{}", uuid::Uuid::new_v4()));
        let writer = LocalDatabase::create(EmbeddedDirectory::new(&path), [1; 16], [7; 32])?;
        let directory = Directory { path, schedule };
        let mut runner = Self::new(writer.snapshot()?);
        runner.directory = Some(directory);
        Ok(runner)
    }

    fn fire(&mut self, through: Timestamp) -> Result<()> {
        if self.parent.is_terminal() { return Ok(()); }
        if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            writer.fire_due_deadlines(through)??;
            dir.recover(writer, &mut self.parent, self.now)
        } else {
            Ok(self.parent.fire_due_deadlines(through)?)
        }
    }

    /// One disclosed event per page, including across WAL and checkpoint reopens.
    fn pending(&mut self, rows: RowRange<'_>) -> Result<Vec<rtdb_history::row_deadline::FiredRow>> {
        use rtdb_typed::pending::PendingScope;
        use rtdb_typed_memory::memory::pending::PendingOutcome;
        let mut after: Option<Vec<u8>> = None;
        let mut dues = Vec::new();
        let mut previous = None;
        loop {
            let answer = self.parent.pending_deadlines(PendingScope::of_rows(rows), after.as_deref(), 1, self.now)?;
            let PendingOutcome::Page(page) = answer else { return Err("unexpected pending restore".into()) };
            if page.cut.through() != Some(self.parent.cut()) || page.terminal != self.parent.is_terminal()
                || page.last_restore != self.parent.restore_history().next_back()
                || page.inherited_restore != self.parent.inherited_restore().map(|link| link.span())
                || page.dues.len() > 1 || (page.next.is_some() && page.dues.is_empty())
            {
                return Err("invalid pending frontier".into());
            }
            for due in page.dues {
                if !rows.contains(&due.row) || previous.as_ref().is_some_and(|prior| *prior >= due.key()) {
                    return Err("pending rows escaped their selection or did not advance".into());
                }
                previous = Some(due.key());
                dues.push(due);
            }
            let Some(token) = page.next else { return Ok(dues) };
            after = Some(token);
            if let Some(dir) = &self.directory {
                self.parent = dir.open(self.now)?.snapshot()?;
            }
        }
    }

    fn submit_named(
        &mut self, database: Database, batch: &Batch, retry_key: rtdb_value::retry_identity::RetryIdentity,
    ) -> Result<Decision> {
        self.now = self.now.max(batch.at);
        let db = match database {
            Database::Parent => &mut self.parent,
            Database::Fork => self.fork.as_mut().ok_or("fork was not opened")?,
        };
        let id = DatabaseId(db.cut().basis.database_id());
        let request = Submit {
            fence_lineage: batch.fence_lineage(),
            blinding: None,
            database_id: LogId::of(id).bytes(),
            retry_key,
            guards: batch.guards.clone(),
            ops: batch.ops.clone(),
            alternative: batch.alternative.clone(),
            within: batch.within,
        };
        let visibility = DecisionVisibility::unrestricted();
        let mut writer = self.directory.as_ref().map(|dir| dir.open(self.now)).transpose()?;
        let evidence = if let Some(lease) = batch.generation_lease(id.0) {
            let order = match &mut writer {
                Some(local) => local.submit_with_lease(&request, PRINCIPAL, &visibility, batch.at, &lease)?,
                None => db.submit_ordered_with_erasure(&request, PRINCIPAL, &visibility, batch.at,
                    &Order { attempt: None }, None, Some(&lease)),
            };
            match order {
                SubmitOrder::Settled(evidence) => Ok(evidence),
                SubmitOrder::RecordedRefusal { cause, .. } => Ok(Evidence::Refused(cause)),
                SubmitOrder::Refused(refusal) | SubmitOrder::Conflict { refusal, .. } => Err(refusal),
                other => return Err(format!("unexpected memory ordering outcome {other:?}").into()),
            }
        } else if let Some(local) = &mut writer {
            local.submit(&request, PRINCIPAL, &visibility, batch.at)?
        } else {
            db.submit(&request, PRINCIPAL, &visibility, batch.at)
        };
        if let (Some(dir), Some(writer)) = (&self.directory, writer) {
            dir.recover(writer, db, self.now)?;
        }
        Ok(
            match evidence {
                Ok(Evidence::Applied {
                    head,
                    batch_digest,
                    adds,
                    row_deadlines,
                    branch,
                    fit_denials,
                    ..
                }) => Decision::Applied(Receipt {
                    position: head.cut.through.0,
                    digest: batch_digest,
                    time: head.time,
                    deadlines: row_deadlines,
                    branch,
                    fit_denials,
                    adds: adds.into_iter().map(|add| add.effective_delta).collect(),
                }),
                Ok(Evidence::Validated { .. }) => Decision::Validated,
                Ok(Evidence::Refused(cause) | Evidence::Unrecorded(cause)) | Err(cause) => {
                    Decision::Refused(cause)
                }
            },
        )
    }

    pub fn isolated() -> Self {
        Self::new(MemoryDatabase::create([1; 16], [7; 32]))
    }
}

impl Runner for Memory {
    async fn place_census(&mut self, table: &TableName, start: Start, limit: NonZeroUsize, hold: Option<u64>) -> Result<CensusPage> {
        let hold = hold.map(|pin| feed_pin_name(&PRINCIPAL, pin));
        let request = Request { table: table.clone(), limit, start, hold };
        let page = self.parent.place_census(request, &ReaderScope::Unrestricted).await?.page;
        Ok(CensusPage { position: page.cut.basis.position(), places: page.places, next: page.next })
    }

    async fn pin_feed(&mut self, pin: u64, after: u64, until: Timestamp) -> Result<()> {
        self.now = Timestamp(self.now.0 + 1);
        let request = FeedPinRequest { database: DatabaseId(self.parent.cut().basis.database_id()), client_id: pin, after: Version(after), until,
            class: rtdb_history::history_pin::PinClass::Read };
        let terms = rtdb_history::history_pin::PinTerms::default();
        if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            writer.pin_feed(request, &PRINCIPAL, terms, self.now)??;
            dir.recover(writer, &mut self.parent, self.now)?;
        } else {
            self.parent.pin_feed(request, &PRINCIPAL, terms, self.now)?;
        }
        Ok(())
    }

    async fn enroll_cursor(&mut self, pin: u64, after: u64) -> Result<()> {
        self.now = Timestamp(self.now.0 + 1);
        let cursor = ChangeCursor::Commit(Version(after));
        let enrolled = if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            let enrolled = writer.enroll_cursor(cursor, pin, &PRINCIPAL, self.now, None)??;
            dir.recover(writer, &mut self.parent, self.now)?;
            enrolled
        } else {
            self.parent.enroll_cursor(cursor, pin, &PRINCIPAL, self.now, None)?
        };
        if self.cursors.insert(pin, enrolled).is_some() {
            return Err("the cursor pin was already enrolled".into());
        }
        Ok(())
    }

    async fn pinned_changes(&mut self, pin: u64, after: u64, through: u64, selection: &Selection) -> Result<Vec<Change>> {
        let enrolled = self.cursors.get(&pin).ok_or("the cursor pin was not enrolled")?;
        let HeldFeed::Read(held) = self.parent.changes_held(
            enrolled, ChangeCursor::Commit(Version(after)), Some(through), ChangeLimits::default(), selection, &ReaderScope::Unrestricted,
        )? else { return Err("the cursor pin does not hold the cursor".into()) };
        let Changes::Page { groups, .. } = held.changes else { return Err("the pinned feed gave no page".into()) };
        Ok(groups.into_iter().flat_map(|group| group.events).map(|event| {
            let change = event.change;
            Change { matched: event.transition.map(|value| value.matched), place: change.place, id: change.id, before: change.before, action: change.action }
        }).collect())
    }

    async fn reaction_layout(&mut self, reaction: uuid::Uuid) -> Result<(Version, LaneCount)> {
        let read = self.parent.lookup_reaction_layout(reaction, PRINCIPAL, &ReaderScope::Unrestricted)?;
        Ok((read.layout.generation, read.layout.count))
    }

    async fn reaction_dues(&mut self, table: &TableName, reaction: uuid::Uuid, through: Timestamp) -> Result<Vec<ReactionDue>> {
        self.fire(through)?;
        let start = ReactionAddress::lane_prefix(reaction);
        let end = crate::prefix_end(&start);
        let table = table.table_ref();
        let range = RowRange { table: Some(&table), start: &start, end: end.as_deref() };
        Ok(self.pending(range)?.into_iter()
            .map(|due| ReactionDue { row_key: due.row.row_key, event: due.slot.armed.event_id })
            .collect())
    }

    async fn reaction_debt(&mut self, table: &TableName, reaction: uuid::Uuid, place: &[u8]) -> Result<crate::ReactionDebt> {
        let selection = ReactionDebtSelection::new(table.table_ref(), place, reaction).ok_or("an invalid reaction debt place")?;
        let debt = self.parent.reaction_debt(&selection, &ReaderScope::Unrestricted)?;
        Ok(crate::ReactionDebt { armed: debt.armed(), fired: debt.fired(), earliest_armed_at_micros: debt.earliest_armed_at_micros() })
    }

    async fn reaction_lane(&mut self, table: &TableName, due: &ReactionDue) -> Result<ReactionLane> {
        let firing = ReactionFiring::new(table.table_ref(), &due.row_key, due.event).ok_or("an invalid reaction firing")?;
        let lookup = self.parent.reaction_lane_for_firing(&firing, PRINCIPAL, &ReaderScope::Unrestricted)?;
        let range = lookup.lane.range();
        Ok(ReactionLane { key: lookup.key, guard: lookup.lane.guard(), range: (range.start(), range.end()) })
    }

    async fn seal(&mut self) -> Result<()> {
        if self.directory.is_some() { return Err("standalone seal".into()); }
        self.parent.seal()?;
        Ok(())
    }

    async fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> Result<SealedWindow> {
        let indexed = IndexedSelection::new(selection.clone()).ok_or("a sealed indexed window needs an indexed selection")?;
        let keys = |changes: Changes| -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            let Changes::Page { groups, .. } = changes else { return Err("the sealed window gave no page".into()) };
            Ok(groups.into_iter().flat_map(|group| group.events).map(|event| (event.change.place, event.change.id)).collect())
        };
        match self.parent.sealed_indexed_changes(
            after, None, ChangeLimits::default(), (1, &indexed), &ReaderScope::Unrestricted, 1 << 20, None, self.now,
        ).await? {
            IndexedSealedChanges::Page { changes, .. } => Ok(SealedWindow { keys: keys(changes)?, registry_changed_at: None }),
            IndexedSealedChanges::RegistryChanged { prefix, registry_pin, .. } => Ok(SealedWindow {
                keys: keys(prefix)?, registry_changed_at: Some(registry_pin.cut.basis.position()),
            }),
            IndexedSealedChanges::Restored { .. } | IndexedSealedChanges::Expired(_) => Err("the sealed window gave no page".into()),
        }
    }

    async fn release_feed_pin(&mut self, pin: u64) -> Result<()> {
        self.now = Timestamp(self.now.0 + 1);
        if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            writer.release_feed_pin(pin, &PRINCIPAL, self.now)??;
            dir.recover(writer, &mut self.parent, self.now)
        } else {
            Ok(self.parent.release_feed_pin(pin, &PRINCIPAL, self.now)?)
        }
    }

    async fn submit(&mut self, batch: &Batch) -> Result<Decision> {
        self.submit_on(Database::Parent, batch).await
    }

    async fn submit_on(&mut self, database: Database, batch: &Batch) -> Result<Decision> {
        let key = rtdb_value::retry_identity::RetryIdentity::perpetual([batch.retry.max(1); 16])?;
        self.submit_named(database, batch, key)
    }

    fn database_id(&self, database: Database) -> Result<DatabaseId> {
        let db = match database {
            Database::Parent => &self.parent,
            Database::Fork => self.fork.as_ref().ok_or("fork was not opened")?,
        };
        Ok(DatabaseId(db.cut().basis.database_id()))
    }

    fn binding_cell(&self, place: &[u8], subject: &[u8; 32]) -> Result<u64> {
        Ok(self.parent.binding_cell(place, subject))
    }

    async fn family_subject_member_page(
        &mut self,
        database: Database,
        routes: &Predicate,
        subject: [u8; 32],
        ceiling: Option<u64>,
        limit: u32,
        position: Option<MemberSubjectPosition>,
    ) -> Result<SubjectPage> {
        let db = match database {
            Database::Parent => &self.parent,
            Database::Fork => self.fork.as_ref().ok_or("fork was not opened")?,
        };
        db.family_subject_member_page(
            routes, subject, ceiling, limit, position, &ReaderScope::Unrestricted, 1 << 20, std::num::NonZeroU32::MIN,
        )
            .await
            .map_err(|error| error.reason.into())
    }

    async fn read(&mut self, database: Database, at: Option<u64>, query: &Query) -> Result<Read> {
        let queries = std::slice::from_ref(query);
        let scope = ReaderScope::Unrestricted;
        let (read, head) = if let Some(dir) = &self.directory {
            if database != Database::Parent { return Err("standalone fork read".into()); }
            let mut writer = dir.open(self.now)?;
            let read = writer.read(queries, at, &scope, 1 << 20, self.now, None).await?;
            dir.recover(writer, &mut self.parent, self.now)?;
            (read, self.parent.cut().basis.position())
        } else {
            let db = match database {
                Database::Parent => &self.parent,
                Database::Fork => self.fork.as_ref().ok_or("fork was not opened")?,
            };
            (db.read(queries, at, &scope, 1 << 20, self.now, None).await, db.cut().basis.position())
        };
        let read = match read {
            Ok(read) => read,
            Err(error) => {
                let answer = if error.reason.is(&UNKNOWN_TABLE.kind) {
                    ReadAnswer::UnknownTable
                } else if error.reason.is(&INVALID_PREDICATE.kind) {
                    ReadAnswer::InvalidQuery
                } else {
                    return Err(error.into());
                };
                return Ok(Read {
                    position: at.unwrap_or(head),
                    answer,
                    witness: None,
                    recorded_answer: None,
                    count_contributors: None,
                });
            }
        };
        let [answer]: [_; 1] = read
            .result
            .answers
            .try_into()
            .map_err(|_| "expected one answer")?;
        let count_contributors = answer.count_contributors;
        let answer = match answer.answer {
            Answer::Rows { rows, resume: None } => {
                ReadAnswer::Rows(rows.into_iter().map(|(row, _)| row).collect())
            }
            Answer::Ranked(page) if page.resume.is_none() => {
                ReadAnswer::Ranked(page.rows.into_iter().map(|((row, _), _)| row).collect())
            }
            Answer::Nearest { page, .. } if page.resume.is_none() => {
                ReadAnswer::Nearest(page.rows.into_iter().map(|((row, _), _)| row).collect())
            }
            Answer::Fused { page, .. } if page.resume.is_none() => {
                ReadAnswer::Fused(page.rows.into_iter().map(|(hit, _)| hit.row.0).collect())
            }
            Answer::Count(value) => ReadAnswer::Count(value),
            Answer::Groups(groups) => ReadAnswer::Groups(groups),
            Answer::Total { count, sums } => ReadAnswer::Total { count, sums },
            Answer::Described(description) => ReadAnswer::Described(description),
            Answer::EmptyRange { first_occupied } => ReadAnswer::EmptyRange { first_occupied },
            Answer::FirstExpiry(first) => ReadAnswer::FirstExpiry(first),
            other => return Err(format!("unexpected typed answer {other:?}").into()),
        };
        Ok(Read {
            position: read.cut.basis.position(),
            answer,
            witness: read.witnesses.into_iter().next().flatten(),
            recorded_answer: read.recorded_answers.into_iter().next().flatten(),
            count_contributors,
        })
    }

    async fn changes(
        &mut self,
        after: u64,
        through: u64,
        selection: &Selection,
    ) -> Result<Vec<Change>> {
        let Changes::Page { groups, .. } = self.parent.changes(
            ChangeCursor::Commit(Version(after)),
            Some(through),
            ChangeLimits::default(),
            selection,
            &ReaderScope::Unrestricted,
        )?
        else {
            return Err("the change feed gave no page".into());
        };
        groups
            .into_iter()
            .flat_map(|group| group.events)
            .map(|event| {
                let change = event.change;
                if event.transition.is_some() && event.transition != change.transition(
                    selection, rtdb_typed::filter::ValidSelect::All, event.receipt.commit, 0,
                    &event.receipt.ordinal.get().to_be_bytes(),
                ) {
                    return Err("misbound embedded change transition".into());
                }
                Ok(Change { matched: event.transition.map(|value| value.matched), place: change.place, id: change.id, before: change.before, action: change.action })
            })
            .collect()
    }

    async fn interest_events(&mut self, after: u64, through: u64, interest: &Interest) -> Result<InterestEvents> {
        let scope = ReaderScope::Unrestricted;
        let registration = match interest {
            Interest::Selection(selection) => {
                let indexed = IndexedSelection::new(selection.clone()).ok_or("a live selection interest must be indexed")?;
                self.parent.register_indexed_interest(indexed, ChangeCursor::Commit(Version(after)), &scope, 1 << 20, self.now, true).await?
            }
            Interest::HeldAnswer { sealed, recipe } => self.parent.register_held_witness(sealed, recipe.as_deref(), &scope, true)?,
        };
        let mut observed = InterestEvents::default();
        let mut cursor = ChangeCursor::Commit(Version(after));
        let mut drained = false;
        for _ in 0..64 {
            match self.parent.positioned_witness_changes(&registration, cursor, ChangeLimits::default(), &scope, self.now)? {
                WitnessChanges::Invalidated(at) => {
                    observed.invalidated = Some(at.0);
                    return Ok(observed);
                }
                WitnessChanges::Page(Changes::Restored { .. }) => return Err("unexpected restore in an interest feed".into()),
                WitnessChanges::Page(Changes::Expired(_)) => return Err("an interest feed ended before its cursor".into()),
                WitnessChanges::Page(Changes::Page { cursor: next, groups, range_completeness, .. }) => {
                    for group in groups {
                        for event in group.events {
                            let change = event.change;
                            observed.events.push((group.at.0, Change {
                                matched: event.transition.map(|value| value.matched), place: change.place, id: change.id, before: change.before, action: change.action,
                            }));
                        }
                    }
                    for range in range_completeness {
                        let through = observed.ranges.entry(range.start).or_default();
                        *through = (*through).max(range.complete_through.0);
                    }
                    let complete = next.ordinal().is_none() && next.version().0 >= through;
                    if drained && next == cursor {
                        return Ok(observed);
                    }
                    drained = complete;
                    cursor = next;
                }
            }
        }
        Err("the interest feed did not settle".into())
    }

    async fn global_changes(&mut self, keys: &BTreeSet<Vec<u8>>, resume: Option<global_changes::Cursor>) -> Result<global_changes::Page> {
        Ok(self.parent.named_global_changes(keys, resume, &ReaderScope::Unrestricted)?)
    }

    async fn global_generations(&mut self, at: u64, records: &[GlobalRef]) -> Result<Vec<(GlobalRef, Option<Version>)>> {
        let cut = Cut::new(self.parent.cut().basis.database_id(), at);
        let result = self.parent.global_generations_at(cut, records, &ReaderScope::Unrestricted)?;
        assert_eq!(result.cut.basis, cut);
        Ok(result.entries)
    }

    async fn dues(
        &mut self,
        table: &TableName,
        place: &[u8],
        through: Timestamp,
    ) -> Result<Vec<Due>> {
        self.fire(through)?;
        let (start, end) = place_key_range(place).ok_or("invalid place in due range")?;
        let table = table.table_ref();
        let range = RowRange {
            table: Some(&table),
            start: &start,
            end: end.as_deref(),
        };
        self.pending(range)?
            .into_iter()
            .map(|due| {
                let (place, id) = split_key(&due.row.row_key).ok_or("invalid due key")?;
                Ok(Due {
                    place: place.to_vec(),
                    id: id.to_vec(),
                    role: due.role,
                })
            })
            .collect()
    }

    async fn await_coverage(&mut self, query: &Query, _: Timestamp) -> Result<()> {
        let read = self.read(Database::Parent, None, query).await?;
        let ReadAnswer::Described(description) = read.answer else {
            return Err("expected Describe".into());
        };
        if !matches!(description.staged.as_slice(), [stage] if stage.coverage.complete()) {
            return Err(format!(
                "expected complete coverage, received {:?}",
                description.staged
            )
            .into());
        }
        Ok(())
    }

    async fn wait_until(&mut self, time: Timestamp) -> Result<()> {
        self.now = self.now.max(time);
        if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            writer.witness_time(time)?;
            dir.recover(writer, &mut self.parent, self.now)?;
        } else {
            self.parent.witness_time(time);
        }
        if let Some(fork) = &mut self.fork {
            fork.witness_time(time);
        }
        Ok(())
    }

    async fn raise_floor(&mut self, through: u64) -> Result<rtdb_history::history_pin::RaisedFloor<u64>> {
        let raised = if let Some(dir) = &self.directory {
            let mut writer = dir.open(self.now)?;
            let result = writer.reclaim(Version(through))??;
            dir.recover(writer, &mut self.parent, self.now)?;
            result
        } else {
            self.parent.reclaim(Version(through))?
        };
        Ok(rtdb_history::history_pin::RaisedFloor { floor: raised.floor.basis.position(), clamp: raised.clamp })
    }

    async fn fork(&mut self, at: u64) -> Result<()> {
        if self.directory.is_some() { return Err("standalone fork".into()); }
        self.fork = Some(self.parent.fork([2; 16], at, [8; 32], ForkShare::Branch(None))?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, Decision, Memory, Reopen, Result, Runner, Timestamp};
    use crate::vectors::{Fixture, HERE, row, table_unit};
    use rtdb_typed::submit::{Mutation, Refusal};
    use rtdb_value::retry_identity::RetryIdentity;

    async fn bounded(mut runner: Memory) -> Result<Vec<Decision>> {
        let fixture = Fixture { epoch: Timestamp(0) };
        let table = fixture.def("bounded");
        let schema = fixture.batch(1, vec![Mutation::Define(table.clone())]);
        let defined = runner.submit(&schema).await?;
        assert!(matches!(defined, Decision::Applied(_)));
        let write = |body: &str, time: i64| {
            let mut record = row(HERE, 1, body);
            record.units.insert(table_unit("bounded"));
            let mut batch = fixture.batch(2, vec![Mutation::Put { table: table.table.clone(), row: record }]);
            batch.at = Timestamp(time);
            batch
        };
        let key = RetryIdentity::bounded(Timestamp(3_000_000), [9; 24])?;
        let submit = |db: &mut Memory, body: &str, at| db.submit_named(Database::Parent, &write(body, at), key.clone());
        let first = submit(&mut runner, "first", 2_000_000)?;
        let Decision::Applied(receipt) = &first else { return Err("bounded write did not commit".into()) };
        let initial_position = receipt.position;
        runner.wait_until(Timestamp(2_999_999)).await?;
        let replay = submit(&mut runner, "first", 4_000_000)?;
        assert_eq!(replay, first);
        let conflict = submit(&mut runner, "other", 4_000_000)?;
        assert_eq!(conflict, Decision::Refused(Refusal::KeyConflict));
        // The commit stamp has crossed the horizon, but the witness has not.
        let unused = RetryIdentity::bounded(Timestamp(3_000_000), [10; 24])?;
        let later = write("later", 4_000_000);
        let fresh = runner.submit_named(Database::Parent, &later, unused.clone())?;
        let Decision::Applied(newer) = &fresh else { return Err("unused key expired on an assigned stamp".into()) };
        let position = newer.position;
        assert!(position > initial_position);
        assert_eq!(newer.time, Some(Timestamp(4_000_000)));
        assert_eq!(runner.parent.storage_witness(), Some(Timestamp(2_999_999)));
        assert_eq!(runner.submit_named(Database::Parent, &later, unused.clone())?, fresh);
        assert_eq!(submit(&mut runner, "first", 4_000_000)?, first);
        runner.wait_until(Timestamp(3_000_000)).await?;
        assert_eq!(runner.submit_named(Database::Parent, &later, unused)?, Decision::Refused(Refusal::KeyExpired));
        let expired = submit(&mut runner, "first", 4_000_000)?;
        assert_eq!(expired, Decision::Refused(Refusal::KeyExpired));
        runner.wait_until(Timestamp(1)).await?;
        let changed = submit(&mut runner, "other", 4_000_000)?;
        assert_eq!(changed, expired);
        let perpetual = runner.submit(&schema).await?;
        assert_eq!(perpetual, defined);
        assert_eq!(runner.parent.cut().basis.position(), position);
        Ok(vec![defined, first, replay, conflict, fresh, expired, changed, perpetual])
    }

    #[tokio::test]
    async fn the_witnessed_horizon_survives_reopen_and_clock_regression() -> Result<()> {
        let reference = bounded(Memory::isolated()).await?;
        for schedule in [Reopen::Wal, Reopen::Checkpoint] {
            let actual = bounded(Memory::reopening(schedule)?).await?;
            assert_eq!(actual, reference, "{schedule:?}");
        }
        Ok(())
    }
}
