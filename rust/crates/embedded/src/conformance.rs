use crate::directory::Directory as EmbeddedDirectory;
use rtdb_conformance::{run, vectors};
use crate::{engine::{Engine, inline}, local::Local};
use rtdb_adapter_feeds::{feeds::{capture_indexed_interest, read_sealed_registry_window}, read_files::DatabaseFiles};
use crate::decision_log::OpenLog;
use rtdb_fold_persisted::sections::HistoryFloorRaised;
use rtdb_storage_encoding::schema::Framed;
use rtdb_schema::errors::{INVALID_PREDICATE, UNKNOWN_TABLE};
use rtdb_value::errors::ROW_PAGE_UNBOUNDED;
use rtdb_client_api::{
    DatabaseId, RetryIdentity, Version, changes::{ChangeCursor, ChangeLimits, Changes},
    interest::{IndexedSelection, Selection}, query::Query, scope::{DecisionScope, ScopeFilter},
    submit::{Evidence, SWEEP_PRINCIPAL},
};
use rtdb_value::timestamp::Timestamp;

use rtdb_conformance::{Batch, Change, Database, Decision, InterestEvents, Read, ReadAnswer, Receipt, Result, Runner, SealedWindow};

/// The one principal that submits, holds and enrolls in the embedded runner.
const PRINCIPAL: [u8; 32] = [9; 32];

/// Both schedules drop the writer after each mutation and recorded read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reopen {
    Wal,
    Checkpoint,
}

/// Local owns one unsealed root. Family and terminal lifecycle
/// transitions require the native family runner or a hosted deployment.
pub fn standalone_exclusion(vector: &rtdb_conformance::Vector) -> Option<&'static str> {
    use rtdb_conformance::Operation;
    vector.operation.iter().find_map(|check| match &check.operation {
        Operation::Fork { .. } => Some("linked family"),
        Operation::Seal | Operation::SealedIndexedChanges { .. } => Some("terminal seal"),
        _ => None,
    })
}

struct Directory {
    path: tempfile::TempDir,
    schedule: Reopen,
}

impl Directory {
    fn open(&self) -> Result<Local> {
        let effects = rtdb_effects::system::effects();
        let log = EmbeddedDirectory::new(self.path.path().join("db"), effects.clone()).open([1; 16], [7; 32])?;
        Ok(Local::from_log(log, [1; 16], [7; 32], crate::local::DEFAULT_IMAGE_LIMIT, &effects)?)
    }

    /// The detached parent is used only for observations. Replace it with
    /// what was actually recovered, even for refusals and stationary cuts.
    fn recover(&self, mut writer: Local, parent: &mut Engine) -> Result<()> {
        if self.schedule == Reopen::Checkpoint {
            writer.checkpoint()?;
        }
        let before = writer.snapshot()?;
        drop(writer);
        *parent = self.open()?.snapshot()?;
        if parent.cut() != before.cut() || parent.commits != before.commits
            || parent.retained_floor() != before.retained_floor() || parent.storage_witness() != before.storage_witness()
            || parent.head().erasure_fingerprint() != before.head().erasure_fingerprint()
            || parent.head().meta.pin_register(&[], None) != before.head().meta.pin_register(&[], None)
        {
            return Err("reopen changed the committed prefix or its registers".into());
        }
        Ok(())
    }
}

/// Owns the fixture's parent and optional fork on the caller's task.
pub struct CoreRunner {
    parent: Engine,
    heads: imbl::OrdMap<u64, rtdb_fold_persisted::HeadState>,
    directory: Option<Directory>,
    fork: Option<Engine>,
    sealed: Option<Engine>,
    now: Timestamp,
}

impl CoreRunner {
    pub fn new(parent: Engine) -> Self {
        let now = parent.cut().system_time;
        Self {
            heads: Default::default(),
            parent,
            directory: None,
            fork: None,
            sealed: None,
            now,
        }
    }

    pub fn reopening(schedule: Reopen) -> Result<Self> {
        let path = tempfile::tempdir()?;
        let effects = rtdb_effects::system::effects();
        let writer = Local::create(EmbeddedDirectory::new(path.path().join("db"), effects.clone()), [1; 16], [7; 32], crate::local::DEFAULT_IMAGE_LIMIT, &effects)?;
        let directory = Directory { path, schedule };
        let mut runner = Self::new(writer.snapshot()?);
        runner.directory = Some(directory);
        Ok(runner)
    }

    fn submit_named(
        &mut self, database: Database, batch: &Batch, retry_key: RetryIdentity,
    ) -> Result<Decision> {
        if self.sealed.is_some() { return Err("sealed history".into()); }
        self.now = self.now.max(batch.at);
        let db = match database {
            Database::Parent => &mut self.parent,
            Database::Fork => self.fork.as_mut().ok_or("fork was not opened")?,
        };
        let id = DatabaseId(db.cut().basis.database_id());
        let request = batch.request(id, retry_key);
        let visibility = DecisionScope::unrestricted();
        let mut writer = self.directory.as_ref().map(|dir| dir.open()).transpose()?;
        let evidence = if let Some(local) = &mut writer {
            local.submit(&request, PRINCIPAL, &visibility, batch.at)?.outcome
        } else {
            let evidence = db.decide(&request, PRINCIPAL, &visibility, batch.at)?;
            if database == Database::Parent { self.heads.insert(db.cut().basis.position(), db.head().clone()); }
            if db.redefined() {
                for activation in inline(db.activations())? {
                    db.decide(&activation, SWEEP_PRINCIPAL, &visibility, batch.at)?;
                }
            }
            Ok(evidence)
        };
        if let (Some(dir), Some(writer)) = (&self.directory, writer) {
            dir.recover(writer, db)?;
        }
        if database == Database::Parent && self.directory.is_none() {
            self.heads.insert(self.parent.cut().basis.position(), self.parent.head().clone());
        }
        if database == Database::Parent && let Some(child) = &mut self.fork {
            child.inherit_erases(&self.parent)?;
        }
        Ok(
            match evidence {
                Ok(Evidence::Applied {
                    head,
                    batch_digest,
                    adds,
                    ..
                }) => Decision::Applied(Receipt {
                    position: head.cut.through.0,
                    digest: batch_digest,
                    time: head.time,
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
        Self::new(Engine::open([1; 16], [7; 32].into(), &rtdb_effects::system::effects(), crate::local::DEFAULT_IMAGE_LIMIT).unwrap())
    }
}

fn contributors(page: rtdb_read::count_contributors::Page) -> rtdb_conformance::ContributorPage {
    rtdb_conformance::ContributorPage {
        more: page.next.is_some(),
        rows: page.contributors.into_iter().map(|item| {
            let row = rtdb_schema::model::Row {
                key: rtdb_schema::model::PrimaryKey { prefix: item.place, suffix: item.id }, units: item.units, valid: item.valid, columns: item.columns, expires: None,
            };
            (row, item.occurrence.map(|occurrence| occurrence.position))
        }).collect(),
    }
}

impl Runner for CoreRunner {
    fn total_frame(live_at: Timestamp, moving_valid_time: bool) -> rtdb_client_api::query::Shape {
        rtdb_client_api::query::Shape::Total {
            index: "total".into(), group: vec![], frame: Some(rtdb_index::total::TotalFrame { live_at, moving_valid_time }),
        }
    }

    fn contributor_request(
        held: rtdb_client_api::QueryWitness, columns: std::collections::BTreeSet<String>,
        after: Option<rtdb_conformance::ContributorCursor>,
    ) -> rtdb_client_api::query::Shape {
        use rtdb_read::count_contributors::{Position, Request};
        rtdb_client_api::query::Shape::CountContributors(Request {
            witness: held, columns,
            after: after.map(|cursor| Position { key: cursor.key, valid_from: cursor.valid_from, delivered: cursor.delivered }),
        })
    }

    async fn seal(&mut self) -> Result<()> {
        if self.directory.is_some() { return Err("standalone seal".into()); }
        self.sealed = Some(self.parent.clone());
        Ok(())
    }

    async fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> Result<SealedWindow> {
        let indexed = IndexedSelection::new(selection.clone()).ok_or("a sealed indexed window needs an indexed selection")?;
        let db = self.sealed.as_ref().ok_or("unsealed history")?;
        let head = db.capture(db.cut())?;
        let files = DatabaseFiles::from(db.buffers().clone());
        let scope = ScopeFilter::Database;
        let (window, _budget) = read_sealed_registry_window(
            &head, &files, after, db.cut().basis.position(), db.retained_floor().0,
            &std::collections::BTreeMap::from([(1, indexed)]), &scope, None,
        ).await?.map_err(|_| "no sealed window")?;
        let mut keys = Vec::new();
        if let Some(rows) = window.opening.rows(1) {
            let mut cursor = ChangeCursor::Commit(Version(after));
            let end = window.through.basis.position();
            while cursor.version().0 < end || cursor.ordinal().is_some() {
                let Changes::Page { groups, cursor: next, .. } = db.changes(cursor, Some(end), ChangeLimits::default(), rows, &scope)?
                    else { return Err("the sealed window gave no page".into()) };
                if cursor == next { return Err("sealed window stalled".into()); }
                keys.extend(groups.into_iter().flat_map(|group| group.events).map(|event| (event.change.place, event.change.id)));
                cursor = next;
            }
        }
        Ok(SealedWindow { keys, registry_changed_at: window.changed.map(|pin| pin.cut.basis.position()) })
    }

    async fn submit(&mut self, batch: &Batch) -> Result<Decision> {
        let key = RetryIdentity::perpetual([batch.retry.max(1); 16])?;
        self.submit_named(Database::Parent, batch, key)
    }

    async fn read(&mut self, database: Database, at: Option<u64>, query: &Query) -> Result<Read> {
        let queries = std::slice::from_ref(query);
        let scope = ScopeFilter::Database;
        let (read, head) = if let Some(dir) = &self.directory {
            if database != Database::Parent { return Err("standalone fork read".into()); }
            let mut writer = dir.open()?;
            let read = writer.read_with_options(queries, at, &scope, 1 << 20, Default::default(), self.now, None).await?;
            dir.recover(writer, &mut self.parent)?;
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
                let answer = if error.reason.code == UNKNOWN_TABLE {
                    ReadAnswer::UnknownTable
                } else if error.reason.code == INVALID_PREDICATE || error.reason.code == ROW_PAGE_UNBOUNDED {
                    ReadAnswer::InvalidQuery
                } else {
                    return Err(error.into());
                };
                return Ok(Read {
                    position: at.unwrap_or(head),
                    answer,
                    witness: None,
                    query_witness: None,
                    count_contributors: None,
                });
            }
        };
        let [answer]: [_; 1] = read
            .result
            .answers
            .try_into()
            .map_err(|_| "expected one answer")?;
        let count_contributors = answer.count_contributors.map(contributors);
        let answer = ReadAnswer::complete(answer.answer)?;
        Ok(Read {
            position: read.cut.basis.position(),
            answer,
            witness: read.witnesses.into_iter().next().flatten(),
            query_witness: read.query_dependencies.into_iter().next().flatten(),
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
            &ScopeFilter::Database,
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
                    selection, rtdb_client_api::filter::ValidSelect::All, event.receipt.commit, 0,
                    &event.receipt.ordinal.get().to_be_bytes(),
                ) {
                    return Err("misbound embedded change transition".into());
                }
                Ok(Change { matched: event.transition.map(|value| value.matched), place: change.place, id: change.id, before: change.before, action: change.action })
            })
            .collect()
    }

    async fn interest_events(&mut self, after: u64, through: u64, selection: &Selection) -> Result<InterestEvents> {
        let scope = ScopeFilter::Database;
        let indexed = IndexedSelection::new(selection.clone()).ok_or("a live selection interest must be indexed")?;
        let db = &self.parent;
        let head = db.capture(db.cut())?;
        let files = DatabaseFiles::from(db.buffers().clone());
        let registration = capture_indexed_interest(
            &head, &files, db.stamp(Version(after)).await?, &scope, indexed, true, self.now, &false.into(),
        ).await?;
        let mut observed = InterestEvents::default();
        let invalidated = db.verdict(&registration.evidence, &scope, self.now).await?.err();
        let end = invalidated.map_or(through, |at| at.min(through));
        let mut cursor = ChangeCursor::Commit(Version(after));
        if let Some(rows) = registration.rows() {
            while cursor.version().0 < end || cursor.ordinal().is_some() {
                let Changes::Page { cursor: next, groups, range_completeness, .. } = db.changes(
                    cursor, Some(end), ChangeLimits::default(), rows, &scope,
                )? else { return Err("an interest feed ended before its cursor".into()) };
                if cursor == next { return Err("the interest feed stalled".into()); }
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
                cursor = next;
            }
        }
        observed.invalidated = invalidated.filter(|at| *at <= through);
        Ok(observed)
    }

    async fn await_coverage(&mut self, query: &Query, _: Timestamp) -> Result<()> {
        let read = self.read(Database::Parent, None, query).await?;
        let ReadAnswer::Described(description) = read.answer else {
            return Err("expected Describe".into());
        };
        if !description.staged.iter().all(|stage| stage.coverage.complete()) {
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
            let mut writer = dir.open()?;
            writer.witness_time(time)?;
            dir.recover(writer, &mut self.parent)?;
        } else {
            self.parent.state.fold_control(|head| Ok(head.witnessed(time)))?;
        }
        if let Some(fork) = &mut self.fork {
            fork.state.fold_control(|head| Ok(head.witnessed(time)))?;
        }
        Ok(())
    }

    async fn raise_floor(&mut self, through: u64) -> Result<rtdb_client_api::RaisedFloor<rtdb_client_api::Cut>> {
        let raised = if let Some(dir) = &self.directory {
            let mut writer = dir.open()?;
            let result = writer.reclaim(Version(through))??;
            dir.recover(writer, &mut self.parent)?;
            result
        } else {
            let db = &mut self.parent;
            let birth = self.fork.as_ref().and_then(|fork| fork.head().meta.birth_edge()).map(|edge| edge.frontier.0);
            let raised = db.plan_floor(Version(through), birth)?;
            let section = Framed::encode(&HistoryFloorRaised { position: raised.floor.basis.version(), time: raised.floor.system_time.0 })?;
            db.state.fold_control(|meta| meta.fold_control(&section, meta.head().basis.position()))?;
            raised
        };
        Ok(raised.into())
    }

    async fn fork(&mut self, at: u64) -> Result<()> {
        if self.directory.is_some() { return Err("standalone fork".into()); }
        let parent = &self.parent;
        parent.stamp(Version(at)).await?;
        let source = self.heads.get(&at).ok_or("fork needs the retained parent head")?;
        let child = Engine::open([2; 16], [8; 32].into(), &rtdb_effects::system::effects(), crate::local::DEFAULT_IMAGE_LIMIT)?;
        self.fork = Some(parent.fork_at(source, child, at)?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Database, Decision, CoreRunner, Reopen, Result, Runner, Timestamp};
    use rtdb_conformance::bounded_request;
    use rtdb_client_api::submit::Refusal;
    use rtdb_client_api::RetryIdentity;

    async fn bounded(mut runner: CoreRunner) -> Result<Vec<Decision>> {
        let (schema, _) = bounded_request("first", Timestamp(2_000_000));
        let defined = runner.submit(&schema).await?;
        assert!(matches!(defined, Decision::Applied(_)));
        let write = |body: &str, time| bounded_request(body, Timestamp(time)).1;
        let key = RetryIdentity::bounded(Timestamp(3_000_000), [9; 24])?;
        let submit = |db: &mut CoreRunner, body: &str, at| db.submit_named(Database::Parent, &write(body, at), key.clone());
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
        let reference = bounded(CoreRunner::isolated()).await?;
        for schedule in [Reopen::Wal, Reopen::Checkpoint] {
            let actual = bounded(CoreRunner::reopening(schedule)?).await?;
            assert_eq!(actual, reference, "{schedule:?}");
        }
        Ok(())
    }
}

#[tokio::test]
async fn shared_core_without_reopen() {
    for vector in vectors::<CoreRunner>(Timestamp(10_000_000)) {
        run(&mut CoreRunner::isolated(), &vector)
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
    }
}

/// Each case has a directory of its own and mostly waits for its disk, so several threads share the cases.
#[cfg(test)]
fn recovers_the_shared_contract(schedule: Reopen) {
    const THREADS: usize = 8;
    let share = |thread: usize| {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let (mut exercised, mut failed) = (0, Vec::new());
        for vector in vectors::<CoreRunner>(Timestamp(10_000_000)).iter().skip(thread).step_by(THREADS) {
            if let Some(reason) = standalone_exclusion(vector) {
                eprintln!("{} excluded from {schedule:?}: {reason}", vector.name);
                continue;
            }
            let case = || runtime.block_on(run(&mut CoreRunner::reopening(schedule).unwrap(), vector));
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(case)) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failed.push(format!("{}: {error}", vector.name)),
                Err(_) => failed.push(format!("{}: panicked", vector.name)),
            }
            if !vector.setup.is_empty() || vector.operation.iter()
                .any(|step| !matches!(&step.operation, rtdb_conformance::Operation::Evolution { .. }))
            {
                exercised += 1;
            }
        }
        (exercised, failed)
    };
    let shares: Vec<(usize, Vec<String>)> = std::thread::scope(|scope| {
        let shares: Vec<_> = (0..THREADS).map(|thread| scope.spawn(move || share(thread))).collect();
        shares.into_iter().map(|share| share.join().unwrap()).collect()
    });
    let failed: Vec<&String> = shares.iter().flat_map(|(_, failed)| failed).collect();
    assert!(failed.is_empty(), "{schedule:?}: {failed:#?}");
    assert!(shares.iter().map(|(exercised, _)| exercised).sum::<usize>() > 0);
}

#[test]
fn standalone_recovers_the_shared_contract_from_its_log() { recovers_the_shared_contract(Reopen::Wal); }

#[test]
fn standalone_recovers_the_shared_contract_from_its_checkpoints() { recovers_the_shared_contract(Reopen::Checkpoint); }
