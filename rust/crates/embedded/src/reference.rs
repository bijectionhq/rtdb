//! Test peers for differential scenarios. Only logical observations cross this boundary.
use std::{io, path::PathBuf};

use rtdb_domain::{scope::{DecisionScope, ScopeFilter}, table_versions::{ObservedVersions, VersionExpectation, VersionRefusal}};
use rtdb_history::{archive, history_pin::{FeedPinRequest, PinRegister, PinTerms}};
use crate::directory::Directory;
use rtdb_query::sections::read::{AnswerWitness, ReadRefusal, ReadResult, WorkClock};
use crate::{engine::{Engine, ReadOptions, inline, invalid}, local::Local};
use crate::decision_log::OpenLog;
use rtdb_tx::transact::TransactState;
use rtdb_fold_persisted::{HeadState, history::restore::Restore};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_read::{filter::WitnessSelection, summary_witness::SummaryWitness};
use rtdb_changes::{
    changes::{ChangeCursor, ChangeLimits, Changes},
    interest::Selection,
};
use rtdb_read::{
    query::Query,
    query_witness::QueryWitness,
};
use rtdb_submit::submit::{Evidence, Refusal, Submit};
use rtdb_history::replication::observation;
use rtdb_storage_encoding::{coord::{TimedCut, Version}, hash::Digest};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};

#[derive(Clone)]
pub struct Model(Engine, imbl::OrdMap<u64, HeadState>);
pub struct Watch(WitnessEvidence<WitnessSelection, SummaryWitness>);

pub struct Page {
    pub cut: TimedCut,
    pub result: ReadResult,
    pub query_dependencies: Vec<Option<QueryWitness>>,
}

impl Page {
    fn answered(read: crate::engine::Page) -> Self {
        Self { cut: read.cut, result: read.result, query_dependencies: read.query_dependencies }
    }
}

impl Model {
    #[allow(clippy::expect_used)]
    pub fn create(id: [u8; 16], key: Digest) -> Self {
        let db = Engine::open(id, key.into(), &rtdb_effects::system::effects(), crate::local::DEFAULT_IMAGE_LIMIT).expect("open test database");
        let mut model = Self(db, Default::default());
        model.remember();
        model
    }

    fn remember(&mut self) { self.1.insert(self.cut().basis.position(), self.0.head().clone()); }

    pub fn fork_snapshot(&self) -> Self { self.clone() }
    pub fn cut(&self) -> TimedCut { self.0.cut() }

    #[allow(clippy::expect_used)]
    pub fn replay_control(&mut self, cut: TimedCut) {
        let meta = self.0.head().meta.advance(cut).expect("advance test control");
        self.install(self.0.head().clone().with_meta(meta.into()), cut);
    }

    fn install(&mut self, head: HeadState, cut: TimedCut) {
        self.0.state = TransactState::new(head.with_applied_version(cut.basis.version()), self.0.state.memory().clone());
        self.0.record_digest(&self.0.head().erasure_fingerprint());
        self.remember();
    }

    pub fn restore(&mut self, cap: u64, time: Timestamp) -> Result<TimedCut, Anomaly> {
        if cap == self.cut().basis.position() { return Ok(self.cut()); }
        let (head, cut) = self.restored_head(cap, time)?;
        self.install(head, cut);
        Ok(cut)
    }

    fn restored_head(&self, cap: u64, time: Timestamp) -> Result<(HeadState, TimedCut), Anomaly> {
        let saved = self.1.get(&cap).ok_or_else(invalid)?;
        let current = self.0.head();
        let marker = Restore {
            position: cap, cap: saved.cut().system_time, marker_commit: Some(time),
            at: crate::fold_step::successor(self.cut().basis.position()).ok_or_else(invalid)?,
            through: self.cut().basis.position(), root: current.erasure_fingerprint(), scope_change: None,
            previous_marker: current.meta.restore_links().next().map(|link| link.marker.0),
        };
        let meta = current.meta.restored(marker)?;
        let cut = meta.head();
        let head = saved.admit_lineage_erasures(current.snapshot().lineage_erasures()).with_meta(meta.into());
        Ok((head, cut))
    }

    pub fn submit(&mut self, request: &Submit, principal: Digest, scope: &DecisionScope, at: Timestamp) -> Result<Evidence, Refusal> {
        let evidence = self.0.decide(request, principal, scope, at).map_err(|_| Refusal::EvidenceUnavailable)?;
        self.remember();
        match evidence {
            Evidence::Unrecorded(reason) => Err(reason),
            evidence => Ok(evidence),
        }
    }

    pub async fn observe(&self, request: observation::Request) -> Result<observation::Observation, archive::Refusal> {
        request.execute(&self.0, 256 << 20, 4096).await
    }

    pub fn check_table_versions(&self, at: Option<Version>, expected: &VersionExpectation) -> Result<ObservedVersions, VersionRefusal> {
        self.0.check_table_versions(at, expected)?.ok_or_else(|| VersionRefusal::Refused(invalid()))
    }

    pub async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> Result<Page, ReadRefusal> {
        self.0.read(queries, at, scope, budget, now, clock).await.map(Page::answered)
    }

    pub async fn read_with_options(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, max_page_bytes: Option<u64>, witness: AnswerWitness,
    ) -> Result<Page, ReadRefusal> {
        let options = ReadOptions { max_page_bytes, witness };
        self.0.read_with_options(queries, at, scope, 128 << 20, options, self.cut().system_time, None).await.map(Page::answered)
    }

    pub fn changes(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes, Anomaly> {
        self.0.changes(cursor, through, limits, selection, scope)
    }

    pub fn watch(&self, dependency: &QueryWitness, scope: &ScopeFilter) -> Result<Watch, Anomaly> {
        inline(self.0.watch(dependency, scope)).map(Watch)
    }

    pub fn verdict(&self, watch: &Watch, scope: &ScopeFilter, now: Timestamp) -> Result<Result<Option<Timestamp>, u64>, Anomaly> {
        inline(self.0.verdict(&watch.0, scope, now))
    }
}

impl observation::Capture for Engine {
    type Cursor = rtdb_read::filter::Keyset;

    fn frontier(&self) -> rtdb_history::replication::Frontier {
        let database = self.id().0;
        rtdb_history::replication::Frontier {
            database, writer: rtdb_crypto::local::LocalKey::derive(&self.key, &database).public(),
            incarnation: None, head: self.cut().basis.position(), floor: self.retained_floor().0,
        }
    }

    fn closure_revision(&self) -> Digest { self.head().snapshot().lineage_erasures().closure_revision() }

    fn closed(&self, dependencies: &std::collections::BTreeSet<Digest>) -> Result<std::collections::BTreeSet<Digest>, archive::Refusal> {
        let masks = self.head().snapshot().lineage_erasures();
        Ok(dependencies.iter().copied().filter(|id| masks.closes_in_memory(id)).collect())
    }

    async fn ancestry(&self, position: u64) -> Result<Option<Digest>, archive::Refusal> {
        if crate::fold_step::is_genesis(position) { return Ok(Some([0; 32])); }
        Ok(self.commits.get(&position).map(|(_, digest)| *digest))
    }

    async fn stamp(&self, position: u64) -> Result<TimedCut, archive::Refusal> {
        self.stamp(Version(position)).await.map_err(|_| archive::Refusal::OutsideArchive)
    }

    async fn describe(
        &self, table: &rtdb_schema::model::TableName, position: u64,
    ) -> Result<rtdb_schema::model::TableDef, archive::Refusal> {
        let cut = self.stamp(Version(position)).await.map_err(|_| archive::Refusal::OutsideArchive)?;
        let head = self.capture(cut).map_err(|_| archive::Refusal::InvalidHistory)?;
        let files = rtdb_adapter_feeds::read_files::DatabaseFiles::from(self.buffers().clone());
        rtdb_adapter_feeds::feeds::read_feed_definition(&head, &files, table, (position, false), position).await
            .map_err(|_| archive::Refusal::InvalidHistory)?.defined.map(|defined| defined.def)
            .ok_or(archive::Refusal::InvalidHistory)
    }

    async fn rows(
        &self, position: u64, population: observation::Population<'_, Self::Cursor>,
    ) -> Result<(Vec<rtdb_schema::model::Row>, Option<rtdb_read::filter::Keyset>), archive::Refusal> {
        let cut = self.stamp(Version(position)).await.map_err(|_| archive::Refusal::OutsideArchive)?;
        let query = rtdb_adapter_feeds::read::population_page(population);
        let page = self.read(&[query], Some(position), &ScopeFilter::Database, 64 << 20, cut.system_time, None).await
            .map_err(|_| archive::Refusal::InvalidHistory)?;
        match page.result.answers.into_iter().next().map(|answer| answer.answer) {
            Some(rtdb_read::query::Answer::Rows { rows, resume }) if page.cut == cut =>
                Ok((rows.into_iter().map(|(row, _)| row).collect(), resume)),
            _ => Err(archive::Refusal::InvalidHistory),
        }
    }
}

/// A history pin trace can be compared before and after either replay schedule.
pub struct PinTrace {
    writer: Local,
    path: PathBuf,
    id: [u8; 16],
    key: Digest,
}

impl PinTrace {
    pub fn create(path: PathBuf, id: [u8; 16], key: Digest) -> io::Result<Self> {
        let effects = rtdb_effects::system::effects();
        let writer = Local::create(Directory::new(&path, effects.clone()), id, key, crate::local::DEFAULT_IMAGE_LIMIT, &effects)?;
        Ok(Self { writer, path, id, key })
    }

    pub fn replay(self, _now: Timestamp) -> io::Result<Self> {
        let Self { writer, path, id, key } = self;
        drop(writer);
        let effects = rtdb_effects::system::effects();
        let log = Directory::new(&path, effects.clone()).open(id, key)?;
        let writer = Local::from_log(log, id, key, crate::local::DEFAULT_IMAGE_LIMIT, &effects)?;
        Ok(Self { writer, path, id, key })
    }

    pub fn compacted_replay(mut self, now: Timestamp) -> io::Result<Self> {
        self.writer.checkpoint()?;
        self.replay(now)
    }

    pub fn register(&self) -> io::Result<PinRegister> { Ok(self.writer.snapshot()?.head().meta.pin_register(&[], None)) }
    pub fn witness_time(&mut self, time: Timestamp) -> io::Result<()> { self.writer.witness_time(time) }

    pub fn pin_feed(&mut self, request: FeedPinRequest, who: &[u8], terms: PinTerms, now: Timestamp) -> io::Result<Result<TimedCut, Anomaly>> {
        self.writer.pin_feed(request, who, terms, now)
    }

    pub fn release_feed_pin(&mut self, token: u64, who: &[u8], now: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.writer.release_feed_pin(token, who, now)
    }
}


#[cfg(test)]
mod typed_submit;
#[cfg(test)]
mod vopr_tree;
