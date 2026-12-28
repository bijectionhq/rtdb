//! Test peers for differential scenarios. Only logical observations cross this boundary.
use std::{io, path::PathBuf};

use rtdb_domain::{scope::{DecisionScope, ScopeFilter}, table_versions::{ObservedVersions, VersionExpectation, VersionRefusal}};
use rtdb_history::{archive, history_pin::{FeedPinRequest, PinRegister, PinTerms}};
use rtdb_local_log::Directory;
use rtdb_typed_engine::read::{AnswerWitness, ReadRefusal, ReadResult, WorkClock};
use rtdb_typed_memory::{
    durable::{LocalDatabase, transitions::reference_observation},
    memory::{MemoryDatabase, MemoryRead, ReadOptions, RegisteredWitness, WitnessVerdict},
};
use rtdb_typed_model::{
    changes::{ChangeCursor, ChangeLimits, Changes}, interest::Selection, query::Query,
    recorded_answer::AnswerObservation, replication::observation, submit::{Evidence, Refusal, Submit},
};
use rtdb_storage_encoding::{coord::{TimedCut, Version}, hash::Digest};
use rtdb_value::{error::Anomaly, timestamp::Timestamp};

pub struct Model(MemoryDatabase);
pub struct Watch(RegisteredWitness);

pub struct Page {
    pub cut: TimedCut,
    pub result: ReadResult,
    pub recorded_answers: Vec<Option<AnswerObservation>>,
}

impl Page {
    fn answered(read: MemoryRead) -> Self {
        Self { cut: read.cut, result: read.result, recorded_answers: read.recorded_answers }
    }
}

impl Model {
    pub fn create(id: [u8; 16], key: Digest) -> Self { Self(MemoryDatabase::create(id, key)) }
    pub fn fork_snapshot(&self) -> Self { Self(self.0.fork_snapshot()) }
    pub fn cut(&self) -> TimedCut { self.0.cut() }
    pub fn replay_control(&mut self, cut: TimedCut) { self.0.replay_control(cut); }
    pub fn restore(&mut self, cap: u64, time: Timestamp) -> Result<TimedCut, Anomaly> { self.0.restore(cap, time) }

    pub fn submit(&mut self, request: &Submit, principal: Digest, scope: &DecisionScope, at: Timestamp) -> Result<Evidence, Refusal> {
        self.0.submit(request, principal, scope, at)
    }

    pub async fn observe(&self, request: observation::Request) -> Result<observation::Observation, archive::Refusal> {
        reference_observation(&self.0, request).await
    }

    pub fn check_table_versions(&self, at: Option<Version>, expected: &VersionExpectation) -> Result<ObservedVersions, VersionRefusal> {
        self.0.check_table_versions(at, expected)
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

    pub fn watch(&self, sealed: &[u8], recipe: &[u8], scope: &ScopeFilter) -> Result<Watch, Anomaly> {
        self.0.register_held_witness(sealed, Some(recipe), scope, false).map(Watch)
    }

    pub fn verdict(&self, watch: &Watch, scope: &ScopeFilter, now: Timestamp) -> Result<Result<Option<Timestamp>, u64>, Anomaly> {
        Ok(match self.0.witness_verdict(&watch.0, scope, now)? {
            WitnessVerdict::Invalidated(at) => Err(at.0),
            WitnessVerdict::Stable { recheck_at } => Ok(recheck_at),
        })
    }
}

/// A history pin trace can be compared before and after either replay schedule.
pub struct PinTrace {
    writer: LocalDatabase,
    path: PathBuf,
    id: [u8; 16],
    key: Digest,
}

impl PinTrace {
    pub fn create(path: PathBuf, id: [u8; 16], key: Digest) -> io::Result<Self> {
        let writer = LocalDatabase::create(Directory::new(&path), id, key)?;
        Ok(Self { writer, path, id, key })
    }

    pub fn replay(self, now: Timestamp) -> io::Result<Self> {
        let Self { writer, path, id, key } = self;
        drop(writer);
        let writer = LocalDatabase::open(Directory::new(&path), id, key, || now)?;
        Ok(Self { writer, path, id, key })
    }

    pub fn compacted_replay(mut self, now: Timestamp) -> io::Result<Self> {
        self.writer.checkpoint(|| now)?;
        self.replay(now)
    }

    pub fn register(&self) -> io::Result<PinRegister> { Ok(self.writer.snapshot()?.pin_register(&[])) }
    pub fn witness_time(&mut self, time: Timestamp) -> io::Result<()> { self.writer.witness_time(time) }

    pub fn pin_feed(&mut self, request: FeedPinRequest, who: &[u8], terms: PinTerms, now: Timestamp) -> io::Result<Result<TimedCut, Anomaly>> {
        self.writer.pin_feed(request, who, terms, now)
    }

    pub fn release_feed_pin(&mut self, token: u64, who: &[u8], now: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.writer.release_feed_pin(token, who, now)
    }
}
