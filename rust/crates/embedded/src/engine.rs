//! Passive assembly of the transaction fold and the same admitted readers used by a placed writer.
//! Clones share immutable heads. Only the owner of the journal installs a prepared successor.
use crate::{erased::Erased, fold_step::{self, Stamp, SubmitRoute, Witness}};
use std::{collections::BTreeMap, sync::Arc};

use rtdb_adapter_feeds::{
    feeds::{AdapterRows, TypedReadOptions, read_typed_at},
    read_capture::CapturedHead, read_files::DatabaseFiles, read_tokens::ReadTokens,
};
use rtdb_unit_contract::StorageRoot;
use rtdb_blob::memory::MemoryBlobStore;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_domain::{
    claim::evidence::{Claim, ClaimEvidence, ClaimVerifier},
    scope::{DecisionScope, ScopeFilter},
    table_versions::{ObservedVersions, VersionExpectation, VersionRefusal},
};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{
    HeadState, catalog::PageCache, history::DbHead, persisted::{ReadSet, batch_time, prefetch, try_prefetch_live},
    read::{AdmittedCut, ReadCut},
};
use rtdb_storage_encoding::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_keys::{
    keyrings::UnitKeyrings, lineage::LineageKeys,
    tokens::{SealingTokenKey, TokenKeyMaterial, TokenKeyRing},
};
use rtdb_query::sections::read::{AnswerWitness, ReadRefusal, ReadReport, ReadResult, WorkClock};
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use rtdb_storage_encoding::{coord::{Cut, DatabaseId, LogId, SpaceId, TimedCut, Version}, hash::Digest};
use rtdb_tx::{
    decide::{DecisionContext, Dispatched, WriteContext, dispatch_adapter_write, read_keys_for_write}, system_time::TimeReq,
    transact::{AnswerFloor, Frame, GrantedTime, GuardedWriteOf, TransactState, TransactionRecord, answer_replay::AnswerReplays, read_until},
};
use rtdb_read::{
    filter::WitnessSelection,
    query::Query,
    query_witness::QueryWitness,
};
use rtdb_submit::submit::{Evidence, Refusal, Submit, WindowSide};
use rtdb_unit_store::{cache::BufferPool, unit_store::{PlaintextTier, UnitStore}};
use rtdb_value::{error::{Anomaly, FaultKind, IncorrectKind, Kind, Result}, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

pub(crate) const MAX_IMAGE_LIMIT: usize = 1 << 30;

pub(crate) fn basis_ahead() -> Anomaly { Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The database has not reached the version") }

pub(crate) fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "Invalid embedded transaction history")
}

pub(crate) fn inline<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    crate::run_inline(future).map_err(|_| invalid())?
}

struct LocalKeys(TokenKeyMaterial);

#[async_trait::async_trait]
impl TokenKeyRing for LocalKeys {
    async fn current(&self) -> Result<SealingTokenKey> { Ok(SealingTokenKey::newest(self.0.clone())) }
    async fn get(&self, number: u64) -> Result<Option<TokenKeyMaterial>> {
        Ok(fold_step::generation_matches(number, self.0.generation).then(|| self.0.clone()))
    }
    async fn check_readable(&self, generation: u64) -> Result<()> {
        self.get(generation).await?.map(drop).ok_or_else(AnswerReadToken::invalid)
    }
}

struct Storage {
    buffers: Arc<BufferPool>,
    keys: Arc<LocalKeys>,
    tokens: ReadTokens,
    answers: HeldAnswers,
    log_id: [u8; 32],
}

impl ClaimVerifier for Storage {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence> { inline(self.tokens.open_claim(claim)) }
}

/// Immutable records at one cut, in the order in which the journal first held them.
pub(crate) type AnswerBodies = imbl::Vector<bytes::Bytes>;

#[derive(Clone)]
pub(crate) struct Engine {
    pub(crate) state: TransactState,
    storage: Arc<Storage>,
    pub(crate) commits: imbl::OrdMap<u64, (Timestamp, Digest)>,
    pub(crate) erases: imbl::OrdMap<[u8; 16], TimedCut>,
    /// What each erase hides, by its position.
    pub(crate) erased: imbl::OrdMap<u64, Erased>,
    pub(crate) checkpoint_floor: Version,
    /// The cut of the image that this engine was opened from.
    pub(crate) imaged: Version,
    pub(crate) held: imbl::OrdMap<u64, AnswerBodies>,
    pub(crate) key: Zeroizing<Digest>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadOptions {
    pub max_page_bytes: Option<u64>,
    pub witness: AnswerWitness,
}

/// A batch can live in a slice or in the query fields of a client's requests.
/// Both traversals borrow the same queries in request order, including for witness sealing.
pub(crate) trait ReadQueries: Sync {
    fn queries(&self) -> impl ExactSizeIterator<Item = &Query> + Clone + Send + Sync;
    fn contiguous(&self) -> Option<&[Query]>;
}

impl ReadQueries for [Query] {
    fn queries(&self) -> impl ExactSizeIterator<Item = &Query> + Clone + Send + Sync { self.iter() }
    fn contiguous(&self) -> Option<&[Query]> { Some(self) }
}

impl<const N: usize> ReadQueries for [Query; N] {
    fn queries(&self) -> impl ExactSizeIterator<Item = &Query> + Clone + Send + Sync { self.iter() }
    fn contiguous(&self) -> Option<&[Query]> { Some(self) }
}

pub(crate) struct Page {
    pub cut: TimedCut,
    pub result: ReadResult,
    pub witnesses: Vec<Option<Vec<u8>>>,
    pub query_dependencies: Vec<Option<QueryWitness>>,
    pub holds: Vec<Vec<u8>>,
}

impl Page {
    fn empty(cut: TimedCut) -> Self {
        Self {
            cut,
            result: ReadResult { answers: Vec::new(), fuse_inputs: BTreeMap::new(), work: Default::default() },
            witnesses: Vec::new(),
            query_dependencies: Vec::new(),
            holds: Vec::new(),
        }
    }
}

pub(crate) enum Decision {
    Answer(Evidence),
    Append { next: Box<Engine>, bytes: Vec<u8>, evidence: Evidence, prepared: Box<rtdb_tx::transact::PreparedAppend> },
}

pub(crate) enum RawDecision {
    Answer(Evidence),
    Prepared(rtdb_tx::transact::PreparedAppend),
}

impl Engine {
    pub(crate) fn open(id: [u8; 16], key: Zeroizing<Digest>, ports: &rtdb_effects::Effects, memory_limit: usize) -> Result<Self> {
        let rings = Arc::new(UnitKeyrings::live(ports));
        let (leaf, _) = MemoryBlobStore::new("embedded").open_with_retirement(
            ports.monotonic().clone(), ports.entropy().clone(), &StorageRoot::root(),
        )?;
        let (units, _) = UnitStore::open_provider(std::path::Path::new(""), leaf, rings, PlaintextTier::Off)?;
        let units = Arc::new(units);
        let budget = memory_limit.clamp(rtdb_format::batch::MAX_LAYOUT_BYTES, MAX_IMAGE_LIMIT);
        let memory = MemoryBudget::new(budget);
        let buffers = Arc::new(BufferPool::new(units.clone(), memory.limit_bytes(), ports.monotonic().clone()));
        let lineage = LineageKeys::derive(&key)?;
        let names = lineage.object_names().clone();
        let database = DatabaseId(id);
        let head = HeadState::empty(
            SpaceId::catalog(database), DbHead::genesis(id), &units, PageCache::new(memory.clone()),
            Default::default(), lineage,
        );
        let token_key = rtdb_crypto::symmetric::hkdf_sha256::<32>(&id, key.as_ref(), &[b"rtdb/embedded/read-tokens"]).map_err(|_| invalid())?;
        let keys = Arc::new(LocalKeys(TokenKeyMaterial { generation: 1, key: token_key }));
        let answers = HeldAnswers::new(units.ephemeral_custody(), database.uuid(), names.clone());
        let tokens = ReadTokens::new(database.uuid(), keys.clone(), units.ephemeral_custody(), ports.entropy().clone(), names);
        let log_id = LogId::of(database).bytes();
        Ok(Self {
            state: TransactState::new(head, memory), storage: Arc::new(Storage { buffers, keys, answers, tokens, log_id }),
            commits: Default::default(), held: Default::default(), checkpoint_floor: Version(0), imaged: Version(0), erases: Default::default(), erased: Default::default(), key,
        })
    }

    pub(crate) fn log_id_bytes(&self) -> [u8; 32] { self.storage.log_id }

    pub(crate) fn cut(&self) -> TimedCut { self.state.cut() }
    pub(crate) fn id(&self) -> DatabaseId { DatabaseId(self.cut().basis.database_id()) }
    pub(crate) fn head(&self) -> &HeadState { self.state.head() }
    pub(crate) fn buffers(&self) -> &Arc<BufferPool> { &self.storage.buffers }
    pub(crate) fn retained_floor(&self) -> Version { self.head().meta.floor_version() }
    pub(crate) fn storage_witness(&self) -> Option<Timestamp> { self.head().meta.witnessed_lo() }
    #[cfg(test)]
    pub(crate) fn memory_limit(&self) -> usize { self.state.memory().limit_bytes() }
    #[cfg(test)]
    pub(crate) fn read_files_limit(&self, budget: usize) -> usize { self.read_files(budget).scan_byte_limit() }

    pub(crate) fn check_table_versions(
        &self, at: Option<Version>, expected: &VersionExpectation,
    ) -> std::result::Result<Option<ObservedVersions>, VersionRefusal> {
        let version = fold_step::table_check_version(at.map(|version| version.0), self.cut().basis.version().0);
        self.head().meta.index().table_version_view().check_at(Version(version), expected)
    }

    pub(crate) async fn stamp(&self, at: Version) -> Result<TimedCut> {
        let source = fold_step::stamp_source(at.0, self.cut().basis.position()).ok_or_else(basis_ahead)?;
        rtdb_adapter_feeds::read::require_floor(self.retained_floor().0, at.0)?;
        let system_time = match source {
            Stamp::Head => return Ok(self.cut()),
            Stamp::Genesis => Timestamp::MIN,
            Stamp::Batch => Box::pin(self.commit_time(at)).await?,
        };
        Ok(TimedCut { basis: Cut::new(self.id().0, at.0), system_time })
    }

    pub(crate) fn capture(&self, cut: TimedCut) -> Result<CapturedHead> {
        let selected = ReadCut::row_fold(self.head(), cut);
        let admitted = AdmittedCut::from_head(self.head().clone(), selected, None)?;
        Ok(CapturedHead::from(&admitted))
    }

    pub(crate) async fn occupied(&self, principal: Digest, submit: &Submit) -> Result<bool> {
        let write = GuardedWriteOf::adapter_borrowed(principal, submit, DecisionScope::unrestricted());
        let mut admission = Admission::read(self.state.memory())?;
        let keys = self.state.read_keys(&write, None);
        read_until(self.head(), self.buffers(), &mut admission, keys, |reads| {
            self.state.has_adapter_receipt(reads, &write)
        }).await.map(|(found, _)| found)
    }

    async fn commit_time(&self, at: Version) -> Result<Timestamp> {
        match self.commits.get(&at.0) {
            Some((time, _)) => Ok(*time),
            None => batch_time(self.head(), self.buffers(), at).await,
        }
    }

    pub(crate) fn install_prepared_in_place(
        &mut self, prepared: rtdb_tx::transact::PreparedAppend, digest: Digest,
    ) -> Result<Evidence> {
        let receipt = self.state.adopt_owned(prepared)?;
        let evidence = receipt.adapter.ok_or_else(invalid)?;
        self.install_digest(digest);
        self.record_effects(&evidence)?;
        Ok(evidence)
    }

    pub(crate) fn decide(
        &mut self, request: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<Evidence> {
        match self.route_write_inline(request, principal, scope, now)? {
            RawDecision::Answer(evidence) => Ok(evidence),
            RawDecision::Prepared(prepared) => {
                let digest = prepared.record().digest_encoded(self.commit_prefix(prepared.cut()))?;
                self.install_prepared_in_place(prepared, digest)
            }
        }
    }

    pub(crate) fn prepare_inline(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<Decision> {
        match self.route_write_inline(submit, principal, scope, now)? {
            RawDecision::Answer(evidence) => Ok(Decision::Answer(evidence)),
            RawDecision::Prepared(prepared) => {
                let bytes = Vec::from(prepared.record().encode()?);
                let mut next = self.clone();
                let receipt = next.state.adopt_prepared(&prepared)?;
                let evidence = receipt.adapter.ok_or_else(invalid)?;
                next.record(&bytes, &evidence)?;
                Ok(Decision::Append { next: Box::new(next), bytes, evidence, prepared: Box::new(prepared) })
            }
        }
    }

    pub(crate) fn route_write_inline(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<RawDecision> {
        let times = fold_step::write_times(self.storage_witness().map(|held| held.0), now.0, self.cut().system_time.0);
        let expired = submit.retry_key.expired(Some(Timestamp(times.lower)));
        match fold_step::submit_route(submit.database_id == self.storage.log_id, expired) {
            SubmitRoute::Foreign => return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Submission names another database")),
            SubmitRoute::Expired => return Ok(RawDecision::Answer(Evidence::Unrecorded(Refusal::KeyExpired))),
            SubmitRoute::Prepare => {}
        }
        if submit.prepare_local(false, false).is_none() && !inline(self.occupied(principal, submit))? {
            return Ok(RawDecision::Answer(Evidence::Unrecorded(Refusal::Unsupported { feature: "local submission envelope".into() })));
        }
        let local = fold_step::local_write(self.cut().basis.position(), self.retained_floor().0);
        let mut write = GuardedWriteOf::adapter_borrowed(principal, submit, scope.clone());
        let has_witness_guard = submit.all_guards().any(|guard| matches!(
            guard,
            rtdb_submit::submit::Guard::Witnessed { .. } | rtdb_submit::submit::Guard::Query(_)
        ));
        let write = if has_witness_guard {
            crate::run_inline(rtdb_tx::transact::open_adapter_witnesses_of(
                write, self.id().uuid(), self.storage.keys.as_ref(), &self.storage.answers, AnswerFloor::at(local.answer_floor), local.writer_bound,
            )).map_err(|_| invalid())?
        } else {
            if let Some(adapter) = &mut write.adapter {
                adapter.answer_floor = AnswerFloor::at(local.answer_floor);
            }
            write
        };
        let position = Version(local.position.ok_or_else(invalid)?);
        let frame = Frame::at(position).granted(GrantedTime {
            predecessor: self.cut().predecessor_time(), request: TimeReq::Observed(times.observed), lead: None,
        }).with_census_moment(Timestamp(times.census))
            .with_witnessed_lower(Timestamp(times.lower)).with_witnessed_upper(Timestamp(times.upper));
        let memory = self.state.memory();
        let replays = AnswerReplays::new(memory);
        let context = WriteContext::new(&[], self.storage.as_ref(), None)
            .with_counter_epoch(rtdb_storage_encoding::coord::WriterEpoch(local.counter_epoch))
            .with_visibility(Some(scope)).with_answer_replays(&replays);
        let context = DecisionContext::for_write(frame, Timestamp(times.lower), context);
        let mut admission = Admission::read(memory)?;
        let keys = read_keys_for_write(self.head(), &write, None)?;
        let mut reads = match try_prefetch_live(self.head(), self.buffers(), &keys, ReadSet::from(self.cut()), &mut admission)? {
            Ok(reads) => reads,
            Err(basis) => inline(prefetch(self.head(), self.buffers(), &keys, basis, &mut admission))?,
        };
        loop {
            let dispatched = dispatch_adapter_write(self.head(), memory, &reads, &write, context)?;
            let more = match Self::dispatch_result(dispatched)? {
                std::ops::ControlFlow::Break(decision) => return Ok(decision),
                std::ops::ControlFlow::Continue(more) => more,
            };
            inline(replays.read_pending(self.buffers(), &mut admission))?;
            reads = match try_prefetch_live(self.head(), self.buffers(), &more, reads, &mut admission)? {
                Ok(reads) => reads,
                Err(basis) => inline(prefetch(self.head(), self.buffers(), &more, basis, &mut admission))?,
            };
        }
    }

    pub(crate) async fn prepare(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<Decision> {
        match self.route_write(submit, principal, scope, now).await? {
            RawDecision::Answer(evidence) => Ok(Decision::Answer(evidence)),
            RawDecision::Prepared(prepared) => {
                let bytes = Vec::from(prepared.record().encode()?);
                let mut next = self.clone();
                let receipt = next.state.adopt_prepared(&prepared)?;
                let evidence = receipt.adapter.ok_or_else(invalid)?;
                next.record(&bytes, &evidence)?;
                Ok(Decision::Append { next: Box::new(next), bytes, evidence, prepared: Box::new(prepared) })
            }
        }
    }

    pub(crate) async fn route_write(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, now: Timestamp,
    ) -> Result<RawDecision> {
        let times = fold_step::write_times(self.storage_witness().map(|held| held.0), now.0, self.cut().system_time.0);
        let expired = submit.retry_key.expired(Some(Timestamp(times.lower)));
        match fold_step::submit_route(submit.database_id == self.storage.log_id, expired) {
            SubmitRoute::Foreign => return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Submission names another database")),
            SubmitRoute::Expired => return Ok(RawDecision::Answer(Evidence::Unrecorded(Refusal::KeyExpired))),
            SubmitRoute::Prepare => {}
        }
        self.prepare_envelope(submit, principal, scope, times).await
    }

    async fn prepare_envelope(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, times: fold_step::WriteTimes,
    ) -> Result<RawDecision> {
        if submit.prepare_local(false, false).is_none() && !Box::pin(self.occupied(principal, submit)).await? {
            return Ok(RawDecision::Answer(Evidence::Unrecorded(Refusal::Unsupported { feature: "local submission envelope".into() })));
        }
        self.dispatch_write_raw(submit, principal, scope, times).await
    }

    async fn dispatch_write_raw(
        &self, submit: &Submit, principal: Digest, scope: &DecisionScope, times: fold_step::WriteTimes,
    ) -> Result<RawDecision> {
        let local = fold_step::local_write(self.cut().basis.position(), self.retained_floor().0);
        let mut write = GuardedWriteOf::adapter_borrowed(principal, submit, scope.clone());
        let has_witness_guard = submit.all_guards().any(|guard| matches!(
            guard,
            rtdb_submit::submit::Guard::Witnessed { .. } | rtdb_submit::submit::Guard::Query(_)
        ));
        let write = if has_witness_guard {
            Box::pin(rtdb_tx::transact::open_adapter_witnesses_of(
                write, self.id().uuid(), self.storage.keys.as_ref(), &self.storage.answers, AnswerFloor::at(local.answer_floor), local.writer_bound,
            )).await
        } else {
            if let Some(adapter) = &mut write.adapter {
                adapter.answer_floor = AnswerFloor::at(local.answer_floor);
            }
            write
        };
        let position = Version(local.position.ok_or_else(invalid)?);
        let frame = Frame::at(position).granted(GrantedTime {
            predecessor: self.cut().predecessor_time(), request: TimeReq::Observed(times.observed), lead: None,
        }).with_census_moment(Timestamp(times.census))
            .with_witnessed_lower(Timestamp(times.lower)).with_witnessed_upper(Timestamp(times.upper));
        let memory = self.state.memory();
        let replays = AnswerReplays::new(memory);
        let context = WriteContext::new(&[], self.storage.as_ref(), None)
            .with_counter_epoch(rtdb_storage_encoding::coord::WriterEpoch(local.counter_epoch))
            .with_visibility(Some(scope)).with_answer_replays(&replays);
        let context = DecisionContext::for_write(frame, Timestamp(times.lower), context);
        self.dispatch_reads(&write, context, &replays).await
    }

    async fn dispatch_reads(
        &self, write: &GuardedWriteOf<std::borrow::Cow<'_, Submit>>, context: DecisionContext<'_>, replays: &AnswerReplays,
    ) -> Result<RawDecision> {
        let memory = self.state.memory();
        let mut admission = Admission::read(memory)?;
        let keys = read_keys_for_write(self.head(), write, None)?;
        let mut reads = match try_prefetch_live(self.head(), self.buffers(), &keys, ReadSet::from(self.cut()), &mut admission)? {
            Ok(reads) => reads,
            Err(basis) => prefetch(self.head(), self.buffers(), &keys, basis, &mut admission).await?,
        };
        loop {
            let dispatched = dispatch_adapter_write(self.head(), memory, &reads, write, context)?;
            let more = match Self::dispatch_result(dispatched)? {
                std::ops::ControlFlow::Break(decision) => return Ok(decision),
                std::ops::ControlFlow::Continue(more) => more,
            };
            Box::pin(replays.read_pending(self.buffers(), &mut admission)).await?;
            reads = match try_prefetch_live(self.head(), self.buffers(), &more, reads, &mut admission)? {
                Ok(reads) => reads,
                Err(basis) => Box::pin(prefetch(self.head(), self.buffers(), &more, basis, &mut admission)).await?,
            };
        }
    }

    fn dispatch_result(dispatched: Dispatched) -> Result<std::ops::ControlFlow<RawDecision, std::collections::BTreeSet<rtdb_fold_persisted::persisted::ReadKey>>> {
        use std::ops::ControlFlow::{Break, Continue};
        match dispatched {
            Dispatched::NeedReads(more) => Ok(Continue(more)),
            Dispatched::Answered(receipt) => Ok(Break(RawDecision::Answer(receipt.adapter.ok_or_else(invalid)?))),
            Dispatched::NotYet { .. } => Ok(Break(RawDecision::Answer(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))))),
            Dispatched::Publication(_) => Err(invalid()),
            Dispatched::Decided(prepared) => Ok(Break(RawDecision::Prepared(prepared))),
        }
    }

    fn record(&mut self, bytes: &[u8], evidence: &Evidence) -> Result<()> {
        self.record_digest(bytes);
        self.record_effects(evidence)
    }

    fn record_effects(&mut self, evidence: &Evidence) -> Result<()> {
        self.hide_erased()?;
        if self.redefined() { inline(self.build_sections())?; }
        if let Evidence::Applied { erasures, .. } = evidence {
            let cut = self.cut();
            for id in erasures { self.erases.insert(*id, cut); }
        }
        Ok(())
    }

    /// Masks what the newest decision erased, before anything reads the head or decides on it.
    fn hide_erased(&mut self) -> Result<()> {
        let position = self.cut().basis.position();
        let Some(notice) = self.state.owed_notice().filter(|notice| fold_step::at_head(notice.at().0, position)) else { return Ok(()) };
        let erased = Erased::of(notice);
        let mut masks = LineageErasures::clone(self.head().snapshot().lineage_erasures());
        erased.mask(&mut masks, self.id().0, position);
        self.state.rebase(self.head().with_lineage_erasures(Arc::new(masks)))?;
        self.erased.insert(position, erased);
        Ok(())
    }

    pub(crate) fn commit_prefix(&self, cut: TimedCut) -> Sha256 {
        let prior = self.commits.get_max().map_or([0; 32], |(_, (_, digest))| *digest);
        Sha256::new().chain_update(prior).chain_update(cut.basis.database_id())
            .chain_update(cut.basis.position().to_be_bytes()).chain_update(cut.system_time.0.to_be_bytes())
    }

    fn install_digest(&mut self, digest: Digest) {
        let cut = self.cut();
        self.commits.insert(cut.basis.position(), (cut.system_time, digest));
    }

    pub(crate) fn record_digest(&mut self, bytes: &[u8]) {
        self.install_digest(self.commit_prefix(self.cut()).chain_update(bytes).finalize().into());
    }

    pub(crate) async fn replay(&mut self, bytes: &[u8]) -> Result<()> {
        let position = fold_step::successor(self.cut().basis.position()).ok_or_else(invalid)?;
        let record = TransactionRecord::decode(bytes)?;
        let receipt = self.state.apply_prefetched(&self.storage.buffers, position, record).await?.ok_or_else(invalid)?;
        self.record(bytes, &receipt.adapter.ok_or_else(invalid)?)
    }

    pub(crate) async fn restore_answers(&self, at: u64, bodies: &AnswerBodies) -> Result<()> {
        let answers = &self.storage.answers;
        let mut batch = answers.reserve(answers.admit().await?, bodies.iter().map(|body| AnswerHandle::from_body(at, body)).collect()).await?;
        for body in bodies { answers.hold(&mut batch, AnswerHandle::from_body(at, body), body.to_vec()).await?; }
        answers.confirm(&batch).await
    }

    pub(crate) fn append_answers(&mut self, at: u64, bodies: &AnswerBodies) {
        self.held.entry(at).or_default().append(bodies.clone());
    }

    pub(crate) async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> std::result::Result<Page, ReadRefusal> {
        self.read_with_options(queries, at, scope, budget, ReadOptions::default(), now, clock).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_with_options_inline(
        &self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions, now: Timestamp,
        clock: Option<WorkClock<'_>>,
    ) -> std::result::Result<std::result::Result<Page, ReadRefusal>, crate::Suspended> {
        let report = ReadReport::from(clock.is_some());
        match self.evaluate_inline(queries, at, scope, budget, options, now, &report) {
            Ok(Ok(page)) => Ok(Ok(page)),
            Ok(Err(reason)) => Ok(Err(report.refusal(reason))),
            Err(suspended) => Err(suspended),
        }
    }

    fn stamp_inline(&self, at: Version) -> std::result::Result<Result<TimedCut>, crate::Suspended> {
        let source = match fold_step::stamp_source(at.0, self.cut().basis.position()) {
            Some(source) => source,
            None => return Ok(Err(basis_ahead())),
        };
        if let Err(error) = rtdb_adapter_feeds::read::require_floor(self.retained_floor().0, at.0) {
            return Ok(Err(error));
        }
        let system_time = match source {
            Stamp::Head => return Ok(Ok(self.cut())),
            Stamp::Genesis => Timestamp::MIN,
            Stamp::Batch => match crate::run_inline(self.commit_time(at))? {
                Ok(time) => time,
                Err(error) => return Ok(Err(error)),
            },
        };
        Ok(Ok(TimedCut { basis: Cut::new(self.id().0, at.0), system_time }))
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_inline(
        &self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, report: &ReadReport,
    ) -> std::result::Result<Result<Page>, crate::Suspended> {
        let version = Version(fold_step::table_check_version(at, self.cut().basis.position()));
        let cut = match self.stamp_inline(version)? {
            Ok(cut) => cut,
            Err(error) => return Ok(Err(error)),
        };
        if crate::turn_step::empty_read(queries.queries().len(), matches!(options.witness, AnswerWitness::Unasked), at.is_some()) {
            return Ok(Ok(Page::empty(cut)));
        }
        self.evaluate_at_inline(queries, cut, at.is_some(), scope, budget, options, now, report)
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_at_inline(
        &self, queries: &(impl ReadQueries + ?Sized), cut: TimedCut, historical: bool, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, report: &ReadReport,
    ) -> std::result::Result<Result<Page>, crate::Suspended> {
        let head = match self.capture(cut) {
            Ok(head) => head,
            Err(error) => return Ok(Err(error)),
        };
        let files = self.read_files(budget);
        let tokens = &self.storage.tokens;
        let (recorded, seal) = Self::answer_work(options.witness);
        let admission = if recorded {
            match crate::run_inline(tokens.admit_answers())? {
                Ok(admission) => Some(admission),
                Err(error) => return Ok(Err(error)),
            }
        } else {
            None
        };
        let settings = TypedReadOptions {
            request_query_witnesses: recorded, prefer_columnar: false, max_page_bytes: options.max_page_bytes,
        };
        let historical_tokens = historical.then_some(tokens);
        let mut rows = match queries.contiguous() {
            Some(slice) => match crate::run_inline(read_typed_at(&head, &files, slice, cut, scope, settings, historical_tokens, report))? {
                Ok(rows) => rows,
                Err(error) => return Ok(Err(error)),
            },
            None => match crate::run_inline(AdapterRows::read_prefetch_at(&head, &files, queries.queries(), cut, scope, settings, historical_tokens, report))? {
                Ok(rows) => rows,
                Err(error) => return Ok(Err(error)),
            },
        };
        let (holds, query_dependencies) = match admission {
            Some(admission) => match crate::run_inline(rows.record_local_answers(tokens, admission, &head))? {
                Ok(recorded) => recorded,
                Err(error) => return Ok(Err(error)),
            },
            None => (Vec::new(), Vec::new()),
        };
        let witnesses = if seal {
            match crate::run_inline(self.seal_answers(&rows, queries, seal, cut, scope, now))? {
                Ok(witnesses) => witnesses,
                Err(error) => return Ok(Err(error)),
            }
        } else {
            Vec::new()
        };
        let result = ReadResult { answers: rows.answers, fuse_inputs: BTreeMap::new(), work: rows.work };
        Ok(Ok(Page { cut, result, witnesses, query_dependencies, holds }))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn read_with_options(
        &self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions, now: Timestamp,
        clock: Option<WorkClock<'_>>,
    ) -> std::result::Result<Page, ReadRefusal> {
        let report = ReadReport::from(clock.is_some());
        self.evaluate(queries, at, scope, budget, options, now, &report).await.map_err(|reason| report.refusal(reason))
    }

    fn read_files(&self, budget: usize) -> DatabaseFiles {
        let files = DatabaseFiles::from(self.buffers().clone());
        if fold_step::scan_isolated(budget, files.scan_byte_limit()) { files.isolated_for_analytics(budget) } else { files }
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate(
        &self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, report: &ReadReport,
    ) -> Result<Page> {
        let version = Version(fold_step::table_check_version(at, self.cut().basis.position()));
        let cut = self.stamp(version).await?;
        if crate::turn_step::empty_read(queries.queries().len(), matches!(options.witness, AnswerWitness::Unasked), at.is_some()) {
            return Ok(Page::empty(cut));
        }
        self.evaluate_at(queries, cut, at.is_some(), scope, budget, options, now, report).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_at(
        &self, queries: &(impl ReadQueries + ?Sized), cut: TimedCut, historical: bool, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, report: &ReadReport,
    ) -> Result<Page> {
        let head = self.capture(cut)?;
        let files = self.read_files(budget);
        let tokens = &self.storage.tokens;
        let (recorded, seal) = Self::answer_work(options.witness);
        let admission = if recorded { Some(Box::pin(tokens.admit_answers()).await?) } else { None };
        let settings = TypedReadOptions {
            request_query_witnesses: recorded, prefer_columnar: false, max_page_bytes: options.max_page_bytes,
        };
        let historical_tokens = historical.then_some(tokens);
        let mut rows = match queries.contiguous() {
            Some(slice) => read_typed_at(&head, &files, slice, cut, scope, settings, historical_tokens, report).await?,
            None => Box::pin(AdapterRows::read_prefetch_at(&head, &files, queries.queries(), cut, scope, settings, historical_tokens, report)).await?,
        };
        let (holds, query_dependencies) = match admission {
            Some(admission) => Box::pin(rows.record_local_answers(tokens, admission, &head)).await?,
            None => (Vec::new(), Vec::new()),
        };
        let witnesses = if seal { Box::pin(self.seal_answers(&rows, queries, seal, cut, scope, now)).await? } else { Vec::new() };
        let result = ReadResult { answers: rows.answers, fuse_inputs: BTreeMap::new(), work: rows.work };
        Ok(Page { cut, result, witnesses, query_dependencies, holds })
    }

    fn answer_work(witness: AnswerWitness) -> (bool, bool) {
        fold_step::witness_work(match witness {
            AnswerWitness::Unasked => Witness::Unasked,
            AnswerWitness::Inline => Witness::Inline,
            AnswerWitness::Recorded => Witness::Recorded,
        })
    }

    async fn seal_answers(
        &self, rows: &AdapterRows, queries: &(impl ReadQueries + ?Sized), seal: bool, cut: TimedCut, scope: &ScopeFilter, now: Timestamp,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        if !seal { return Ok(Vec::new()); }
        let tokens = &self.storage.tokens;
        let mut witnesses = Vec::with_capacity(rows.answers.len());
        for (answer, query) in rows.answers.iter().zip(queries.queries()) {
            let token = match answer.read_footprint().and_then(|read| read.derived.clone()) {
                None => None,
                Some(footprint) => {
                    let evidence = WitnessEvidence::new(cut, rows.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
                    tokens.seal_witness(&evidence).await?.map(|token| token.encode())
                }
            };
            witnesses.push(token);
        }
        Ok(witnesses)
    }
}

impl Engine {
    pub(crate) fn erase_pending(&self, id: &[u8; 16]) -> Result<bool> {
        let position = self.erases.get(id).map(|cut| cut.basis.position());
        crate::database::erase_pending(position, self.checkpoint_floor.0).ok_or_else(|| {
            Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Unknown erasure identity")
        })
    }

    fn message(&self, position: u64, public: Digest, body: &[u8]) -> Vec<u8> {
        [rtdb_crypto::signed::SigningDomain::LocalFrame.as_bytes(), &self.id().0, &public, &position.to_be_bytes(), body].concat()
    }

    pub(crate) fn local_commit(&self, position: u64) -> Option<Vec<u8>> {
        if !fold_step::retained(position, self.retained_floor().0) { return None; }
        let (time, digest) = self.commits.get(&position)?;
        let key = rtdb_crypto::local::LocalKey::derive(&self.key, &self.id().0);
        let mut seal = [[0].as_slice(), &time.0.to_be_bytes(), digest].concat();
        let signature = key.sign(&self.message(position, key.public(), &seal));
        seal.extend(signature);
        Some(seal)
    }

    pub(crate) fn open_commit(&self, position: u64, seal: &[u8]) -> Option<(i64, Digest)> {
        use rtdb_crypto::local::LocalKey;
        let public = LocalKey::derive(&self.key, &self.id().0).public();
        let (body, signature) = seal.split_at_checked(41)?;
        if fold_step::is_genesis(position) || !LocalKey::verify(&public, &self.message(position, public, body), signature) { return None; }
        Self::commit_fields(body)
    }

    fn commit_fields(body: &[u8]) -> Option<(i64, Digest)> {
        let (&0, fields) = body.split_first()? else { return None };
        let (stamp, digest) = fields.split_at_checked(8)?;
        let Ok(stamp) = stamp.try_into() else { return None };
        let Ok(digest) = digest.try_into() else { return None };
        Some((i64::from_be_bytes(stamp), digest))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Engine {
    #[cfg(test)]
    pub(crate) fn fork_at(&self, source: &HeadState, mut child: Self, root: u64) -> Result<Self> {
        // A cut that this database inherited is one of its own too.
        let at = source.cut();
        let birth = TimedCut { basis: Cut::new(self.id().0, at.basis.position()), ..at };
        let digest = self.commits.get(&birth.basis.position()).ok_or_else(invalid)?.1;
        let edge = rtdb_catalog::publish::ForkEdge {
            predecessor: SpaceId::catalog(self.id()), through: rtdb_storage_encoding::coord::Lsn(root),
            frontier: Version(root), evidence: digest,
        };
        let meta = DbHead::fork_child(&self.head().meta, self.id().0, child.id().0, root, Some(birth), edge, Default::default())?;
        let head = source.with_lineage_erasures(LineageErasures::none())
            .with_meta(meta.into()).with_applied_version(Version(root));
        child.state = TransactState::new(head, self.state.memory().clone());
        child.commits = self.commits.clone();
        let after = std::ops::Bound::Excluded(birth.basis.position());
        for (at, _) in self.commits.range((after, std::ops::Bound::Unbounded)) {
            child.commits.remove(at);
        }
        child.commits.insert(root, (child.cut().system_time, digest));
        child.inherit_erases(self)?;
        Ok(child)
    }

    /// Masks what `ancestor` and its own ancestors erased so far.
    #[cfg(test)]
    pub(crate) fn inherit_erases(&mut self, ancestor: &Self) -> Result<()> {
        let told = ancestor.head().snapshot().lineage_erasures();
        let mut masks = LineageErasures::clone(self.head().snapshot().lineage_erasures());
        masks.extend_inherited(told);
        for (issuer, through) in told.applied_ledger_mark(ancestor.id().0).0 { masks.read_through(issuer, through); }
        self.state.rebase(self.head().with_lineage_erasures(Arc::new(masks)))
    }

    pub(crate) async fn verdict(
        &self, witness: &WitnessEvidence<WitnessSelection, rtdb_read::summary_witness::SummaryWitness>,
        scope: &ScopeFilter, now: Timestamp,
    ) -> Result<std::result::Result<Option<Timestamp>, u64>> {
        use rtdb_tx_contract::premises::LiveWitness;
        Ok(match rtdb_tx::transact::live_witness(self.head(), self.buffers(), witness, scope, now).await? {
            LiveWitness::Invalidated { at } => Err(at.0),
            LiveWitness::Stable { expiry } => Ok(expiry),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn watch(
        &self, dependency: &QueryWitness, scope: &ScopeFilter,
    ) -> Result<WitnessEvidence<WitnessSelection, rtdb_read::summary_witness::SummaryWitness>> {
        let replay = rtdb_tx::transact::open_query_replay(
            self.id().uuid(), self.storage.keys.as_ref(), &self.storage.answers, dependency, |_, _| Ok(()),
        ).await?;
        let (witness, _) = replay.into_live_witness(|erasures, at| self.head().check_answer_erasure(erasures, at))?;
        witness.check_context(self.id().0, self.head().incarnation(), scope)?;
        Ok(witness)
    }
}

#[cfg(test)]
mod tests {
    use super::{Stamp, SubmitRoute, Witness, fold_step};

    #[test]
    fn volatile_commits_chain_the_same_bytes_as_journalled_commits() {
        use super::{DatabaseId, Decision, DecisionScope, Engine, LogId, Submit, Timestamp, inline};
        use rtdb_domain::retry_identity::RetryIdentity;
        use rtdb_schema::model::{ColumnDef, ColumnType, PrimaryKey, TableDef, TableName, Value};
        use rtdb_submit::submit::{Mutation, PutRow, Term};

        let id = DatabaseId([0x42; 16]);
        let ports = rtdb_effects::system::effects();
        let mut volatile = Engine::open(id.0, [0x11; 32].into(), &ports, crate::local::DEFAULT_IMAGE_LIMIT).unwrap();
        let mut journalled = volatile.clone();
        let scope = DecisionScope::unrestricted();
        let table = TableName::new("app", "items").unwrap();
        let define = Mutation::Define(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        });
        let put = |tag, size| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: PrimaryKey { prefix: b"one".to_vec(), suffix: vec![tag] },
                units: [b"unit/tenant".to_vec()].into(),
                valid_from: None, valid_to: None, expires: None,
                columns: [("body".into(), Term::Value(Value::Utf8("v".repeat(size))))].into(),
            },
        };
        for (tag, ops) in [(1, vec![define]), (2, vec![put(1, 128)]), (3, vec![put(2, 1), put(3, 16_384)])] {
            let submit = Submit {
                database_id: LogId::of(id).bytes(), retry_key: RetryIdentity::perpetual([tag; 16]).unwrap(),
                guards: vec![], ops, blinding: None, within: None,
            };
            let at = Timestamp(i64::from(tag));
            let decision = inline(journalled.prepare(&submit, [9; 32], &scope, at)).unwrap();
            let Decision::Append { next, evidence, .. } = decision else { panic!("expected an append") };
            assert_eq!(volatile.decide(&submit, [9; 32], &scope, at).unwrap(), evidence);
            journalled = *next;
            assert_eq!(volatile.cut(), journalled.cut());
            assert_eq!(volatile.commits, journalled.commits);
        }
    }

    #[test]
    fn local_write_binds_the_writer_and_never_wraps_the_head() {
        let write = fold_step::local_write(u64::MAX - 1, 7);
        assert_eq!(write.answer_floor, 7);
        assert!(write.writer_bound);
        assert_eq!(write.counter_epoch, 1);
        assert_eq!(write.position, Some(u64::MAX));
        assert_eq!(fold_step::local_write(u64::MAX, 7).position, None);
    }

    #[test]
    fn write_time_separates_expiry_authority_from_commit_order() {
        assert_eq!(fold_step::clock_move(None, -5), Some(-5));
        assert_eq!(fold_step::clock_move(Some(-5), -5), None);
        assert_eq!(fold_step::clock_move(Some(-5), -6), None);
        assert_eq!(fold_step::clock_move(Some(-5), -4), Some(-4));
        let first = fold_step::write_times(None, -5, 10);
        assert_eq!((first.lower, first.upper, first.census), (-5, -5, 10));
        let behind = fold_step::write_times(Some(7), 3, 5);
        assert_eq!((behind.observed, behind.lower, behind.upper, behind.census), (3, 7, 7, 5));
        let ahead = fold_step::write_times(Some(7), 12, 10);
        assert_eq!((ahead.lower, ahead.upper, ahead.census), (7, 12, 12));
    }

    #[test]
    fn head_precedes_genesis_and_foreign_submissions_precede_expiry() {
        assert!(matches!(fold_step::stamp_source(0, 0), Some(Stamp::Head)));
        assert!(matches!(fold_step::stamp_source(0, 1), Some(Stamp::Genesis)));
        assert!(matches!(fold_step::stamp_source(1, 2), Some(Stamp::Batch)));
        assert!(fold_step::stamp_source(2, 1).is_none());
        assert!(matches!(fold_step::submit_route(false, true), SubmitRoute::Foreign));
        assert!(matches!(fold_step::submit_route(true, true), SubmitRoute::Expired));
        assert_eq!(fold_step::successor(u64::MAX), None);
    }

    #[test]
    fn inline_witnesses_are_sealed_without_being_recorded() {
        assert_eq!(fold_step::witness_work(Witness::Inline), (false, true));
        assert_eq!(fold_step::witness_work(Witness::Recorded), (true, true));
        assert_eq!(fold_step::witness_work(Witness::Unasked), (false, false));
        assert!(fold_step::scan_isolated(9, 10));
        assert!(!fold_step::scan_isolated(10, 10));
        assert!(!fold_step::generation_matches(1, 2));
        assert!(!fold_step::advances(3, 3));
    }
}
