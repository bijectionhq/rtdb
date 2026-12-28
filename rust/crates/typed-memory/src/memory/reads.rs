//! Captures typed reads and issues observations at the admitted memory cut.

#[path = "reads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_step;
use reads_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reads_w40_step;

use super::*;
use rtdb_index::read_token::SectionCursorToken;
use rtdb_typed_model::query::SectionCursor;
use rtdb_typed_engine::storage::{Redemption, TypedBatch, TypedStoragePort};

/// Recorded answers either join a memory transaction under the family lock
/// or leave the evaluator as an uninstalled batch owned by the WAL session.
enum AnswerTarget<'a> {
    Memory,
    Journal(&'a mut Option<Vec<u8>>),
}

struct ReadCutToken;

impl TokenPayload for ReadCutToken {
    const PURPOSE: &'static str = "rtdb.read/embedded-cut/v1";
    const MAX_BYTES: usize = 8;
    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

impl MemoryDatabase {
    /// Wire limits include the guard version and exclude any caller binding.
    pub const MAX_ANSWER_GUARD_BYTES: usize = GuardToken::MAX_ANSWER_BYTES;
    pub const MAX_GUARD_BYTES: usize = GuardToken::MAX_BYTES;

    fn guard_binding(
        &self, position: u64, selection: [u8; 32], guard: &[u8],
    ) -> Result<rtdb_crypto::symmetric::HmacSha256Context> {
        if !reads_w40_step::may_open(guard.len(), Self::MAX_GUARD_BYTES) || GuardToken::open(guard)?.is_empty() {
            return Err(DerivedReadToken::invalid());
        }
        let mut mac = rtdb_crypto::symmetric::HmacSha256::new(&self.key).context();
        mac.update(b"rtdb/memory/guard-binding/v1");
        mac.update(&self.id);
        mac.update(&position.to_be_bytes());
        mac.update(&selection);
        mac.update(guard);
        Ok(mac)
    }

    /// Bind an issued guard to the caller's selection. Submit still authenticates
    /// the inner premise and checks it against the current database.
    pub fn bind_guard(&self, position: u64, selection: [u8; 32], guard: &[u8]) -> Result<Vec<u8>> {
        let tag = self.guard_binding(position, selection, guard)?.sign();
        let mut bound = Vec::with_capacity(tag.len() + guard.len());
        bound.extend_from_slice(&tag);
        bound.extend_from_slice(guard);
        Ok(bound)
    }

    /// Recover the versioned guard only under the selection that held it.
    pub fn admit_guard<'a>(&self, position: u64, selection: [u8; 32], bound: &'a [u8]) -> Result<&'a [u8]> {
        let (tag, guard) = bound.split_first_chunk::<32>().ok_or_else(DerivedReadToken::invalid)?;
        if !self.guard_binding(position, selection, guard)?.verify(tag) {
            return Err(DerivedReadToken::invalid());
        }
        Ok(guard)
    }

    /// Carry a continuation from this writer's page. A different writer
    /// or position cannot supply a cursor for the selected cut.
    pub fn seal_section_cursor(&self, cut: Cut, cursor: &SectionCursor) -> Result<Vec<u8>> {
        if !reads_w40_step::is_of_cut(cut.database_id() == self.id, cursor.cut == cut) { return Err(SectionCursorToken::invalid()); }
        Ok(TokenSealer::new(self.id).seal::<SectionCursorToken>(0, &self.key, &cursor.encode()?)?.into_bytes())
    }

    /// The outer cursor is an address. Only its authenticated payload can resume a query.
    pub fn open_section_cursor(&self, cut: Cut, token: &[u8]) -> Result<SectionCursor> {
        if cut.database_id() != self.id { return Err(SectionCursorToken::invalid()); }
        let bytes = TokenSealer::new(self.id).open::<SectionCursorToken>(0, &self.key, token)?;
        SectionCursor::decode_at(cut, &bytes)
    }

    /// Local issuance binds the database, position and exact timestamp,
    /// including the placeholder at genesis. This does not sign answer bytes
    /// or establish replicated durability.
    pub fn admit_read(&self, read: &MemoryRead) -> Result<AdmittedRead> {
        use rtdb_frame_evidence::certificate::{ClientState, ReadKind, Selection, Verdict, judge};
        let position = read.cut.basis.position();
        let verdict = judge(&read.evidence, self.id, position, &Selection::default(), &ReadKind::Head,
            &mut ClientState::default(), None).map_err(|why| why.anomaly())?;
        let Verdict::Embedded { cut } = verdict else { return Err(ReadCutToken::invalid()); };
        if !reads_w31_step::admits_cut(read.cut == cut, self.admits_stamp(cut)) { return Err(ReadCutToken::invalid()); }
        let time = TokenSealer::new(self.id).open::<ReadCutToken>(position, &self.key, &read.cut_token)?;
        if time.as_slice() != cut.system_time.0.to_be_bytes() { return Err(ReadCutToken::invalid()); }
        Ok(AdmittedRead(cut))
    }

    /// Plan a bounded multiway join order directly against cut-consistent snapshot
    /// statistics without exposing raw table counts or sketches outside the engine.
    pub fn plan_join_order(
        &self,
        at: Option<u64>,
        request: &rtdb_typed_model::operators::planning::JoinOrderPlanRequest,
        scope: &ScopeFilter,
    ) -> Result<MemoryJoinOrder, read::ReadRefusal> {
        let report = read::ReadReport::default();
        let choice = self.plan_at(at, request, scope)
            .map_err(|reason| report.refusal(reason))?;
        Ok(MemoryJoinOrder { choice })
    }

    fn plan_at(
        &self,
        at: Option<u64>,
        request: &rtdb_typed_model::operators::planning::JoinOrderPlanRequest,
        scope: &ScopeFilter,
    ) -> Result<rtdb_typed_model::operators::planning::PlanChoice<Vec<usize>>> {
        self.require_ordinary_history()?;
        rtdb_typed_model::operators::planning::validate_join_order_request(request)?;
        let selected = match step::plan_basis(at) {
            step::Basis::Head => BasisSelector::Head,
            step::Basis::Exact(version) => BasisSelector::Exact(Version(version)),
        };
        let basis = self.open_retained(selected)?;
        let cut = basis.cut().position();
        let state = basis.into_coverage().as_ref();
        let erased = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            family.closed_units(id)
        };
        // The refusal names a column and its kind, so it speaks only of a table that this scope reads.
        request.check_key_types(&|table| {
            let visibility = state.tables.get(table).map(|held| held.visibility.is_some());
            let access = match scope.for_table(step::governed(visibility)) {
                RowAccess::All => step::Access::Whole,
                RowAccess::Labels(_) => step::Access::Labels,
                RowAccess::Hidden => step::Access::Hidden,
            };
            state.definitions.get(step::definition_key(access, table)?).map(|held| &held.def)
        })?;
        let access = request.stats_access(scope);
        let source = stats::MemorySnapshotStats { cut, state, scope, erased: &erased };
        // Per-table governance (`table.visibility`) and `scope.for_table(...)` are enforced
        // inside `MemorySnapshotStats` on every lookup; ungoverned public tables remain
        // eligible for public and scoped readers while governed tables always withhold stats.
        let choice = rtdb_typed_model::operators::planning::plan_join_order_from_source(&source, request, access)?;
        let check = rtdb_typed_model::operators::planning::validate_join_order_choice(request, &choice);
        step::validated(choice, check)
    }

    fn stage_read_answer(
        &self, answer: RecordedAnswer, pending: &mut Vec<(AnswerHandle, HeldAnswer)>,
    ) -> Result<AnswerObservation> {
        let (handle, body, recipe) = answer.record_parts()?;
        let sealer = TokenSealer::new(self.id);
        let sealed = GuardToken::sealed(sealer.seal::<AnswerReadToken>(0, &self.key, &handle.to_bytes())?.into_bytes()).encode();
        let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();
        pending.push((handle, HeldAnswer { body, erasure: answer.erasure().clone() }));
        Ok(AnswerObservation { sealed, recipe })
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_at(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, clock: Option<read::WorkClock<'_>>, report: &read::ReadReport, target: AnswerTarget<'_>,
    ) -> Result<MemoryRead> {
        self.evaluate_at(queries, at, scope, budget, options, now, clock, report, target).await
            .map_err(|error| rtdb_budget::memory::end_of_read(error, matches!(scope, ScopeFilter::Unrestricted)))
    }

    fn admit_answer_target(
        &self, target: &AnswerTarget<'_>, recorded: bool, unwitnessed: bool, redeeming: bool,
    ) -> Result<()> {
        if reads_w31_step::check_owner(recorded, matches!(target, AnswerTarget::Journal(_))) && self.publication.is_journaled() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Recorded reads require the owning durable session"));
        }
        if reads_w31_step::redeems_unwitnessed(unwitnessed, redeeming) {
            return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "A read of count contributors presents its recorded answer"));
        }
        Ok(())
    }

    fn evaluation_basis(&self, at: Option<u64>, now: Timestamp, redeeming: bool) -> Result<OpenedBasis<&Arc<State>>> {
        let at = at.unwrap_or(self.head);
        if self.observe_terminal(now).is_some_and(|seal| !seal.admits(at)) {
            return Err(Anomaly::gone("The cut is outside the terminal hold"));
        }
        self.open_retained(BasisSelector::Exact(Version(at))).map_err(|error| {
            reads_w31_step::disclose_basis(redeeming, error).unwrap_or_else(AnswerReadToken::invalid)
        })
    }

    fn seal_read_cut(&self, basis: &OpenedBasis<&Arc<State>>) -> Result<(TimedCut, Vec<u8>)> {
        let cut = TimedCut { basis: basis.cut(), system_time: basis.recorded_time().unwrap_or(Timestamp::MIN) };
        let cut_token = TokenSealer::new(self.id).seal::<ReadCutToken>(
            cut.basis.position(), &self.key, &cut.system_time.0.to_be_bytes(),
        )?.into_bytes();
        Ok((cut, cut_token))
    }

    fn redeemed_read(
        &self, redemption: &Redemption<'_>, cut: TimedCut, cut_token: Vec<u8>, result: ReadResult, recorded: bool,
    ) -> Result<MemoryRead> {
        let family = self.erasures.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        let current = family.closed_units(id);
        redemption.observation().erasure().check(|unit| current.contains(unit), |_, _| false)?;
        Ok(MemoryRead {
            cut, result, witnesses: vec![None], recorded_answers: if recorded { vec![None] } else { vec![] }, fuse_records: BTreeMap::new(),
            evidence: CutEvidence::Embedded { cut }, cut_token,
        })
    }

    async fn evaluate_batch(
        source: &mut source::MemorySections<'_>, budget: &mut source::Budget, batch: &TypedBatch<'_>,
        redemption: &mut Option<Redemption<'_>>, queries: &[Query],
    ) -> Result<ReadResult> {
        if rtdb_buggify::buggify!("typed_memory.reads.yield_before_eval", 80_000) {
            super::yield_read().await;
        }
        let result = match redemption {
            Some(redemption) => MemoryStorage::redeem(source, budget, batch, redemption).await?,
            None => MemoryStorage::read(source, budget, batch, queries).await?.result,
        };
        if rtdb_buggify::buggify!("typed_memory.reads.yield_after_eval", 80_000) {
            super::yield_read().await;
        }
        Ok(result)
    }

    fn seal_witnesses(
        &self, result: &ReadResult, queries: &[Query], cut: TimedCut, scope: &ScopeFilter, now: Timestamp, unwitnessed: bool,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        result.answers.iter().zip(queries).map(|(answer, query)| {
            if unwitnessed { return Ok(None); }
            let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
            let evidence = WitnessEvidence::new(cut, self.state.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
            let Some(payload) = evidence.encode()? else {
                return Ok(None);
            };
            TokenSealer::new(self.id).seal::<DerivedReadToken>(0, &self.key, &payload)
                .map(|sealed| Some(GuardToken::sealed(sealed.into_bytes()).encode()))
        }).collect()
    }

    fn publish_answers(&self, pending: Vec<(AnswerHandle, HeldAnswer)>, target: AnswerTarget<'_>) -> Result<()> {
        if pending.is_empty() { return Ok(()); }
        // Another family member may have erased inputs across an await. Validate the entire
        // batch under the ledger lock before publishing any observations.
        let family = self.erasures.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        let closed = family.closed_units(id);
        for (_, held) in &pending {
            held.erasure.check(|unit| closed.contains(unit), |_, _| false)?;
        }
        if let AnswerTarget::Journal(record) = target {
            // No live answer exists until the authenticated record installs.
            // Encoding a fused read includes every component, once per handle.
            *record = self.encode_answer_batch(pending)?;
        } else {
            // A page cursor and a replay token have independent lifetimes. Even an exhausted
            // page can issue a guard, and fetching it never consumes an earlier page's token.
            let mut answers = self.answers.lock().expect("memory answer holds");
            for (handle, held) in pending {
                if !answers.contains_key(&handle) {
                    answers.insert(handle, Arc::new(held));
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_at(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, clock: Option<read::WorkClock<'_>>, report: &read::ReadReport, target: AnswerTarget<'_>,
    ) -> Result<MemoryRead> {
        self.check_fault("read")?;
        let held = rtdb_typed_engine::count_contributors::redemption(queries, at.is_some())?;
        let (unwitnessed, recorded) = (options.witness == AnswerWitness::Unasked, options.witness == AnswerWitness::Recorded);
        self.admit_answer_target(&target, recorded, unwitnessed, held.is_some())?;
        let basis = self.evaluation_basis(at, now, held.is_some())?;
        let (cut, cut_token) = self.seal_read_cut(&basis)?;
        let state = basis.into_coverage().as_ref();
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions = state.definitions.as_ref();
        let mut source = source::MemorySections::new(self, cut, scope, state, &carries, &erased);
        source.expiry_at = Timestamp(reads_w31_step::expiry_clock(
            cut.system_time.0, self.order_time().map(|time| time.timestamp().0), self.storage_witness().map(|time| time.0),
        ));
        if !recorded { source.series_purpose = rtdb_typed_model::read::series::Purpose::Page; }
        let erasures = erasure_fingerprint(&erased);
        let mut budget = source::Budget::new(budget);
        let mut redemption = held.map(|(query, request)| {
            let observation = self.open_recorded_answer(&request.handle, &request.answer_recipe, &erased)?;
            Redemption::admit(observation, query, request, cut.basis, self.state.incarnation, scope)
        }).transpose()?;
        let batch = TypedBatch {
            definitions, cut, scope, erasures, incarnation: self.state.incarnation, clock, report,
            max_page_bytes: options.max_page_bytes, records: recorded, columns: false,
        };
        let mut result = Self::evaluate_batch(&mut source, &mut budget, &batch, &mut redemption, queries).await?;
        if let Some(redemption) = &redemption {
            return self.redeemed_read(redemption, cut, cut_token, result, recorded);
        }
        let witnesses = self.seal_witnesses(&result, queries, cut, scope, now, unwitnessed)?;
        // A later page or fused component can fail or be cancelled before the caller gets any handles.
        let mut pending = Vec::new();
        let records = result.record_pages(
            &source, &mut budget, definitions, cut, self.state.incarnation, scope, queries, recorded,
            |record| self.stage_read_answer(record, &mut pending),
        ).await?;
        let recorded_answers = records.answers;
        let fuse_records = records.components;
        self.publish_answers(pending, target)?;
        Ok(MemoryRead { cut, result, witnesses, recorded_answers, fuse_records, evidence: CutEvidence::Embedded { cut }, cut_token })
    }

    pub async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, now: Timestamp,
        clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        let limits = step::unbounded_page(budget);
        self.read_bounded(queries, at, scope, limits.scan, limits.page, now, clock).await
    }

    /// Execute and authenticate one primary page before exposing any rows or custody evidence.
    /// The caller still owns the transport limit and the decision to release this answer.
    pub async fn read_primary_page(
        &self, query: &Query, at: Cut, scope: &ScopeFilter, scan: usize, page: usize, now: Timestamp,
    ) -> Result<MemoryRead> {
        if !reads_w40_step::is_primary_page(at.database_id() == self.id, query.primary_page_columns().is_some(), page, scan) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Expected one bounded primary page at a cut of this database"));
        }
        let options = ReadOptions { max_page_bytes: Some(page as u64), witness: AnswerWitness::Inline };
        let read = self.read_with_options(std::slice::from_ref(query), Some(at.position()), scope, scan, options, now, None)
            .await.map_err(|refusal| refusal.reason)?;
        if self.admit_read(&read)?.cut().basis != at { return Err(ReadCutToken::invalid()); }
        Ok(read)
    }

    /// Evaluates typed queries at `at` while bounding each materialized output page to at most
    /// `max_page_bytes` without clamping the internal corpus-scan `budget`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_bounded(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        max_page_bytes: Option<u64>, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        let limits = step::read_limits(budget, max_page_bytes);
        let options = ReadOptions { max_page_bytes: limits.page, ..Default::default() };
        self.read_with_options(queries, at, scope, limits.scan, options, now, clock).await
    }

    /// Evaluate at one retained cut, optionally skipping both individual and fused answer observations.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        let report = read::ReadReport::from(clock.is_some());
        self.read_at(queries, at, scope, budget, options, now, clock, &report, AnswerTarget::Memory)
            .await.map_err(|reason| report.refusal(reason))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn stage_journal_read(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<(MemoryRead, Option<Vec<u8>>), read::ReadRefusal> {
        let report = read::ReadReport::from(clock.is_some());
        let mut batch = None;
        let page = self.read_at(queries, at, scope, budget, options, now, clock, &report, AnswerTarget::Journal(&mut batch))
            .await.map_err(|reason| report.refusal(reason))?;
        Ok((page, batch))
    }
}

#[cfg(test)]
#[test]
fn bound_guard_requires_the_same_database_cut_selection_and_bytes() {
    let db = MemoryDatabase::create([1; 16], [2; 32]);
    let guard = GuardToken::sealed(vec![7]).encode();
    let mut bound = db.bind_guard(3, [4; 32], &guard).unwrap();
    assert_eq!(db.admit_guard(3, [4; 32], &bound).unwrap(), guard);
    assert!(db.admit_guard(5, [4; 32], &bound).is_err());
    assert!(db.admit_guard(3, [5; 32], &bound).is_err());
    let other = MemoryDatabase::create([5; 16], [2; 32]);
    assert!(other.admit_guard(3, [4; 32], &bound).is_err());
    *bound.last_mut().unwrap() ^= 1;
    assert!(db.admit_guard(3, [4; 32], &bound).is_err());
}
