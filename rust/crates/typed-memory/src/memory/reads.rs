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
use rtdb_typed::query::SectionCursor;
use super::memory_step::{PublicationCheck, SubjectAccess};
use std::num::NonZeroU32;
use rtdb_typed::erase::binding::{
    self, MemberSubjectPosition, SubjectPage, SubjectPart, SubjectScan, require_subject_routes,
};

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
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ScopeFilter,
    ) -> Result<MemoryJoinOrder, read::ReadRefusal> {
        let report = read::ReadReport::default();
        let choice = self.plan_with_report(at, request, scope, &report)
            .map_err(|reason| report.refusal(reason))?;
        Ok(MemoryJoinOrder { choice, custody_edep: report.evidence().cover })
    }

    fn plan_with_report(
        &self,
        at: Option<u64>,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ScopeFilter,
        report: &read::ReadReport,
    ) -> Result<rtdb_typed::planning::PlanChoice<Vec<usize>>> {
        self.require_ordinary_history()?;
        rtdb_typed::planning::validate_join_order_request(request)?;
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
            report.observe_cover(state.custody_edep)?;
            report.observe_cover(family.mask_cover(id)?)?;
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
        let choice = rtdb_typed::planning::plan_join_order_from_source(&source, request, access)?;
        let check = rtdb_typed::planning::validate_join_order_choice(request, &choice);
        step::validated(choice, check)
    }

    /// One member exchange, at one table and one place. A candidate left
    /// unread with an empty hit list still needs its exclusive continuation.
    #[allow(clippy::too_many_arguments)]
    pub async fn family_subject_member_page(
        &self, routes: &Predicate, subject: Digest, ceiling: Option<u64>, limit: u32,
        position: Option<MemberSubjectPosition>, scope: &ScopeFilter, budget: usize, rows: NonZeroU32,
    ) -> Result<SubjectPage, read::ReadRefusal> {
        let report = read::ReadReport::default();
        let reader = match scope {
            ScopeFilter::PublicOnly => step::Reader::Public,
            ScopeFilter::Scoped { .. } => step::Reader::Scoped,
            ScopeFilter::Unrestricted => step::Reader::Unrestricted,
        };
        self.read_family_subject_member(routes, subject, ceiling, limit, position, scope, budget, rows, &report)
            .await
            .map_err(|reason| report.refusal(rtdb_budget::memory::end_of_read(reason, step::disclose_work(reader))))
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_family_subject_member(
        &self, routes: &Predicate, subject: Digest, ceiling: Option<u64>, limit: u32,
        position: Option<MemberSubjectPosition>, scope: &ScopeFilter, budget: usize, rows: NonZeroU32,
        report: &read::ReadReport,
    ) -> Result<SubjectPage> {
        let invalid = || Anomaly::from_code(
            rtdb_typed::errors::INVALID_PREDICATE, "Invalid family binding selection",
        );
        let position = position.unwrap_or_default();
        let start = memory_step::subject_start(SubjectScan::selects_routes(routes), position.table, position.part, limit)
            .ok_or_else(invalid)?;
        if reads_w31_step::resumes_outside(position.after.as_ref().map(|at| routes.admits_place(&at.place))) {
            return Err(invalid());
        }
        self.check_fault("read")?;
        let selected = ceiling.map_or(BasisSelector::Head, |version| BasisSelector::Exact(Version(version)));
        let basis = self.open_retained(selected)?;
        let cut = TimedCut {
            basis: basis.cut(),
            system_time: basis.recorded_time()
                .unwrap_or(Timestamp::MIN)
        };
        let ceiling = cut.basis.position();
        let held = basis.into_coverage().as_ref();
        let member = DatabaseId(self.id);
        let (epoch, erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            report.observe_cover(held.custody_edep)?;
            report.observe_cover(family.mask_cover(member)?)?;
            (family.erase_epoch(), family.closed_units(member), family.reflect(member, held)?)
        };
        let names = [binding::table(), binding::attachment_table()];
        self.require_member_routes(&names, held, routes, scope)?;
        let cover = report.evidence().cover;
        let mut result = SubjectPage { ceiling, custody_edep: cover, ..Default::default() };
        for (index, name) in names.iter().enumerate().skip(start) {
            let Some(table) = held.tables.get(name) else { continue };
            let after = memory_step::subject_resume(start, index, position.after);
            let (place, after) = match after {
                Some(at) if !at.suffix.is_empty() => (Some(at.place.clone()), Some(at)),
                at => {
                    let (mut next, ranges) = SubjectScan::places_after(routes, at.as_ref().map(|pos| pos.place.as_slice()));
                    for (lo, hi) in ranges {
                        if let Some((_, place)) = table.place_directory.range::<_, Vec<u8>>(lo..hi).next()
                            && next.as_ref().is_none_or(|previous| place < previous)
                        {
                            next = Some(place.clone());
                        }
                    }
                    (next, None)
                }
            };
            let part = if let Some(place) = place {
                if !routes.admits_place(&place) { return Err(invalid()); }
                let scan = SubjectScan::for_table(
                    name.clone(), [place.clone()].into(), BTreeSet::new(), subject, Version(ceiling),
                ).ok_or_else(invalid)?;
                let limit = if rtdb_effects::buggify!("typed_memory.reads.tight_subject_page", 120_000) {
                    limit.min(2)
                } else { limit };
                if rtdb_effects::buggify!("typed_memory.reads.yield_subject_page", 100_000) {
                    rtdb_effects::yield_now().await;
                }
                let source = source::MemorySections::new(self, cut, scope, held, &carries, &erased);
                let mut budget = source::Budget::new(budget);
                let page = read::read_subject_candidates(
                    &source, &mut budget, &table.def, &scan.page(limit, None), cut, scope,
                    erasure_fingerprint(&erased), self.state.incarnation, after, rows,
                ).await?;
                SubjectPart::from_candidates(page, place, member, cut.system_time, cover).ok_or_else(invalid)?
            } else {
                SubjectPart::default()
            };
            result = part.finish(ceiling, index as u32, 0, held.tables.contains_key(&binding::attachment_table()), cover);
            break;
        }
        let family = self.erasures.lock().expect("memory erase ledger");
        if !memory_step::scan_mask(epoch, family.erase_epoch()) {
            report.observe_cover(family.mask_cover(member)?)?;
            let kind = Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable);
            return Err(Anomaly::from_code(kind.code(), "The family erase mask moved during the subject scan"));
        }
        Ok(result)
    }

    fn require_member_routes(
        &self, names: &[TableName; 2], held: &State, routes: &Predicate, scope: &ScopeFilter,
    ) -> Result<()> {
        for name in names {
            for state in [self.state.as_ref(), held] {
                let table = state.tables.get(name);
                let label_column = table.and_then(|table| table.visibility.as_ref())
                    .map(|visibility| visibility.column.as_str());
                match memory_step::subject_access(
                    name == &routes.table, table.is_some(), label_column == Some(rtdb_typed::model::PLACE),
                ) {
                    SubjectAccess::Skip => continue,
                    SubjectAccess::Refuse => return Err(rtdb_domain::scope::ProtectedRowUnreadable.into()),
                    SubjectAccess::CheckRoutes => require_subject_routes(scope, label_column, &routes.places, &routes.families)?,
                }
            }
        }
        Ok(())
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

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_at(
        &self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        now: Timestamp, clock: Option<read::WorkClock<'_>>, report: &read::ReadReport, target: AnswerTarget<'_>,
    ) -> Result<MemoryRead> {
        use rtdb_typed::count_contributors;

        self.check_fault("read")?;
        let held = count_contributors::redemption(queries, at.is_some())?;
        let (unwitnessed, recorded) = (options.witness == AnswerWitness::Unasked, options.witness == AnswerWitness::Recorded);
        if recorded && matches!(&target, AnswerTarget::Memory) && self.publication.is_journaled() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Recorded reads require the owning durable session"));
        }
        if reads_w31_step::redeems_unwitnessed(unwitnessed, held.is_some()) {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A read of count contributors presents its recorded answer"));
        }
        let at = at.unwrap_or(self.head);
        if self.observe_terminal(now).is_some_and(|seal| !seal.admits(at)) {
            return Err(Anomaly::gone("The cut is outside the terminal hold"));
        }
        let basis = self.open_retained(BasisSelector::Exact(Version(at))).map_err(|error| {
            if held.is_some() { AnswerReadToken::invalid() } else { error }
        })?;
        let cut = TimedCut { basis: basis.cut(), system_time: basis.recorded_time().unwrap_or(Timestamp::MIN) };
        let cut_token = TokenSealer::new(self.id).seal::<ReadCutToken>(
            cut.basis.position(), &self.key, &cut.system_time.0.to_be_bytes(),
        )?.into_bytes();
        let state = basis.into_coverage().as_ref();
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            if !queries.is_empty() {
                report.observe_cover(state.custody_edep)?;
                report.observe_cover(family.mask_cover(id)?)?;
            }
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions = state.definitions.as_ref();
        let mut source = source::MemorySections::new(self, cut, scope, state, &carries, &erased);
        if !recorded { source.series_purpose = read::series::Purpose::Page; }
        let erasures = erasure_fingerprint(&erased);
        let mut budget = source::Budget::new(budget);
        let redemption = if let Some((query, request)) = held {
            let observation = self.open_recorded_answer(&request.handle, &request.answer_recipe, &erased)?;
            let mut query = count_contributors::query_at(&observation, query, cut.basis, self.state.incarnation, scope)?;
            let defined = definitions.get(&query.predicate.table).ok_or_else(AnswerReadToken::invalid)?;
            count_contributors::rebind_cursor(&source, defined, scope, erasures, self.state.incarnation, &mut query)?;
            Some(([query], observation, request))
        } else {
            None
        };
        let queries = redemption.as_ref().map_or(queries, |(queries, _, _)| queries.as_slice());
        if rtdb_effects::buggify!("typed_memory.reads.yield_before_eval", 80_000) {
            rtdb_effects::yield_now().await;
        }
        let mut result = read::TypedPages::plan(queries)
            .with_max_page_bytes(options.max_page_bytes)
            .evaluate(
                &mut source, &mut budget, definitions, cut, scope,
                erasures, self.state.incarnation, clock, report,
            ).await?;
        if rtdb_effects::buggify!("typed_memory.reads.yield_after_eval", 80_000) {
            rtdb_effects::yield_now().await;
        }
        if let Some(([query], observation, request)) = &redemption {
            let defined = &definitions[&query.predicate.table];
            let answer = &mut result.answers[0];
            answer.count_contributors = Some(count_contributors::page(
                &source, defined, &mut budget, scope, query, cut, answer, observation, request,
            ).await?);
            answer.check_page_bytes(options.max_page_bytes)?;
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            let current = family.closed_units(id);
            report.observe_cover(family.mask_cover(id)?)?;
            observation.erasure().check(|unit| current.contains(unit), |_, _| false)?;
            return Ok(MemoryRead {
                cut, order_time: self.order_time(), result, witnesses: vec![None], recorded_answers: if recorded { vec![None] } else { vec![] }, fuse_records: BTreeMap::new(),
                custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded { cut }, cut_token,
            });
        }
        let witnesses = result.answers.iter().zip(queries).map(|(answer, query)| {
            if unwitnessed { return Ok(None); }
            let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
            let evidence = WitnessEvidence::new(cut, self.state.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
            let Some(payload) = evidence.encode()? else {
                return if matches!(query.shape, Shape::EmptyRange { .. }) { Err(DerivedReadToken::invalid()) } else { Ok(None) };
            };
            TokenSealer::new(self.id).seal::<DerivedReadToken>(0, &self.key, &payload)
                .map(|sealed| Some(GuardToken::sealed(sealed.into_bytes()).encode()))
        }).collect::<Result<_>>()?;
        // A later page or fused component can fail or be cancelled before the caller gets any handles.
        let mut pending = Vec::new();
        let records = result.record_pages(
            &source, &mut budget, definitions, cut, self.state.incarnation, scope, queries, recorded,
            |record| self.stage_read_answer(record, &mut pending),
        ).await?;
        let recorded_answers = records.answers;
        let fuse_records = records.components;
        let empty_range = queries.iter().any(|query| matches!(query.shape, Shape::EmptyRange { .. }));
        let check = memory_step::publication_check(empty_range, !pending.is_empty());
        if !matches!(check, PublicationCheck::NoCheck) {
            // Another family member may have erased inputs across an await. Validate the entire
            // batch under the ledger lock before publishing any observations.
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            let closed = family.closed_units(id);
            if matches!(check, PublicationCheck::MaskAndRecords) && closed != erased {
                report.observe_cover(family.mask_cover(id)?)?;
                return Err(DerivedReadToken::invalid());
            }
            for (_, held) in &pending {
                held.erasure.check(|unit| closed.contains(unit), |_, _| false)?;
            }
            if let AnswerTarget::Journal(record) = target {
                // No live answer exists until the authenticated record installs.
                // Encoding a fused read includes every component, once per handle.
                *record = self.encode_answer_batch(pending)?;
            } else if !pending.is_empty() {
                // A page cursor and a replay token have independent lifetimes. Even an exhausted
                // page can issue a guard, and fetching it never consumes an earlier page's token.
                let mut answers = self.answers.lock().expect("memory answer holds");
                for (handle, held) in pending {
                    if !answers.contains_key(&handle) {
                        answers.insert(handle, Arc::new(held));
                    }
                }
            }
        }
        Ok(MemoryRead { cut, order_time: self.order_time(), result, witnesses, recorded_answers, fuse_records, custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded { cut }, cut_token })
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
