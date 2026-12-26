//! Captures typed reads and issues observations at the admitted memory cut.

use super::*;
use super::memory_step::{PublicationCheck, SubjectAccess};
use rtdb_typed::{
    erase::binding::{self, SubjectHit, SubjectPage, SubjectRows, SubjectScan, require_subject_routes},
    filter::Keyset,
    query::{Answer, effective_limit},
};

impl MemoryDatabase {
    /// Plan a bounded multiway join order directly against cut-consistent snapshot
    /// statistics without exposing raw table counts or sketches outside the engine.
    pub fn plan_join_order(
        &self,
        at: Option<u64>,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ReaderScope,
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
        scope: &ReaderScope,
        report: &read::ReadReport,
    ) -> Result<rtdb_typed::planning::PlanChoice<Vec<usize>>> {
        rtdb_typed::planning::validate_join_order_request(request)?;
        let selected = at.map_or(BasisSelector::Head, |version| BasisSelector::Exact(Version(version)));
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
            let governed = state.tables.get(table).is_some_and(|held| held.visibility.is_some());
            (scope.for_table(governed) != RowAccess::Hidden).then(|| state.definitions.get(table))?.map(|held| &held.def)
        })?;
        let access = request.stats_access(scope);
        let source = stats::MemorySnapshotStats { cut, state, scope, erased: &erased };
        // Per-table governance (`table.visibility`) and `scope.for_table(...)` are enforced
        // inside `MemorySnapshotStats` on every lookup; ungoverned public tables remain
        // eligible for public and scoped readers while governed tables always withhold stats.
        let choice = rtdb_typed::planning::plan_join_order_from_source(&source, request, access)?;
        rtdb_typed::planning::validate_join_order_choice(request, &choice)?;
        Ok(choice)
    }

    /// Reads one member of the caller's fixed family enumeration using the member's admitted scope.
    /// The caller retains the returned issuance ceiling and exclusive keyset for this member.
    #[allow(clippy::too_many_arguments)]
    pub async fn family_subject_member_page(
        &self,
        routes: &Predicate,
        subject: Digest,
        ceiling: Option<u64>,
        limit: u32,
        keyset: Option<Keyset>,
        scope: &ReaderScope,
        budget: usize,
    ) -> Result<SubjectPage, read::ReadRefusal> {
        let report = read::ReadReport::default();
        self.read_family_subject_member(routes, subject, ceiling, limit, keyset, scope, budget, &report)
            .await
            .map_err(|reason| report.refusal(reason))
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_family_subject_member(
        &self,
        routes: &Predicate,
        subject: Digest,
        ceiling: Option<u64>,
        limit: u32,
        keyset: Option<Keyset>,
        scope: &ReaderScope,
        budget: usize,
        report: &read::ReadReport,
    ) -> Result<SubjectPage> {
        let invalid = || Anomaly::from_code(
            rtdb_typed::errors::INVALID_PREDICATE, "Invalid family binding selection",
        );
        if !SubjectScan::selects_routes(routes) {
            return Err(invalid());
        }
        let selected = ceiling.map_or(BasisSelector::Head, |version| BasisSelector::Exact(Version(version)));
        let basis = self.open_retained(selected)?;
        let ceiling = basis.cut().position();
        let held = basis.into_coverage().as_ref();
        let member = DatabaseId(self.id);
        let epoch = {
            let family = self.erasures.lock().expect("memory erase ledger");
            report.observe_cover(held.custody_edep)?;
            report.observe_cover(family.mask_cover(member)?)?;
            family.erase_epoch()
        };
        let mut parts = Vec::new();
        for name in [binding::table(), binding::attachment_table()] {
            for state in [self.state.as_ref(), held] {
                let table = state.tables.get(&name);
                let label_column = table.and_then(|table| table.visibility.as_ref())
                    .map(|visibility| visibility.column.as_str());
                match memory_step::subject_access(
                    name == routes.table, table.is_some(), label_column == Some(rtdb_typed::model::PLACE),
                ) {
                    SubjectAccess::Skip => continue,
                    SubjectAccess::Refuse => return Err(rtdb_value::labels::ProtectedRowUnreadable.into()),
                    SubjectAccess::CheckRoutes => require_subject_routes(scope, label_column, &routes.places, &routes.families)?,
                }
            }
            if !held.tables.contains_key(&name) { continue; }
            let scan = SubjectScan::for_table(
                name, routes.places.clone(), routes.families.clone(), subject, Version(ceiling),
            ).ok_or_else(invalid)?;
            let page_limit = if rtdb_effects::buggify!("typed_memory.reads.tight_subject_page", 120_000) {
                limit.min(2).max(1)
            } else {
                limit
            };
            let query = scan.page(page_limit, keyset.clone());
            parts.push(self.read_subject_rows(query, member, ceiling, scope, budget, report).await?);
        }
        let family = self.erasures.lock().expect("memory erase ledger");
        if family.erase_epoch() != epoch {
            let kind = Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable);
            return Err(Anomaly::from_code(kind.code(), "The family erase mask moved during the subject scan"));
        }
        SubjectPage::of_parts(parts, keyset.as_ref(), limit, ceiling, report.evidence().cover).map_err(|_| Anomaly::from_code(
            rtdb_index::errors::CORRUPT_SECTION, "A page of family bindings does not move on from its position",
        ))
    }

    async fn read_subject_rows(
        &self, mut query: Query, member: DatabaseId, ceiling: u64,
        scope: &ReaderScope, budget: usize, report: &read::ReadReport,
    ) -> Result<SubjectRows> {
        let mut page = SubjectRows::default();
        let now = self.cut().system_time;
        // SubjectPage exposes only a keyset and ceiling for resumption, never an answer token.
        let options = ReadOptions { witness: AnswerWitness::Inline, ..Default::default() };
        let malformed = || Anomaly::from_code(
            rtdb_typed::errors::INVALID_PREDICATE, "The binding section did not return an ordered page",
        );
        loop {
            if rtdb_effects::buggify!("typed_memory.reads.yield_subject_page", 100_000) {
                rtdb_effects::yield_now().await;
            }
            let mut read = self.read_at(
                std::slice::from_ref(&query), Some(ceiling), scope, budget, options, now, None, report,
            ).await?;
            let (rows, section) = match read.result.answers.pop().ok_or_else(malformed)?.answer {
                Answer::Rows { rows, resume } => {
                    page.stop = resume;
                    (rows, None)
                }
                Answer::SectionRows { rows, resume } => (rows, Some(resume)),
                _ => return Err(malformed()),
            };
            let Shape::Rows { order, limit, .. } = &query.shape else { unreachable!() };
            for (row, _) in rows {
                let key = Keyset::of_page(order, &row, query.predicate.spans_places(), false);
                let hit = SubjectHit::from_row(member, row, read.cut.system_time).ok_or_else(malformed)?;
                page.rows.push((key.clone(), hit));
                if page.rows.len() == effective_limit(*limit) {
                    page.stop = Some(key);
                    return Ok(page);
                }
            }
            let Some(section) = section else { return Ok(page) };
            query.section_after = Some(section);
        }
    }

    fn stage_read_answer(
        &self, answer: RecordedAnswer, pending: &mut Vec<(AnswerHandle, HeldAnswer)>,
    ) -> Result<AnswerObservation> {
        let (handle, body, recipe) = answer.record_parts()?;
        let sealer = TokenSealer::new(self.id);
        let sealed = sealer.seal::<AnswerReadToken>(0, &self.key, &handle.to_bytes())?.into_bytes();
        let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();
        pending.push((handle, HeldAnswer { body, erasure: answer.erasure().clone() }));
        Ok(AnswerObservation { sealed, recipe })
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_at(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize, options: ReadOptions,
        now: Timestamp, clock: Option<read::WorkClock<'_>>, report: &read::ReadReport,
    ) -> Result<MemoryRead> {
        self.evaluate_at(queries, at, scope, budget, options, now, clock, report).await
            .map_err(|error| rtdb_budget::memory::end_of_read(error, matches!(scope, ReaderScope::Unrestricted)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_at(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize, options: ReadOptions,
        now: Timestamp, clock: Option<read::WorkClock<'_>>, report: &read::ReadReport,
    ) -> Result<MemoryRead> {
        use rtdb_typed::count_contributors;

        self.check_fault("read")?;
        let held = count_contributors::redemption(queries, at.is_some())?;
        let (unwitnessed, recorded) = (options.witness == AnswerWitness::Unasked, options.witness == AnswerWitness::Recorded);
        if unwitnessed && held.is_some() {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A read of count contributors presents its recorded answer"));
        }
        let at = at.unwrap_or(self.head);
        let basis = self.open_retained(BasisSelector::Exact(Version(at))).map_err(|error| {
            if held.is_some() { AnswerReadToken::invalid() } else { error }
        })?;
        let cut = TimedCut { basis: basis.cut(), system_time: basis.recorded_time().unwrap_or(Timestamp::MIN) };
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
                custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded,
            });
        }
        let witnesses = result.answers.iter().zip(queries).map(|(answer, query)| {
            if unwitnessed { return Ok(None); }
            let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
            let evidence = WitnessEvidence::new(cut, self.state.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
            let Some(payload) = evidence.encode()? else {
                return if matches!(query.shape, Shape::EmptyRange { .. }) { Err(DerivedReadToken::invalid()) } else { Ok(None) };
            };
            TokenSealer::new(self.id).seal::<DerivedReadToken>(0, &self.key, &payload).map(|sealed| Some(sealed.into_bytes()))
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
            if !pending.is_empty() {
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
        Ok(MemoryRead { cut, order_time: self.order_time(), result, witnesses, recorded_answers, fuse_records, custody_edep: report.evidence().cover, evidence: CutEvidence::Embedded })
    }

    pub async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize, now: Timestamp,
        clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        self.read_bounded(queries, at, scope, budget, None, now, clock).await
    }

    /// Evaluates typed queries at `at` while bounding each materialized output page to at most
    /// `max_page_bytes` without clamping the internal corpus-scan `budget`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_bounded(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize,
        max_page_bytes: Option<u64>, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        self.read_with_options(queries, at, scope, budget, ReadOptions { max_page_bytes, ..Default::default() }, now, clock).await
    }

    /// Evaluate at one retained cut, optionally skipping both individual and fused answer observations.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        let report = read::ReadReport::from(clock.is_some());
        self.read_at(queries, at, scope, budget, options, now, clock, &report)
            .await.map_err(|reason| report.refusal(reason))
    }
}
