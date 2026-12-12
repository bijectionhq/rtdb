//! Captures typed reads and issues observations at the admitted memory cut.

use super::*;

impl MemoryDatabase {
    async fn read_at(
        &self, queries: &[Query], at: u64, scope: &ReaderScope, budget: usize, now: Timestamp, clock: Option<read::WorkClock<'_>>,
        report: &read::ReadReport,
    ) -> Result<MemoryRead> {
        use rtdb_typed::count_contributors;

        let held = match queries {
            [query @ Query { shape: Shape::CountContributors(request), .. }] => Some((query, request)),
            _ => None,
        };
        let state = self.retained(at).map_err(|error| {
            if held.is_some() { AnswerReadToken::invalid() } else { error }
        })?;
        let cut = self.timed_cut(at, state);
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            if !queries.is_empty() {
                report.observe_edep(state.edep_max.max(family.mask_edep(id)));
            }
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions: BTreeMap<_, _> = state.tables.iter().map(|(name, table)| (name.clone(), table.def.clone())).collect();
        let mut source = source::MemorySections::new(self, cut, scope, state, &carries, &erased);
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
        let mut result = read::answer(
            &mut source, &mut budget, &definitions, queries, cut, scope,
            erasures, self.state.incarnation, clock, report,
        ).await?;
        if let Some(([query], observation, request)) = &redemption {
            let defined = &definitions[&query.predicate.table];
            let answer = &mut result.answers[0];
            answer.count_contributors = Some(count_contributors::page(
                &source, defined, &mut budget, scope, query, cut, answer, observation, request,
            ).await?);
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            let current = family.closed_units(id);
            report.observe_edep(family.mask_edep(id));
            observation.erasure().check(|unit| current.contains(unit), |_, _| false)?;
            return Ok(MemoryRead {
                cut, result, witnesses: vec![None], recorded_answers: vec![None],
                edep_max: report.edep_max(), evidence: CutEvidence::Embedded,
            });
        }
        let witnesses = result.answers.iter().zip(queries).map(|(answer, query)| {
            let Some(footprint) = answer.read_footprint().and_then(|footprint| footprint.derived.clone()) else { return Ok(None) };
            let evidence = WitnessEvidence::new(cut, self.state.incarnation, scope, WitnessSelection::from(&query.predicate), footprint, now);
            let Some(payload) = evidence.encode()? else {
                return if matches!(query.shape, Shape::EmptyRange { .. }) { Err(DerivedReadToken::invalid()) } else { Ok(None) };
            };
            TokenSealer::new(self.id).seal::<DerivedReadToken>(0, &self.key, &payload).map(|sealed| Some(sealed.into_bytes()))
        }).collect::<Result<_>>()?;
        let mut recorded_answers = Vec::with_capacity(queries.len());
        for (answer, query) in result.answers.iter().zip(queries) {
            let Some(answer) = RecordedAnswer::record(&source, &mut budget, &definitions, cut, self.state.incarnation, scope, query, answer).await? else {
                recorded_answers.push(None);
                continue;
            };
            let (handle, body, recipe) = answer.record_parts()?;
            let sealer = TokenSealer::new(self.id);
            let sealed = sealer.seal::<AnswerReadToken>(0, &self.key, &handle.to_bytes())?.into_bytes();
            let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();
            let erasure = answer.erasure().clone();
            self.answers.lock().expect("memory answer holds").insert(handle, HeldAnswer { body, erasure });
            recorded_answers.push(Some(AnswerObservation { sealed, recipe }));
        }
        if queries.iter().any(|query| matches!(query.shape, Shape::EmptyRange { .. })) {
            let family = self.erasures.lock().expect("memory erase ledger");
            let id = DatabaseId(self.id);
            if family.closed_units(id) != erased {
                report.observe_edep(family.mask_edep(id));
                return Err(DerivedReadToken::invalid());
            }
        }
        Ok(MemoryRead { cut, result, witnesses, recorded_answers, edep_max: report.edep_max(), evidence: CutEvidence::Embedded })
    }

    pub async fn read(
        &self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize, now: Timestamp,
        clock: Option<read::WorkClock<'_>>,
    ) -> Result<MemoryRead, read::ReadRefusal> {
        let report = read::ReadReport::default();
        if at.is_none() && queries.iter().any(|query| matches!(query.shape, Shape::CountContributors(_))) {
            return Err(report.refusal(AnswerReadToken::invalid()));
        }
        self.read_at(queries, at.unwrap_or(self.head), scope, budget, now, clock, &report)
            .await.map_err(|reason| report.refusal(reason))
    }
}
