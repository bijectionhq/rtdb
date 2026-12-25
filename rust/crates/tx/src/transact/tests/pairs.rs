//! What the judge writes, the check of its record admits and a replay repeats, for each kind of batch over each pair of table
//! features. A rule that one of the two sides lacks shows only where two features meet, so each pair is a table here.
//!
//! [`BoundedSeats::adopt_and_replay_prepared`] compares the two sides: a decision reaches it only through the check before an
//! append, and the follower replays the entry from the predecessor's head and must reach the same rows and the same head.
//! A second follower reads each record as a build with another text analyzer wrote it, which names the statistics of a text index
//! by another identity. It must reach the same rows, and then it takes over as the writer.
//! An erase by unit stages no event, so each state takes the masks of its ledger entry before the next record, as a writer does.
//! The settlement of an owner counter needs a counter that has closed, so its own tests cover it.
//!
//! The seeded test runs many batches, and a failure names its seed. `RTDB_PAIRS_SEED=<n>` repeats that one:
//! `RTDB_PAIRS_SEED=<n> cargo test --locked -p rtdb-tx a_seeded_run_of_batches -- --nocapture`.
//! `RTDB_PAIRS_FIRST=<n>` and `RTDB_PAIRS_SEEDS=<count>` choose other seeds than the first 48.
//! The simulation of a whole cell takes the same batches (`rust/crates/host/tests/sim_model.rs`).

mod batches;

use super::*;
use batches::{ACTOR, Batch, Batches, DESCENDANT, FENCE, Feature, ISSUER, PLACE, possible};
use rtdb_typed::{
    erase::binding::{self, AdoptionBirth, AdoptionEvidence, BindingIntent, BindingRef, BoundUnit, DescendantBindingProbe},
    fence::FenceRegister,
    submit::{Alternative, BoundSeedPage, Evidence, ExpiryEntry, LedgerRow, Lineage, Mutation, Refusal, SWEEP_PRINCIPAL, Submit, Write},
};
use rtdb_fold_persisted::sections::{TextEraseCorrections, TextWriteUpdates};
use rtdb_history::admission::SchemaAdmitted;
use rtdb_index::section::SectionKey;
use rtdb_value::{place::row_key, schema::Schema};

/// The evidence that the writer reads from the descendant that `ops` name: it holds each unit, bound after its birth.
fn descendant_evidence(ops: &[Mutation]) -> AdoptionEvidence {
    let mut evidence = AdoptionEvidence::default();
    for binding in ops.iter().flat_map(Mutation::binding_refs) {
        let Some(descendant) = binding.intent.descendant() else { continue };
        let through = rtdb_value::coord::Version(1);
        evidence.births.insert(descendant, AdoptionBirth { through, t_birth_hi: None, basis: Default::default() });
        evidence.probes.insert(binding.clone(), DescendantBindingProbe::Live {
            unit: binding.intent.unit(), issued: rtdb_value::coord::Version(2), basis: Default::default(),
        });
    }
    evidence
}

/// What a test runs after `batch`, over the state that only `batch` makes.
fn followers(batch: Batch) -> &'static [Batch] {
    match batch {
        Batch::Bind | Batch::BindAdd => &[Batch::Rebind, Batch::Unbind],
        Batch::Attach => &[Batch::Adopt, Batch::Unbind],
        Batch::Hold => &[Batch::Lift],
        Batch::Samples => &[Batch::Samples, Batch::EraseSamples, Batch::Samples],
        Batch::Global => &[Batch::Global],
        Batch::CloseGeneration => &[Batch::CloseGeneration],
        Batch::Fence => &[Batch::Fence],
        Batch::Count => &[Batch::Count],
        _ => &[],
    }
}

struct Pairs {
    seats: BoundedSeats,
    batches: Batches,
    /// The log position of the last record, and how many requests were made.
    position: u64,
    requests: u8,
    /// Every ledger row that a record put.
    ledger: BTreeSet<LedgerRow>,
    /// The follower of the other build's log, and whether that log goes on.
    other: TransactState,
    other_build: bool,
    /// What the erases so far hide.
    masks: rtdb_fold_core::erasure::LineageErasures,
    /// What the last request that wrote nothing was answered.
    answered: Option<Evidence>,
}

/// `record` as a build with another analyzer wrote it. `names` gives its identity of each text index.
fn of_another_build(mut record: ResolvedTransact, names: &BTreeMap<[u8; 32], [u8; 32]>) -> Result<ResolvedTransact> {
    let named = |key: SectionKey| SectionKey { identity: *names.get(&key.identity).expect("a text index of the table"), ..key };
    let Some(sections) = &mut record.appended else { return Ok(record) };
    if let Some(updates) = sections.text_writes.take() {
        let projections = updates.projections().iter().map(|(key, places)| (named(key.clone()), places.clone())).collect();
        sections.text_writes = Some(TextWriteUpdates::new(updates.cut(), projections, updates.sql_projections().clone())?);
    }
    if let Some(evidence) = sections.text_erase.take() {
        let cut = evidence.cut();
        let (places, sources) = evidence.into_transitions();
        let places = places.into_iter().map(|((key, place), labels)| ((named(key), place), labels)).collect();
        let sources = sources.into_iter().map(|((key, place), edit)| ((named(key), place), edit)).collect();
        sections.text_erase = Some(TextEraseCorrections::from_transitions(cut, places, sources)?);
    }
    Ok(record)
}

impl Pairs {
    /// A quarter of the time between two records, whose times are 20 for each position ([`resolve_typed`]).
    const QUARTER: i64 = 5;

    /// The batches, which know when the next record is decided.
    fn next(&mut self) -> &mut Batches {
        self.batches.now = 4 * Self::QUARTER * (self.position as i64 + 1);
        &mut self.batches
    }

    fn submission(&mut self, ops: Vec<Mutation>) -> GuardedWrite { self.conditional(ops, None) }

    fn conditional(&mut self, ops: Vec<Mutation>, alternative: Option<Alternative>) -> GuardedWrite {
        self.requests += 1;
        let holds = ops.iter().any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some()));
        let submit = Submit {
            fence_lineage: Batches::fence_lineage(&ops), blinding: None,
            database_id: rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(), retry_key: test_key(&[self.requests; 16]),
            guards: Vec::new(), ops, alternative, within: None,
        };
        let request = GuardedWrite::adapter_admitted([8; 32], submit, DecisionVisibility::unrestricted()).with_fence_actor(Some(ACTOR));
        // The writer captures the versions of the whole family, and this family has one member.
        if holds { request.with_hold_family(Vec::new()) } else { request }
    }

    fn page(&mut self, page: impl FnOnce([u8; 32], RetryIdentity) -> Submit) -> GuardedWrite {
        self.requests += 1;
        let submit = page(rtdb_value::coord::LogId::of(BoundedSeats::DATABASE).bytes(), test_key(&[self.requests; 16]));
        GuardedWrite::adapter_admitted(SWEEP_PRINCIPAL, submit, DecisionVisibility::unrestricted())
    }

    /// The cause of the last refusal, where the last request that wrote nothing was refused.
    fn refusal(&self) -> Option<&Refusal> {
        match self.answered.as_ref()? {
            Evidence::Refused(refusal) | Evidence::Unrecorded(refusal) => Some(refusal.site_and_cause().1),
            Evidence::Applied { .. } | Evidence::Validated { .. } => None,
        }
    }

    /// A unit that `subject` can bind at [`PLACE`].
    fn unit(&self, subject: [u8; 32], random: [u8; 10]) -> Result<BoundUnit> {
        let place = crate::typed::placer::place_row(self.seats.author.head(), &binding::table(), &row_key(PLACE, &subject))?;
        let rtdb_value::cell::Cell::At(cell) = place else { panic!("a binding has a cell") };
        Ok(BoundUnit::new_dated(cell, 0, random).expect("a dated unit"))
    }

    /// What `result` holds. An error stops the test and tells the text statistics that `states` held, and those that `record`
    /// corrects.
    fn done<T>(
        &self, step: &str, at: u64, record: Option<&ResolvedTransact>, states: &[(&str, &TransactState)], result: Result<T>,
    ) -> T {
        let error = match result { Ok(done) => return done, Err(error) => error };
        let short = |key: &SectionKey| format!("{:02x?} of generation {}", &key.identity[..4], key.generation);
        let def = self.batches.with_staged_text();
        let mut told = Vec::new();
        for projection in def.indexes.iter().filter_map(|index| rtdb_typed::index_projection::projection(&def, index, &[])) {
            let others: Vec<_> = projection.other_identities().iter().map(|name| format!("{:02x?}", &name[..4])).collect();
            told.push(format!("an index is {:02x?} here and {others:?} elsewhere", &projection.identity()[..4]));
        }
        let evidence = record.and_then(|record| record.appended.as_ref()).and_then(|sections| sections.text_erase.as_ref());
        if let Some(moved) = record.and_then(|record| record.appended.as_ref()).and_then(|sections| sections.text_writes.as_ref()) {
            told.extend(moved.projections().iter().map(|(key, places)| format!("the record moves {}: {places:?}", short(key))));
        }
        for (name, state) in states {
            let meta = &state.head().meta;
            for (key, epochs) in meta.text_checkpoints_at(&Batches::table().table_ref(), PLACE) {
                let counted = epochs.counted();
                let versions: Vec<_> = epochs.source_iids().flat_map(move |iid| epochs.source_versions(iid)).collect();
                told.push(format!("{name} holds {} through {}: {} rows, {} terms, {versions:?}",
                    short(key), epochs.through().0, counted.rows, counted.terms));
            }
            let Some(evidence) = evidence else { continue };
            let (recorded, sources) = evidence.clone().into_transitions();
            for (address, edit) in &sources {
                let held = meta.text_epochs(&address.0, &address.1).map(|epochs| epochs.source_erasure(evidence.cut(), edit));
                told.push(format!("the record corrects {} by {edit:?}\n  recorded {:?}\n  {name} finds {held:?}",
                    short(&address.0), recorded.get(address)));
            }
        }
        panic!("{step} fails at {at}: {error:?}\n{}", told.join("\n"));
    }

    /// Decides `ops` with the evidence of the descendant that they name.
    async fn land(&mut self, ops: Vec<Mutation>) -> Result<Option<Vec<Write>>> {
        let evidence = descendant_evidence(&ops);
        let request = self.submission(ops).with_binding_adoption(Arc::new(evidence));
        self.decide(&request).await
    }

    /// Decides `request`, and answers the writes of its record where it applied.
    async fn decide(&mut self, request: &GuardedWrite) -> Result<Option<Vec<Write>>> {
        let at = self.position + 1;
        let resolved = resolve_typed(&self.seats.author, &self.seats.buffers, request, at, None).await;
        let append = match self.done("the decision", at, None, &[("author", &self.seats.author)], resolved) {
            Resolved::Decided(append) => append,
            Resolved::Answered(receipt) => {
                self.answered = receipt.adapter;
                // The test holds all that the judge can ask for. Evidence that is missing was not read by the engine.
                assert!(self.refusal() != Some(&Refusal::EvidenceUnavailable), "the judge lacks a read at {at}");
                return Ok(None);
            }
            Resolved::NeedReads(_) | Resolved::NotYet { .. } => panic!("the request has its reads and no lower time bound"),
        };
        self.follow_other_build(&append, at).await?;
        let TransactionRecord::Tx(tx) = append.record();
        let frame = crate::adapter::SubmitFrame::decode(tx.adapter_frame().expect("a typed record has its frame"))?;
        let record = tx.clone();
        let folded = self.seats.adopt_and_replay_prepared(append, at).await;
        let states = [("author", &self.seats.author), ("follower", &self.seats.follower)];
        let receipt = self.done("the author's fold and its replay", at, Some(&record), &states, folded);
        self.position = at;
        self.mask(&record);
        let rtdb_typed::judge::BatchOutcome::Writes { writes, .. } = frame.outcome() else {
            self.answered = receipt.adapter;
            return Ok(None);
        };
        assert_eq!(receipt.outcome, Outcome::Then);
        assert_eq!(self.other.cut(), self.seats.author.cut());
        self.ledger.extend(writes.iter().filter_map(|write| match write {
            Write::Put { table, row } => rtdb_typed::bound::end_key(table, &row.key()).map(|_| LedgerRow { table: table.clone(), key: row.key() }),
            _ => None,
        }));
        Ok(Some(writes.clone()))
    }

    /// Hides what `record` erased from the next decision and the next replay of every state.
    fn mask(&mut self, record: &ResolvedTransact) {
        let closed = crate::record_effect::closed_by(record.effects());
        self.masks.close_units(closed.into_iter().map(|unit| unit.0), record.receipt.system_time);
        self.mask_versions(record);
    }

    /// Gives each state the masks of the versions that `record` names, and leaves the units of an inherited erase open. The
    /// writer reads its next part so ([`rtdb_fold_core::erasure::LineageErasures::for_family_resolution_reads`]).
    fn mask_versions(&mut self, record: &ResolvedTransact) {
        let erased = record.effects().iter().any(|effect| matches!(effect, Effect::EraseVersions { .. }));
        if !erased && crate::record_effect::closed_by(record.effects()).is_empty() { return; }
        let time = record.receipt.system_time;
        for effect in record.effects() {
            let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
            for version in versions { self.masks.erase_version(table, *iid, *version, (time, record.receipt.basis.position())); }
        }
        let masks = Arc::new(self.masks.clone());
        for state in [&mut self.seats.author, &mut self.seats.follower, &mut self.other] {
            *state = TransactState::new(state.head().with_lineage_erasures(Arc::clone(&masks)), Arc::clone(state.memory()));
        }
    }

    /// The other follower stages the rows of `append` from its record as the other build wrote it.
    async fn follow_other_build(&mut self, append: &PreparedAppend, at: u64) -> Result<()> {
        let Some(EntryBatch::Application(mut record)) = EntryBatch::read(&append.entry()?)? else { panic!("an application entry") };
        if self.other_build {
            let def = self.batches.with_staged_text();
            let names = def.indexes.iter().filter_map(|index| rtdb_typed::index_projection::projection(&def, index, &[]))
                .filter_map(|projection| Some((projection.identity(), *projection.other_identities().first()?))).collect();
            record = of_another_build(record, &names)?;
        }
        // A follower that opens from a root of the predecessor reaches the same head as the one that replayed every record.
        let before = self.other.head().clone();
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let root = before.catalog().with_head_image_with(&before.meta, &rtdb_fold_persisted::BaseHead, &inventory)?;
        let restored = root.head_image_with(&rtdb_fold_persisted::BaseHead, &inventory);
        let restored = self.done("the root", at, None, &[("other", &self.other)], restored).expect("the root records its head");
        let mut opened = TransactState::new(before.with_meta(Arc::new(restored)), Arc::clone(self.other.memory()));
        let from_root = opened.apply_prefetched_staged(&self.seats.buffers, at, TransactionRecord::Tx(record.clone())).await;
        self.done("the fold over a root", at, Some(&record), &[("opened", &opened)], from_root);
        let folded = self.other.apply_prefetched_staged(&self.seats.buffers, at, TransactionRecord::Tx(record.clone())).await;
        let staged = self.done("the other build's follower", at, Some(&record), &[("other", &self.other)], folded).staged;
        let sections = |state: &TransactState| -> Result<Vec<_>> {
            let root = state.head().meta.snapshots()?;
            Ok(root.sections().iter().map(|section| (section.family().to_owned(), section.bytes().to_vec())).collect())
        };
        assert_eq!(sections(&opened)?, sections(&self.other)?, "the head from the root at {at}");
        assert_same_rows(append.write(), &staged.expect("a new record stages its rows"))
    }

    /// The counts that a search of `head` ranks by, for each text index defined with the table, under the name that this build
    /// gives to it and under the first name of another build.
    fn ranked_by(&self, head: &HeadState) -> Vec<[bool; 2]> {
        let def = self.batches.with_staged_text();
        let table = Batches::table().table_ref();
        let generation = head.meta.table(&table).expect("the table is defined").generation;
        let cut = head.cut();
        let counted = |identity| rtdb_fold_persisted::read::published_text_statistics_at_clock(
            head, head.snapshot().lineage_erasures(), &SectionKey { table: table.clone(), identity, generation }, PLACE, &[],
            rtdb_value::labels::RowAccess::All, cut.basis.version(), cut.system_time, cut.system_time, 64,
        ).expect("one place").is_some();
        def.indexes.iter().filter_map(|index| rtdb_typed::index_projection::projection(&def, index, &[]))
            .filter_map(|projection| Some([projection.identity(), *projection.other_identities().first()?].map(counted))).collect()
    }

    /// The follower of the other build's log takes over as the writer.
    fn succeed(&mut self) {
        let head = self.other.head().clone();
        let memory = Arc::clone(self.other.memory());
        self.seats.author = TransactState::new(head.clone(), Arc::clone(&memory));
        self.seats.follower = TransactState::new(head.clone(), Arc::clone(&memory));
        self.other = TransactState::new(head, memory);
        self.other_build = false;
    }

    /// A defined table whose row 1 is past its lifetime at the next record, where it has one, and whose row 2 is live then.
    async fn opened(run: String, on: BTreeSet<Feature>) -> Result<Self> {
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let meta = DbHead::genesis(BoundedSeats::DATABASE.0)
            .admit_schemas(SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory)?
            .admit_schemas(SchemaAdmitted::from_single(TextWriteUpdates::NAME, TextWriteUpdates::ID), &inventory)?;
        let mut fences = FenceRegister::default();
        fences.mark_enrolled(Batches::fence_namespace(), FENCE.lineage.ledger, ISSUER).unwrap();
        fences.clear_claim_enrollments();
        let meta = meta.with_fence_floors(fences);
        let seats = BoundedSeats::opened(meta, false).await?;
        let other = TransactState::new(seats.author.head().clone(), rtdb_budget::memory::MemoryBudget::new(4 << 20));
        let mut pairs = Self {
            seats, batches: Batches::over(run, on, Self::QUARTER), position: 1, requests: 1, ledger: Default::default(),
            other, other_build: true, masks: Default::default(), answered: None,
        };
        let request = pairs.submission(Batches::define_shared());
        assert!(pairs.decide(&request).await?.is_some(), "the bindings and the series have their tables");
        let subject = crate::typed::placer::place_row(pairs.seats.author.head(), &binding::table(), &Batches::subject_key())?;
        let rtdb_value::cell::Cell::At(cell) = subject else { panic!("a binding has a cell") };
        pairs.batches.cell = cell;
        pairs.define().await?;
        Ok(pairs)
    }

    async fn define(&mut self) -> Result<()> {
        let define = self.next().define();
        let request = self.submission(define);
        assert!(self.decide(&request).await?.is_some(), "the features make a table");
        self.batches.defined = true;
        let rows = self.next().refill();
        let request = self.submission(rows);
        self.decide(&request).await?;
        Ok(())
    }

    /// The writer's own pages, over what the batches before left: the sweep of what has expired, and the reclamation of what ended.
    async fn upkeep(&mut self) -> Result<()> {
        let now = self.next().now;
        let due: Vec<_> = self.batches.expiries.iter().filter(|(_, at)| *at <= now).copied().collect();
        if !due.is_empty() {
            let entries = due.iter().map(|&(id, expires)| ExpiryEntry { table: Batches::table(), key: row_key(PLACE, &[id]), expires }).collect();
            let request = self.page(|database, key| Submit::sweep(database, key, entries));
            self.decide(&request).await?;
            self.batches.expiries.retain(|entry| !due.contains(entry));
        }
        if !self.ledger.is_empty() {
            let rows = self.ledger.iter().cloned().collect();
            let request = self.page(|database, key| Submit::reclaim_bounds(database, key, rows));
            self.decide(&request).await?;
        }
        Ok(())
    }

    /// Counts the stored rows into the bound that the last batch staged, puts a counted row again and lets the stage expire.
    async fn seed(&mut self, writes: &[Write]) -> Result<()> {
        let staged = writes.iter().find_map(|write| match write {
            Write::Define { lineage: Lineage::Evolves { staged, .. }, .. } => staged.iter().find(|stage| stage.seed.is_some()).cloned(),
            _ => None,
        });
        let Some(stage) = staged else { return Ok(()) };
        let page = BoundSeedPage {
            table: Batches::table(), index: stage.index.name.clone(), generation: stage.seed.expect("the stage is seeded"),
            basis: self.position, after: None, through: None, keys: [1, 2].map(|id| row_key(PLACE, &[id])).into(),
        };
        let request = self.page(|database, key| Submit::seed_bound(database, key, page));
        self.decide(&request).await?;
        let put = self.next().ops(Batch::PutTwice);
        let request = self.submission(put);
        self.decide(&request).await?;
        if rtdb_index::lifecycle::stage_live_at(self.next().now, stage.expires_at_micros) { return Ok(()); }
        let expiry = stage.expiry(&Batches::table())?;
        let request = self.page(|database, _| Submit::expire_index_stage(database, expiry, [9; 32]));
        self.decide(&request).await?;
        Ok(())
    }

    /// One batch with all that follows from it. Answers whether it applied.
    async fn run(&mut self, batch: Batch) -> Result<bool> {
        let ops = self.next().ops(batch);
        let evidence = batch.needs_descendant().then(|| descendant_evidence(&ops));
        let alternative = self.batches.alternative(batch);
        let mut request = self.conditional(ops, alternative);
        if let Some(evidence) = evidence { request = request.with_binding_adoption(Arc::new(evidence)); }
        let Some(writes) = self.decide(&request).await? else { return Ok(false) };
        self.batches.applied(batch);
        for state in [&self.seats.author, &self.seats.follower, &self.other] { self.batches.assert_owned(&state.head().meta); }
        if batch == Batch::StageBound { self.seed(&writes).await?; }
        self.upkeep().await?;
        Ok(true)
    }
}

/// Every table that has one feature or two.
fn tables() -> BTreeSet<BTreeSet<Feature>> {
    let pairs = Feature::ALL.iter().flat_map(|&one| Feature::ALL.iter().map(move |&other| BTreeSet::from([one, other])));
    pairs.map(possible).collect()
}

#[tokio::test]
async fn what_the_judge_writes_over_two_features_the_check_admits_and_a_replay_repeats() {
    use futures::FutureExt as _;

    let mut failed = Vec::new();
    for on in tables() {
        for batch in Batch::ALL {
            match std::panic::AssertUnwindSafe(one_batch(&on, batch)).catch_unwind().await {
                Ok(Ok(())) => {}
                Ok(Err(refused)) => failed.push(format!("{batch:?} over {on:?}: {refused}")),
                Err(panic) => failed.push(format!("{batch:?} over {on:?}: {}", first_line(panic.as_ref()))),
            }
        }
    }
    assert!(failed.is_empty(), "{} pairs failed:\n{}", failed.len(), failed.join("\n"));
}

async fn one_batch(on: &BTreeSet<Feature>, batch: Batch) -> Result<()> {
    let mut pairs = Pairs::opened("one batch".into(), on.clone()).await?;
    if !pairs.batches.applies(batch) { return Ok(()); }
    for &batch in std::iter::once(&batch).chain(followers(batch)) {
        assert!(pairs.run(batch).await?, "{batch:?} applies: {:?}", pairs.answered);
    }
    Ok(())
}

fn first_line(panic: &(dyn std::any::Any + Send)) -> &str {
    let text = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
    text.and_then(|text| text.lines().next()).unwrap_or("a panic without a text")
}

/// Row 2 has text before it is bound, and the erase of its unit takes the bound version alone. The next put of the row takes back
/// neither version's text a second time.
#[tokio::test]
async fn a_row_with_text_is_put_again_after_the_unit_of_its_last_version_is_erased() -> Result<()> {
    let mut pairs = Pairs::opened("a row put again".into(), BTreeSet::from([Feature::Units, Feature::Text])).await?;
    for batch in [Batch::Put, Batch::Bind, Batch::Unbind, Batch::Put] {
        assert!(pairs.run(batch).await?, "{batch:?} applies: {:?}", pairs.answered);
    }
    let (table, meta) = (Batches::table().table_ref(), &pairs.seats.author.head().meta);
    let counted: Vec<_> = meta.text_checkpoints_at(&table, PLACE).map(|(_, epochs)| epochs.counted().rows).collect();
    assert!(!counted.is_empty() && counted.iter().all(|rows| *rows == 2), "each index counts both rows once: {counted:?}");
    Ok(())
}

/// Row 1 expired and no sweep removed it, and only the erase reaches it. Its count moves to what the total keeps.
#[tokio::test]
async fn an_erase_folds_an_expired_row_that_its_batch_does_not_name() -> Result<()> {
    for batch in [Batch::Erase, Batch::EraseThenPut] {
        let mut pairs = Pairs::opened("an expired row".into(), BTreeSet::from([Feature::Units, Feature::Folds])).await?;
        let ops = pairs.next().ops(batch);
        let writes = pairs.land(ops).await?;
        let folded: Vec<_> = writes.iter().flatten().filter_map(|write| match write {
            Write::FoldExpired { events, .. } => Some(events.iter().map(|event| event.key.clone()).collect::<Vec<_>>()),
            _ => None,
        }).collect();
        assert_eq!(folded, [vec![row_key(PLACE, &[1])]], "{batch:?}: {:?}", pairs.answered);
    }
    Ok(())
}

/// The resolution of an ancestor's erase in one record, and in parts that name one row each. Row 1 has expired at the first
/// record, and row 2 at the second.
#[tokio::test]
async fn each_part_of_an_inherited_erase_folds_the_expired_rows_that_it_ends() -> Result<()> {
    use crate::{decide::Dispatched, request::FamilyResolution};

    for (budget, expected) in [
        (rtdb_typed::erase::parts::ERASE_PART_BYTES, vec![vec![1u8]]),
        (1, vec![vec![1], vec![2]]),
    ] {
        let mut pairs = Pairs::opened("an inherited erase".into(), BTreeSet::from([Feature::Units, Feature::Folds])).await?;
        let erase = rtdb_fold_core::erasure::FamilyErase {
            issuer: [1; 16], position: 9, units: [rtdb_value::unit_digest::UnitDigest::of(batches::UNIT).0].into(),
        };
        let first = pairs.position + 1;
        let mut folded = Vec::new();
        for part in 0..expected.len() as u64 {
            let resolution = FamilyResolution { budget, ..FamilyResolution::new(BoundedSeats::DATABASE.0, erase.clone(), part) };
            let granted_after = pairs.seats.author.cut().predecessor_time();
            let Dispatched::Decided(append) = pairs.seats.resolve_part(granted_after, resolution, first + part).await?
                else { panic!("part {part} appends") };
            let TransactionRecord::Tx(tx) = append.record();
            folded.extend(tx.effects().iter().filter_map(|effect| match effect {
                Effect::FoldExpired { events, .. } => Some(events.iter().map(|event| event.key.clone()).collect::<Vec<_>>()),
                _ => None,
            }));
            let record = tx.clone();
            pairs.seats.adopt_and_replay_prepared(append, first + part).await?;
            pairs.mask_versions(&record);
        }
        let expected: Vec<Vec<_>> = expected.iter().map(|ids| ids.iter().map(|id| row_key(PLACE, &[*id])).collect()).collect();
        assert_eq!(folded, expected, "a budget of {budget}");
    }
    Ok(())
}

/// An erase of rows that no statistics count makes each build count their place under its own name, and its record tells no
/// numbers. Each later record of the other build moves or corrects numbers that this one never saw.
#[tokio::test]
async fn a_log_of_a_build_with_another_analyzer_replays_and_the_next_writer_goes_on() -> Result<()> {
    let on = BTreeSet::from([Feature::Units, Feature::Text]);
    for log in [
        &[Batch::Put, Batch::Erase, Batch::Put][..],
        &[Batch::Put, Batch::Bind, Batch::Unbind],
        &[Batch::Erase, Batch::Put, Batch::Delete],
        &[Batch::Erase, Batch::Bind, Batch::Unbind, Batch::Put],
        &[Batch::BindAdd, Batch::Erase, Batch::Unbind, Batch::Put],
        &[Batch::StageText, Batch::BindAdd, Batch::Erase, Batch::Put, Batch::Unbind],
    ] {
        let mut pairs = Pairs::opened(format!("a log of another build, {log:?},"), on.clone()).await?;
        for &batch in log { assert!(pairs.run(batch).await?, "{batch:?} applies in {log:?}"); }
        let told = pairs.ranked_by(pairs.other.head());
        assert!(!told.is_empty() && told.iter().all(|names| *names != [true, true]), "one name at most has counts after {log:?}: {told:?}");
        pairs.succeed();
        for batch in [Batch::Put, Batch::Bind, Batch::Unbind, Batch::Put] {
            assert!(pairs.run(batch).await?, "{batch:?} applies after {log:?}");
        }
        assert!(pairs.ranked_by(pairs.seats.author.head()).contains(&[true, false]), "a search ranks by the new writer's counts after {log:?}");
        let table = Batches::table().table_ref();
        let meta = &pairs.seats.author.head().meta;
        assert!(meta.text_checkpoints_at(&table, PLACE).next().is_some(), "the new writer counts the place after {log:?}");
    }
    Ok(())
}

/// A branch attaches the units of its rows first, and its landing adopts them. `Attach` and `Adopt` name one descendant.
#[tokio::test]
async fn a_landing_adopts_the_units_that_its_branch_attached_beside_others_and_beside_ordinary_puts() -> Result<()> {
    /// What the writes do to the live bindings and to the attachments: the subjects bound, the units attached and the ends.
    fn bindings(writes: &[Write]) -> [usize; 3] {
        let count = |of: &dyn Fn(&Write) -> bool| writes.iter().filter(|&write| of(write)).count();
        [
            count(&|write| matches!(write, Write::Put { table, .. } if *table == binding::table())),
            count(&|write| matches!(write, Write::Put { table, .. } if *table == binding::attachment_table())),
            count(&|write| matches!(write, Write::Delete { table, .. } if *table == binding::attachment_table())),
        ]
    }
    let adopt = |unit| BindingIntent::Adopt { unit, descendant: DESCENDANT };
    let attach = |unit| BindingIntent::Attach { unit, descendant: DESCENDANT };
    let named = |subject: u8, intent| BindingRef { place: PLACE.to_vec(), subject: [subject; 32], intent };

    for on in [BTreeSet::new(), BTreeSet::from([Feature::Bound, Feature::Units, Feature::Deadline])] {
        let mut pairs = Pairs::opened("a landing".into(), on.clone()).await?;
        let Some(Mutation::PutBound { table, row, .. }) = pairs.next().ops(Batch::Bind).pop() else { panic!("a bound put") };
        let put = |id: u8| Mutation::Put { table: table.clone(), row: rtdb_typed::submit::PutRow { id: vec![id], ..row.clone() } };
        let bound = |id: u8, bindings| {
            Mutation::PutBound { table: table.clone(), row: rtdb_typed::submit::PutRow { id: vec![id], ..row.clone() }, bindings }
        };
        let [first, second, third, fourth, fifth] = [1, 2, 3, 4, 5].map(|n: u8| pairs.unit([n; 32], [n; 10]).expect("a unit"));

        // Two rows carry the first unit, and one row carries two units.
        let attached = pairs.land(vec![
            bound(1, vec![named(1, attach(first)), named(2, attach(second))]), bound(2, vec![named(1, attach(first))]),
        ]).await?;
        assert_eq!(attached.as_deref().map(bindings), Some([0, 2, 0]), "over {on:?}: {:?}", pairs.answered);

        // The third unit was never attached. The rows are also put without a unit, before and after.
        let landed = pairs.land(vec![
            put(1), bound(1, vec![named(1, adopt(first)), named(3, adopt(third)), named(2, adopt(second))]),
            bound(2, vec![named(1, adopt(first))]), put(2),
        ]).await?;
        assert_eq!(landed.as_deref().map(bindings), Some([3, 0, 2]), "over {on:?}: {:?}", pairs.answered);

        // Another key adopts what stands, and changes no binding.
        let again = pairs.land(vec![bound(1, vec![named(1, adopt(first)), named(2, adopt(second))])]).await?;
        assert_eq!(again.as_deref().map(bindings), Some([0, 0, 0]), "over {on:?}: {:?}", pairs.answered);
        // Another unit of a bound subject is told the unit that stands.
        let rival = named(1, adopt(pairs.unit([1; 32], [9; 10])?));
        assert!(pairs.land(vec![bound(1, vec![rival.clone()])]).await?.is_none(), "the subject has a unit over {on:?}");
        assert_eq!(pairs.refusal(), Some(&Refusal::BindingConflict {
            mutation: 0, current: first, binding_ref_index: 0, binding_ref: rival,
        }));

        // An erase closes an attached unit, so no later adoption brings it back. Another unit of the subject can follow it.
        assert!(pairs.land(vec![bound(3, vec![named(4, attach(fourth))])]).await?.is_some(), "over {on:?}: {:?}", pairs.answered);
        let erase = rtdb_typed::submit::EraseUnits { units: [fourth.bytes()].into(), permit: [7; 32], hold: None, requested_at: None };
        assert!(pairs.land(vec![Mutation::Erase(erase)]).await?.is_some(), "over {on:?}: {:?}", pairs.answered);
        let closed = named(4, adopt(fourth));
        assert!(pairs.land(vec![bound(3, vec![closed.clone()])]).await?.is_none(), "the unit is erased over {on:?}");
        assert_eq!(pairs.refusal(), Some(&Refusal::BindingClosed { mutation: 0, binding_ref_index: 0, binding_ref: closed }));
        let next = pairs.unit([4; 32], [8; 10])?;
        let landed = pairs.land(vec![bound(3, vec![named(4, adopt(next))])]).await?;
        assert_eq!(landed.as_deref().map(bindings), Some([1, 0, 0]), "over {on:?}: {:?}", pairs.answered);

        // One batch attaches a unit and adopts it.
        let both = pairs.land(vec![bound(4, vec![named(5, attach(fifth))]), bound(5, vec![named(5, adopt(fifth))])]).await?;
        assert_eq!(both.as_deref().map(bindings), Some([1, 1, 1]), "over {on:?}: {:?}", pairs.answered);
    }
    Ok(())
}

/// The check of a record looks each binding up by its key. A walk over all of them for each one would stop the writer here.
#[tokio::test]
async fn a_batch_that_binds_many_units_passes_the_check_and_a_replay() -> Result<()> {
    let mut pairs = Pairs::opened("many bindings".into(), BTreeSet::new()).await?;
    // A binding stages about five events: its row, the two index entries of a put, a posting of its unit and one of its carrier's.
    // Each takes 4 KiB and its own bytes from the budget, so the 6,400 need some 200 MiB. One event for each pair of them would
    // ask for 160 GiB.
    let Pairs { seats: BoundedSeats { author, follower, .. }, other, .. } = &mut pairs;
    for state in [author, follower, other] {
        *state = TransactState::new(state.head().clone(), rtdb_budget::memory::MemoryBudget::new(512 << 20));
    }
    let Some(Mutation::PutBound { table, row, .. }) = pairs.next().ops(Batch::Bind).pop() else { panic!("a bound put") };
    let mut ops = Vec::new();
    for carrier in 1..=200u8 {
        let mut bindings = Vec::new();
        for nth in 1..=32u8 {
            let (mut subject, mut random) = ([0; 32], [0; 10]);
            subject[..2].copy_from_slice(&[carrier, nth]);
            random[..2].copy_from_slice(&[carrier, nth]);
            let unit = pairs.unit(subject, random)?;
            bindings.push(BindingRef { place: PLACE.to_vec(), subject, intent: BindingIntent::Propose(unit) });
        }
        let row = rtdb_typed::submit::PutRow { id: vec![carrier, 0], ..row.clone() };
        ops.push(Mutation::PutBound { table: table.clone(), row, bindings });
    }
    let request = pairs.submission(ops);
    assert!(pairs.decide(&request).await?.is_some(), "the batch applies");
    Ok(())
}

/// Batches after batches over tables with any number of features. The seed names a run, so a failure repeats.
#[tokio::test]
async fn a_seeded_run_of_batches_keeps_the_judge_the_check_and_the_replay_together() -> Result<()> {
    let setting = |name: &str| std::env::var(name).ok().map(|value| value.trim().parse::<u64>().expect("a seed setting is a number"));
    let first = setting("RTDB_PAIRS_FIRST").unwrap_or(0);
    let seeds = match setting("RTDB_PAIRS_SEED") {
        Some(seed) => seed..seed + 1,
        None => first..first + setting("RTDB_PAIRS_SEEDS").unwrap_or(48),
    };
    for seed in seeds {
        let mut state = seed;
        let mut draw = |below: usize| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mixed = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((mixed ^ (mixed >> 31)) % below as u64) as usize
        };
        let on = possible(Feature::ALL.into_iter().filter(|_| draw(2) == 0).collect());
        let mut pairs = Pairs::opened(format!("RTDB_PAIRS_SEED={seed}"), on).await?;
        for nth in 0..12 {
            if nth == 8 { pairs.succeed(); }
            let batch = Batch::ALL[draw(Batch::ALL.len())];
            if !pairs.batches.applies(batch) { continue; }
            // The batches name themselves and the seed when this panics.
            if let Err(error) = pairs.run(batch).await { panic!("the run stops: {error:?}"); }
            if !pairs.batches.defined { pairs.define().await?; }
        }
    }
    Ok(())
}
