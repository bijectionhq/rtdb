"""Mutation controls for the transaction shells (spec/transaction.allium): typed transactions, submission and sessions."""

import json

from shell_gate import REPOSITORY, RULES, positional_form_failures
from shell_tests.base import ShellCase


class TransactionShellTests(ShellCase):
    def test_branch_order_decimal_admission_and_text_room(self):
        for shell, law, original, mutant in (
            ("recorded-request", "a declaration checks every earlier row for the same schema and table before appending",
             "self.rows.iter().any(|row|", "self.rows.iter().all(|row|"),
            ("recorded-request", "a declaration checks every earlier row for the same schema and table before appending",
             "request_step::declaration(table, change, written)", "request_step::declaration(table, change, false)"),
            ("recorded-request", "puts deletes and erases identify their own written table",
             "| Self::Erase { table, .. } => table", "=> table, Self::Erase { .. } => unreachable!()"),
            ("decimal-spelling", "a stored decimal must fit its declared scale and exact signed precision",
             "precision, declared, scale, MAX_DECIMAL_PRECISION", "precision, declared, i32::from(declared), MAX_DECIMAL_PRECISION"),
            ("decimal-spelling", "a stored decimal must fit its declared scale and exact signed precision",
             "10_i128.pow(exponent)", "i128::MAX"),
            ("decimal-spelling", "a mismatched stored cell is a stored row anomaly",
             "crate::errors::STORED_ROW, message", "crate::errors::FORWARDED_TRANSACTION, message"),
            ("text-statistics-epoch", "the text room report counts both typed and SQL places",
             "typed.chain(sql).collect()", "typed.collect()"),
            ("text-statistics-epoch", "the text room report uses each record width for its own count",
             "counted.rows, counted.terms, ROW_BYTES, TERM_BYTES", "counted.rows, counted.terms, TERM_BYTES, ROW_BYTES"),
            ("text-statistics-epoch", "each place combines its indexes and only the largest excess per table survives",
             "step::combined(*size, bytes(epochs.counted()))", "bytes(epochs.counted())"),
            ("text-statistics-epoch", "each place combines its indexes and only the largest excess per table survives",
             "step::largest(*largest, size)", "size"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_layout_witness_checks_the_original_observation_and_generation(self):
        image = "the layout image binds the read cut and owner to the named generation and count"
        read = "the restored layout checks its lane count and visibility at the witnessed cut"
        for law, original, mutant in (
            (image, "observed: self.observed.0", "observed: self.layout.generation.0"),
            (image, "principal: self.principal", "principal: [0; 32]"),
            (read, "LaneCount::try_from(count)", "LaneCount::try_from(1_u32)"),
            (read, "visible_layout(id.as_u128(), generation.0, observed.0)", "visible_layout(id.as_u128(), observed.0, generation.0)"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("keyed-changes", law, original, (mutant,))

    def test_stored_refusals_reject_partial_disclosure_and_oversized_owners(self):
        bound = "the stored capacity disclosure validates both contributor lists and withholds only the empty message"
        stage = "a held stage checks the stored owner against the lease limit before returning the refusal"
        for law, original, mutant in (
            (bound, "indices_rise(&capacity.contributing_mutation_indices)", "true"),
            (bound, "indices_rise(&capacity.contributing_condition_add_indices)", "true"),
            (bound, "ordered, capacity == proto::adapter_refusal::CapacityExceeded::default()", "ordered, true"),
            (bound, 'Disclosure::Malformed => Err(invalid("Invalid capacity disclosure"))', "Disclosure::Malformed => Ok(None)"),
            (stage, "owner_fits(owner.len(), StageLease::MAX_OWNER_BYTES)", "owner_fits(owner.len(), usize::MAX)"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("bound-judge", law, original, (mutant,))

    def test_erase_corrections_bind_the_held_place_and_every_source_history(self):
        marks = "whole erases keep the write's system time and transaction version and each row's ordinal"
        held = "text erase corrections use the held checkpoint or the partials at the same place"
        sources = "the erase selects only the owner's retired sources and requires every checkpoint history"
        for law, original, mutant in (
            (marks, "step::mark_version(key.tx_id.0)", "0"),
            (marks, "EraseMark { time, version, ordinal }", "EraseMark { time, version, ordinal: 0 }"),
            (held, "meta.text_epochs(key, place)", "meta.text_epochs(key, &[])"),
            (held, "step::asks_partials(epochs)", "false"),
            (held, "meta.holds_text_partials(key, place)", "meta.holds_text_partials(key, &[])"),
            (sources, "own.contains_source(*version)", "true"),
            (sources, "step::corrects(retired.len())", "true"),
            (sources, "step::still_live(before, epochs.has_live_source_history())", "epochs.has_live_source_history()"),
            (sources, "if !live { return; }", ""),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("text-statistics-epoch", law, original, (mutant,))

    def test_descendant_binding_evidence_is_bounded_at_the_read_cut(self):
        law = "AD2 each live answer uses the admitted cut and only its own ledger mark"
        for original, mutant in (
            ("probe_at_cut(&rows, state, binding, view.cut, birth, basis)", "probe_at_cut(&rows, state, binding, view.cut, Version(0), basis)"),
            ("basis.get(&cut.basis.database)", "basis.values().next()"),
            ("live_probe(birth.0, issued.0, cut.basis.position(), local)", "live_probe(birth.0, issued.0, u64::MAX, local)"),
            ("live_probe(birth.0, issued.0, cut.basis.position(), local)", "live_probe(birth.0, issued.0, cut.basis.position(), None)"),
            ("return Err(invalid_record());\n        }\n    }\n    Ok(answer)", "return Ok(DescendantBindingProbe::NotLive);\n        }\n    }\n    Ok(answer)"),
        ):
            with self.subTest(mutant=mutant):
                self.check_rejected_replacements("unit-binding-retirement", law, original, (mutant,))

    def test_binding_clock_carries_census_and_retirement_evidence(self):
        law = "a binding takes the assigned clock, observed census floor, keeper witness and retirement of this adapter"
        for original, mutant in (
            ("binding_clock(assigned.map(|time| time.0),", "binding_clock(None,"),
            ("binding_at, view.meta().census_fold().moment_time().0", "binding_at, i64::MIN"),
            ("BindingTime::new(witnessed_lower,", "BindingTime::new(None,"),
            ("mint_clock(binding_commit, retirement.retired_through.map(|time| time.0))", "mint_clock(binding_commit, None)"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("adapter-judge-step", law, original, (mutant,))

    def test_adapter_receipt_seat_uses_the_caller_and_observed_history(self):
        law = "a retry compares only at the principal's own seat and reports the observed head for foreign history"
        for original, mutant in (
            ("!receipt_admission_step::wrong_log(submit.database_id, log.bytes())", "true"),
            ("let same_key = same_history && {", "let same_key = {"),
            ("matches!(key, RetryIdentity::Bounded(_)), key.as_bytes()", "true, key.as_bytes()"),
            ("expected.as_bytes(),", "key.as_bytes(),"),
            ("receipt_key(principal, &submit.retry_key)", "receipt_key(&[0; 32], &submit.retry_key)"),
            ("receipt_step::seat(same_history, same_key)", "receipt_step::seat(same_history, true)"),
            ("Seat::WrongKey => Err(Refusal::EvidenceUnavailable)", "Seat::WrongKey => Ok(())"),
            ("head: Head { cut: LogCut { log, through }, time }", "head: Head { cut: LogCut { log, through }, time: None }"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("native-decisions", law, original, (mutant,))

    def test_router_erasure_pairs_use_the_record_and_lineage(self):
        standalone = "a standalone erase checks each whole pair at the receipt position in strictly increasing order"
        embedded = "embedded erasures require a model and resolve its lineage for each lifecycle"
        for law, original, mutant in (
            (standalone, "taint_batch(pairs.len(), tail.len())", "taint_batch(pairs.len(), 0)"),
            (standalone, "check_pair(lifecycle, model, written, None)?", "check_pair(lifecycle, model, Version(0), None)?"),
            (standalone, "prior < generation.id()", "prior <= generation.id()"),
            (standalone, "last = Some(generation.id().clone());", "last = None;"),
            (embedded, "check_pair(lifecycle, model, at, Some(&iid))?", "check_pair(lifecycle, model, at, None)?"),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("adapter-judge-step", law, original, (mutant,))

    def test_place_hint_keeps_both_key_bounds_and_the_captured_catalog(self):
        law = "the hint refuses malformed keys and checks table membership at the captured head"
        for original, mutant in (
            ("(place.len(), id.len())", "(place.len(), place.len())"),
            (", MAX_KEY_BYTES) {", ", usize::MAX) {"),
            ("head.snapshot().contains_table(&table)", "true"),
            ("rtdb_typed::bound::is_parent_table(&table)", "true"),
            ("head.meta.definition(&table, head.meta.head().basis).is_some()", "true"),
            ("Ok(declared_cell(head, &table, key))", "Ok(Cell::Home)"),
        ):
            self.check_rejected_replacements("typed-place-hint", law, original, (mutant,))

    def test_record_open_checks_retained_evidence_and_the_exact_floor_map(self):
        opening = "opening checks the signed frame and the exact floor map even when it is empty"
        branch = "an applied erase cannot skip the selected branch when deriving floors"
        asked = "a framed erase takes its requested time from the kept operations or propagates the read error"
        for law, original, mutant in (
            (opening, "self.check_custody_edep_binding()?;", ""),
            (opening, "self.validate_admission()?;", ""),
            (opening, "frame.check_metadata_digest(self.metadata.submit_digest()?)?;", ""),
            (opening, "restored.is_some(), self.receipt.sources_retired()", "restored.is_some(), false"),
            (opening, "restored_floors(restored.as_ref(),", "restored_floors(None,"),
            (opening, "opened_step::expected_floors(floors.is_empty(), &floors)", "Some(&floors)"),
            (opening, "self.receipt.adapter == restored", "true"),
            (opening, "self.metadata.generation_floors() == expected", "expected.is_none() || self.metadata.generation_floors() == expected"),
            (branch, "if erasures.is_empty()", "if !erasures.is_empty()"),
            (branch, "submission.applied_ops(*branch)", "submission.applied_ops(0)"),
            (asked, "opened_step::erase_source(self.adapter_frame.is_some(),", "opened_step::erase_source(false,"),
            (asked, "request?.submission()", "request.ok().and_then(|r| r.submission())"),
        ):
            self.check_rejected_replacements("generation-floor", law, original, (mutant,))

    def test_missing_evidence_disclosure_and_early_receipt_reporting(self):
        disclosure = "only a table the request named appears in the missing evidence error"
        timing = "reporting an early receipt follows the full recorded check and compares its own census moment"
        for law, original, mutant in (
            (disclosure, "step::visible_table(named.contains(table), table)", "Some(table)"),
            (disclosure, "let name = visible.map(ToString::to_string);", "let name = Some(table.to_string());"),
            (disclosure, "None => refused,", "None => refused.with_table(table),"),
            (timing, "step::early(tx.receipt.system_time.0, tx.census_moment.0)", "false"),
            (timing, "check(before, position, tx, Occasion::Recorded)?", "check(before, position, tx, Occasion::BeforeAppend)?"),
        ):
            self.check_rejected_replacements("version-time", law, original, (mutant,))

    def test_deadline_cancellation_consumes_the_observed_evidence(self):
        planning = "only a typed surviving write without explicit erases consults the ledger for its own row"
        survivors = "a cancelled slot relies on actual erased membership and the surviving versions of its own row"
        clock = "the clock evidence belongs to the slot being resolved at the decision time"
        reads = "missing removal or written row evidence stops a cancellation receipt"
        for law, original, mutant in (
            (planning, "history_read(typed, removals.removes(row), erased.len())", "history_read(typed, false, 0)"),
            (planning, "HistoryRead::Read => true,", "HistoryRead::Read => false,"),
            (planning, "HistoryRead::ConsultLedger => erase_names_row(view, table, &row.row_key),", "HistoryRead::ConsultLedger => false,"),
            (survivors, "erased.contains(version)", "!erased.contains(version)"),
            (survivors, "deadlines_step::ends_slot(nothing_left, *ended)", "deadlines_step::ends_slot(false, *ended)"),
            (clock, "has_ended(*at, now.0, &slices)", "has_ended(*at, i64::MAX, &slices)"),
            (clock, "armed: view.reads.deadline_identity(armed)? }, ended", "armed }, ended"),
            (reads, "held_deadlines(view, table, key)?", "held_deadlines(view, table, key).unwrap_or_default()"),
            (reads, "asked_row(view, table, &key, now)?.ended", "asked_row(view, table, &key, now).unwrap_or_default().ended"),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("receipt-extension", law, original, (mutant,))

    def test_a_series_read_takes_its_slot_and_mask_from_the_proved_steps(self):
        for law, before, after in (
            ("a row is hidden by the base and by the deltas that name it", "masked_at(self.base.contains(row_idx), ", "masked_at(false, "),
            ("a series read shows the standing slot of its own cut", "super::standing(chain, created, hidden, self.cut.version())",
             "super::standing(chain, created, |_| false, self.cut.version())"),
            ("a feed counts a sample whose end the floor folded in", "folded.then(||", "false.then(||"),
            ("a feed counts a sample whose end the floor folded in", "ended.into_iter().chain(hidden)", "ended.into_iter()"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("series-slots", law, before, (after,))

    def test_an_instant_series_put_pays_for_the_whole_root(self):
        for law, original, mutant in (
            ("a block pays for both its base mask and every retraction delta",
             "block.retractions.deltas().iter()", "block.retractions.deltas().iter().skip(1)"),
            ("every edit carries its names and puts also carry the value label and units",
             ".chain(&sample.units)", ""),
            ("the root counts registered and erased tables and every block of every series",
             ".chain(self.erased.keys())", ""),
            ("edit times and erase spans join the stored events and series in the measured root",
             ".chain(marks)", ""),
            ("only a batch containing puts owes the root size check",
             "(!tables.is_empty()).then(|| self.root_bytes())", "Some(self.root_bytes())"),
            ("only a batch containing puts owes the root size check",
             "root_excess(measured, limit)", "root_excess(measured, usize::MAX)"),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("series-slots", law, original, (mutant,))

    def test_the_sent_reply_names_the_cut_of_its_own_record(self):
        for law, before, after in (
            ("a recorded outcome takes its cut from the proved step", "let head = self.reply_cut(head)?;", ""),
            ("a submit reply is built from the cut of its own receipt", "time: Some(receipt.system_time),\n    };", "time: None,\n    };"),
            ("a SQL result names the version and the time of its receipt",
             "receipt.basis.version().transaction_key(receipt.system_time)", "receipt.basis.version().transaction_key(Timestamp(0))"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("seal-evidence", law, before, (after,))

    def test_ordered_erasure_replay_mutants(self):
        law = "ordered replay consumes one erasure at each original erase ordinal"
        for original, mutant in (
            ("let ops = adapter.applied_ops(*branch)", "let ops = adapter.applied_ops(adapter::Branch::Primary)"),
            ("erased = erasures::take(erased, applied.cut.through, ordinal)", "erased = erasures::take(erased, applied.cut.through, 0)"),
            ("|| !erased.is_empty() ||", "||"),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (mutant,))

    def test_temporal_change_summary_mutants(self):
        posting = "indexed puts, deletes and erases lower mandatory entries independently of guard seeks"
        edges = "a guard's images are the slices of one history that its two ends do not share, at the change that moved each"
        told = "a guard's history is told only where the erases before and after its basis explain every mask"
        condition = "a condition holds or fails as its guards do together"
        basis = "the hosted image pass resolves one basis and refuses an ambiguous or regressing edit"
        for law, original, mutant in (
            (posting, "index::put_row(batch, table, row, edit(valid, stored), note)", "Some(batch)"),
            (posting, "index::remove_row(batch, table, key, false, units, edit, note)", "Some(batch)"),
            (posting, "batch = erase_row(batch, table, key, units, versions, expiries, Some(*permit), *ends_visible, is_placed)?;", ""),
            (edges, "changes.images.push((Version(image.at),", "changes.images.push((since,"),
            (edges, "else { return Ok(false); };\n    for image in images", "else { return Ok(true); };\n    for image in images"),
            (told, "Masks::read(left(erasures.slot(&table, event.iid, source.time, source.version, source.ordinal)))", "Masks::read(Left::Whole)"),
            (told, "masks = masks.erased(since.0, at.0, slot_left(replacement));", ""),
            (basis, "EditAt::Untold => Err(ChangeError::untold(basis.basis.version(), latest)),", "EditAt::Untold => Ok(None),"),
            (basis, "at: at.map(|at| at.0), written: event", "at: None, written: event"),
            (basis, "if !row_images(&mut changes, defined, id, since, after, &stored, superseded || erased_since)? { return Ok(Err(untold)); }",
             "let _ = row_images(&mut changes, defined, id, since, after, &stored, superseded || erased_since)?;"),
            (condition, "Ok(()) => Ok(Some(vec![])),", "Ok(()) => Ok(None),"),
            (condition, "Err(Refusal::AssertFailed { .. }) => Ok(None)", "Err(_) => Ok(None)"),
            (edges, "changed_slices(stored, clock.0, since.0, superseded)", "changed_slices(stored, clock.0, since.0, true)"),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (mutant,))

    def test_retained_trust_predecessor_mutants(self):
        for law, original, mutant in (
            ("trust opening requires both earlier exact identities",
             "predecessor.require::<PrincipalRevocationCheckpoint>()", "Ok(())"),
            ("covered trust opens against the checked physical predecessor",
             "at <= *through", "at < *through"),
            ("covered trust opens against the checked physical predecessor",
             "publish.through.0 == predecessor.0", "publish.through.0 >= predecessor.0"),
            ("covered trust opens against the checked physical predecessor",
             "root.root_publish.through.0, covered.is_some())", "root.root_publish.through.0, true)"),
            ("covered trust opens against the checked physical predecessor",
             "if first > floor { state.inherit_roots(observed); }", ""),
            ("covered trust opens against the checked physical predecessor",
             "covered.as_ref().and_then(|admitted| admitted.map.as_ref())",
             "Some(state.transactions.head().meta.admitted_schemas())"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "candidate.previous = None;\n        for frame in frames {", "for frame in frames {"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "candidate.previous = None;\n        Ok(receipt)", "Ok(receipt)"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "candidate.charge(frame.charge)?;", "candidate.charge(0)?;"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "tx.receipt().promotion_version(frame.meta.head(), frame.batch.write().predecessor(), predecessor)",
             "tx.receipt().promotion_version(tx.receipt().timed_cut(), frame.batch.write().predecessor(), predecessor)"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "adopt_staged_group(frames, &rows, witness_lo)?", "adopt_staged_group(frames, &rows, None)?"),
            ("the transaction fold reads every staged write and the final metadata from the checked frames",
             "let tx = frame.batch.transaction();", "let tx = last.batch.transaction();"),
            ("the transaction fold reads every staged write and the final metadata from the checked frames",
             "let before = left.as_ref().unwrap_or(&self.head);", "let before = &self.head;"),
            ("the transaction fold reads every staged write and the final metadata from the checked frames",
             "db_writer::tx_key(cut)? != write.tx_key()", "false"),
            ("the transaction fold reads every staged write and the final metadata from the checked frames",
             "Some(lo) if meta.witnessed_lo() < Some(lo) => Arc::new(meta.witnessed(lo)),", "Some(_) => meta,"),
            ("the checked prefix only advances after candidate residency and the final fold",
             "candidate.charge(charge)?;", ""),
            ("tentative charges roll back to the original count",
             "prefix.charges.rollback(previous.charges);", ""),
            ("the same prefix leaves records and charges",
             "self.charges.trim(removed);", "self.charges.trim(removed + 1);"),
            ("the admitted trust arm is decoded only after predecessor validation",
             "            admit_trust()?;", ""),
            ("empty tail retries registered drops under the writer",
             "if !records.retired_key_leases(self.database.options.database).await?.pending_segments.is_empty()", "if false"),
            ("registration precedes the first arm poll",
             "let registration = records.register_segment_lease(db, id, barrier, limit).await?;", ""),
            ("active trim keeps a published basis at the successor floor predecessor",
             "reporter.arm_erase_collection(db).await", "Ok(())"),
            ("active trim keeps a published basis at the successor floor predecessor",
             "let receipt = ledger.journal_listed(log, registration).await?;", ""),
            ("discovery records the installed keepers for exactly the listed segment",
             "log.installed_for_handover(Some(segment)).await.map_err(rtdb_log::log_error)? {\n            self.require_keeper_journal(kept).await?;",
             "log.installed_for_handover(None).await.map_err(rtdb_log::log_error)? {\n            self.require_keeper_journal(kept).await?;"),
            ("discovery records the installed keepers for exactly the listed segment",
             "log.installed_for_handover(Some(segment)).await.map_err(rtdb_log::log_error)? {\n            self.require_keeper_journal(kept).await?;",
             "log.installed_for_handover(Some(segment)).await.unwrap_or_default() {\n            self.require_keeper_journal(kept).await?;"),
            ("discovery records the installed keepers for exactly the listed segment",
             "            self.require_keeper_journal(kept).await?;", "let _ = self.require_keeper_journal(kept).await;"),
            ("handover retains the keeper obligation for the exact segment",
             "for kept in log.installed_for_handover(Some(segment)).await.map_err(rtdb_log::log_error)? {\n            self.take_over_segment(log, kept).await?;",
             "for kept in log.installed_for_handover(None).await.map_err(rtdb_log::log_error)? {\n            self.take_over_segment(log, kept).await?;"),
            ("an empty extent transfers its keepers after recovery and before settlement",
             "if extent.base > extent.end { self.take_over_listed(log, segment).await?; }", ""),
            ("recovery hands over each confirmed segment before retiring its lease",
             "self.take_over_listed(log, SegmentId(id.as_u128())).await?;", ""),
            ("active trim keeps a published basis at the successor floor predecessor",
             "protected: protected_bases.contains(&end)", "protected: true"),
            ("active trim keeps a published basis at the successor floor predecessor",
             "settle_segment_drops(&self.log,", "reconcile_segment_drops(&self.log,"),
            ("active trim keeps a published basis at the successor floor predecessor",
             "if seat.segment().id != segment ||", "if"),
            ("active trim keeps a published basis at the successor floor predecessor",
             "published.published_reference(register)", "Some(published.checkpoint().reference())"),
            ("publication pairs the catalog registration with the reference from the same image",
             "let root = (self.checkpoint.through.0, self.catalog);", "let root = (self.checkpoint.through.0, self.checkpoint.root);"),
            ("publication pairs the catalog registration with the reference from the same image",
             "register.published_image(root, &self.checkpoint.root)?;", "register.publication(root)?;"),
            ("publication pairs the catalog registration with the reference from the same image",
             "RootNamed::Publication(publish)", "RootNamed::Catalog(publish.root)"),
            ("publication pairs the catalog registration with the reference from the same image",
             "entry.object().map(RootNamed::Object)", "None"),
            ("publication pairs the catalog registration with the reference from the same image",
             "let Some(publication) = recheck && !publication.names(&image)?", "false"),
            ("publication pairs the catalog registration with the reference from the same image",
             "published.checkpoint.genesis().id() == segment", "true"),
            ("enumerating publications attaches each covered entry to its own seal",
             "self.covered.iter().filter_map(PublishedRoot::own_object)", "self.pending.iter()"),
            ("enumerating publications attaches each covered entry to its own seal",
             ".filter_map(PublishedRoot::own_object)", ".map(PublishedRoot)"),
            ("enumerating publications attaches each covered entry to its own seal",
             "if entry.is_birth() { None } else { Some(Self(entry)) }", "Some(Self(entry))"),
            ("enumerating publications attaches each covered entry to its own seal",
             "self.published_objects().map(PublishedRoot::root)", "self.protected().copied()"),
            ("erasure requires a covered image at the physical catalog position",
             "if entry.object().is_some() && root.through.0 != identity.0 { return None; }", ""),
            ("erasure requires a covered image at the physical catalog position",
             "register.published_image(identity, &image.basis.checkpoint()?.root)", "register.publication(identity)"),
            ("erasure requires a covered image at the physical catalog position",
             "inventory.damaged.push((key, error));", ""),
            ("a root object takes custody only as the covered image that its register selects",
             "if entry.object().is_none() {", "if false {"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "Standing::of(held.holds(root), held.supplies(root))", "Standing::of(held.supplies(root), held.supplies(root))"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "if !search.opens(standing) {", "if false {"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "match read_listed(store, &key, named.is_some()).await {", "match read_listed(store, &key, true).await {"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "ReplayBase(select_listed(store, db, keys, None, register.as_ref()).await?)", "ReplayBase(select_listed(store, db, keys, None, None).await?)"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "&& !matches!(image.decode()?, ColdRoot::Empty { .. }) {", "&& false {"),
            ("each listed root is judged by the register, its name and its content before it answers a search",
             "names_birth(db, &key), published)", "names_birth(db, &key), false)"),
            ("loss selection uses the installed object's catalog even after the publication lookup",
             "r.publication((through, digest))", "r.publication((0, digest))"),
            ("loss selection uses the installed object's catalog even after the publication lookup",
             "if matches!(selector, RootNamed::Object(_)) && !catalog.names(&image)? {", "if false {"),
            ("retirement checks exact publication or a parked predecessor before fetching",
             "reference == &checkpoint.reference()", "reference.through == checkpoint.through"),
            ("retirement checks exact publication or a parked predecessor before fetching",
             "in_chain: checkpoint_in_chain },", "in_chain: true },"),
            ("retirement checks exact publication or a parked predecessor before fetching",
             "unheld, self.verifier.as_ref(),\n        ).await {", "&[], self.verifier.as_ref(),\n        ).await {"),
        ):
            self.check_rejected_replacements("retained-trust-predecessor", law, original, (mutant,))

    def test_persisted_carrier_freeze_mutants(self):
        for law, original, mutant in (
            ("the frozen standalone Stage fixture proves time advances without a root change",
             "assert_eq!(meta.publication_order_time(), Timestamp(40));",
             "assert_eq!(meta.publication_order_time(), Timestamp::MIN);"),
            ("receipt freeze compares the stored bytes and checks redacted key occupancy",
             "assert_eq!(StoredReceipt::decode(&frozen, original.anchor)?.receipt, original.receipt);",
             ""),
        ):
            self.check_rejected_replacements("persisted-carrier-freeze", law, original, (mutant,))

    def test_bound_frame_payload_and_granted_position_mutants(self):
        for law, original, mutants in (
            ("a fenced record carries each exact bound put payload once",
             "&& *cells == expected => Ok(()),", ("=> Ok(()),", "&& *cells == expected => Ok(()),\n        (None, None) => Ok(()),")),
            ("commit-position terms use the granted position when it skips the predecessor",
             "let position = granted;",
             ("let _ = granted;",)),
            ("the hosted resolver supplies the append position to the same judge",
             "Some(Version(position)), adapter.work.as_ref(),",
             ("None, adapter.work.as_ref(),",)),
        ):
            shell = "bound-judge" if law.startswith("a fenced record") else "adapter-judge-step"
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_derived_entries_take_their_base_rows_cell_through_one_placer(self):
        shell = "one-placer"
        for law, original, mutants in (
            ("the placement check and row routing use the same iid and place",
             "cell_step::cell_of(place, iid.cell())",
             ("cell_step::cell_of(place, 0)", "cell_step::cell_of(Place::Home, iid.cell())")),
            ("the placement check and row routing use the same iid and place",
             "cell_step::at_place(&iid.0, place)", ("cell_step::at_place(&iid.0, Place::Home)",)),
            ("a rejected range reports exactly the start passed for validation",
             'Self::checked(start, end).map_err(|error| error.with_context("start", start.into()))',
             ('Self::checked(start, None).map_err(|error| error.with_context("start", start.into()))',
              'Self::checked(start, end).map_err(|error| error.with_context("start", 0.into()))')),
            ("a rejected bound reports the coordinate of the requested place",
             'Self::checked_end(place, coordinate).map_err(|error| error.with_context("coordinate", coordinate.into()))',
             ('Self::checked_end(0, coordinate).map_err(|error| error.with_context("coordinate", coordinate.into()))',
              'Self::checked_end(place, coordinate).map_err(|error| error.with_context("coordinate", place.into()))')),
            ("a decoded hash window goes through the same range constructor",
             'Self::new(start, end).ok_or("The hash range is outside the placement coordinate")',
             ('Self::new(0, end).ok_or("The hash range is outside the placement coordinate")',
              'Self::new(start, PLACE_CELLS).ok_or("The hash range is outside the placement coordinate")')),
            ("a typed row's cell is its place and its coordinate, from the one placer (SHARD-v2 R57 §1)",
             "Place::At(_) => Cell::in_place(place, keys.row_coordinate(table, key)),",
             ("Place::At(_) => Cell::in_place(place, 0),", "Place::At(_) => Cell::in_place(place, keys.row_coordinate(table, b\"\")),")),
            ("a row's coordinate is the first four bytes of its keyed digest, which a placed iid carries at iid[4..8]",
             "let [a, b, c, d, ..] = digest;\n    u32::from_be_bytes([a, b, c, d])",
             ("let [_, _, _, _, a, b, c, d, ..] = digest;\n    u32::from_be_bytes([a, b, c, d])",
              "let [a, b, c, d, ..] = digest;\n    u32::from_be_bytes([d, c, b, a])")),
            ("a row's coordinate is the first four bytes of its keyed digest, which a placed iid carries at iid[4..8]",
             "self.derive_digest(Self::IID_DOMAIN, table, tag, payload)", ("[0; 32]",)),
            ("the lineage row coordinate and stored iid use the same derived key",
             "self.0.ids.iid.row_coordinate(table, key)", ("0",)),
            ("the locator's cell is the placer's cell of the place it locates",
             "Some((name, _)) => cell_in(self.head.snapshot().lineage_keys(), table, self.place(table, name), key),",
             ("Some((name, _)) => cell_in(self.head.snapshot().lineage_keys(), table, Place::Home, key),",)),
            ("a declared row's cell is the placer's cell of its declared place",
             "Some((name, _)) => cell_in(snapshot.lineage_keys(), table, declared_place(head, table, name), key),",
             ("Some((name, _)) => cell_in(snapshot.lineage_keys(), table, Place::Home, key),",)),
            ("a derived row's iid is its base row's first eight iid bytes then eight bytes of its own digest, so its cell is its base row's",
             "bytes[..8].copy_from_slice(&base.0[..8]);\n        bytes[8..].copy_from_slice(&digest[..8]);",
             ("bytes[..8].copy_from_slice(&digest[..8]);\n        bytes[8..].copy_from_slice(&base.0[..8]);",
              "bytes[..8].copy_from_slice(&digest[..8]);\n        bytes[8..].copy_from_slice(&digest[8..16]);")),
            ("a placed row's cell is its iid's first eight bytes read big-endian",
             "bytes.copy_from_slice(&self.0[..8]);\n        u64::from_be_bytes(bytes)",
             ("bytes.copy_from_slice(&self.0[8..]);\n        u64::from_be_bytes(bytes)", "bytes.copy_from_slice(&self.0[..8]);\n        u64::from_le_bytes(bytes)")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_client_admission_commitment_mutants(self):
        for law, original, mutant in (
            ("the canonical request commits the versioned payload as a digest",
             "[CLIENT_ADMISSION_CANONICAL, &tag, &payload].concat()", "payload"),
            ("the client tag commitment covers the original opaque bytes",
             ".chain_update(self.payload()).finalize().into()", ".finalize().into()"),
            ("the recorded permit and the supplied tag have matching commitments",
             "recorded.is_some(), supplied.is_some(), recorded == supplied", "recorded.is_some(), supplied.is_some(), true"),
            ("the recorded permit and the supplied tag have matching commitments",
             "let recorded = recorded_tag.as_ref().map(ClientAdmissionTag::commitment);",
             "let recorded = tag.as_ref().map(ClientAdmission::digest);"),
            ("the peer needs evidence before installing the checked request and fingerprint",
             "peer_step::evidence_present(tag.is_some(), admission.is_some())", "peer_step::evidence_present(false, admission.is_some())"),
            ("the peer needs evidence before installing the checked request and fingerprint",
             "request.request_digest = digest;", "request.request_digest = None;"),
            ("the peer refuses truncated or unrecognised digest frames",
             "peer_step::digest_frame(marker, bytes.len()).ok_or_else(invalid)?", "peer_step::digest_frame(marker, bytes.len()).unwrap_or(false)"),
            ("the peer must open the commitment with the actual payload",
             "if request.client_admission_digest() != tag.as_ref().map(ClientAdmission::digest)", "if false"),
            ("ordered typed retries compare the admitted tag digest",
             "ordered_fingerprint(adapter, submit, request.client_admission_digest())", "ordered_fingerprint(adapter, submit, None)"),
            ("the retained publication intent retains the same tag commitment",
             "retained_intent(adapter.publication_intent?, adapter.custody_edep, self.client_admission_digest())",
             "retained_intent(adapter.publication_intent?, adapter.custody_edep, None)"),
        ):
            self.check_rejected_replacements("authz-client-admission-commitment", law, original, (mutant,))

    def test_hold_gate_and_trail_mutants(self):
        for shell, law, original, mutants in (
            ('hold-gate-exempt-frames', 'HG1 the Control stream cannot enter the hold gate',
             'if *stream == FrameStream::Control {', ('if *stream == FrameStream::Home {',)),
            ('hold-gate-exempt-frames', 'HG1 only a data transaction, committing Xact, or restore enters the hold gate',
             'else { return Ok(None) };\n        Ok(Some(GatedFrame::Transaction',
             ('else { return Ok(Some(GatedFrame::Restore)) };\n        Ok(Some(GatedFrame::Transaction',)),
            ('hold-gate-exempt-frames', 'HG1 exempt groups take no lease or guard (REDESIGNED \u00a72.10-H.1.2)',
             'if frames.is_exempt() { return Ok(GateCheck::Exempt); }', ('if false { return Ok(GateCheck::Exempt); }',)),
            ('hold-gate-per-unit', 'HG2 the fence refuses a transaction only for a matching written unit or a conservative all-unit erase (REDESIGNED \u00a72.10-H.18: the union over the applicable instances, every unit while a publication applies)',
             'GatedFrame::Transaction(writes) if gating.meets(writes) => return Err(fenced())', ('GatedFrame::Transaction(_) => return Err(fenced())',)),
            ('hold-gate-per-unit', 'H.9.1 an EraseVersions batch without a bound family erase intersects every fence',
             'HoldMask::Unbound => written.touches_all = true,', ('HoldMask::Unbound => written.touches_all = false,',)),
            ('hold-gate-per-unit', 'H.9.1 an EraseVersions batch without a bound family erase intersects every fence',
             'Effect::EraseVersions { .. } | Effect::RowsOwed { .. } => HoldMask::Unbound,',
             ('Effect::EraseVersions { .. } => HoldMask::Unbound,', 'Effect::RowsOwed { .. } => HoldMask::Unbound,')),
            ('hold-gate-per-unit', 'H.9.1 an EraseVersions batch without a bound family erase intersects every fence',
             'mask = log_entry_step::hold_mask(mask, next);', ('mask = next;', 'mask = log_entry_step::hold_mask(next, mask);')),
            ('hold-gate-per-unit', 'H.9.1 an EraseVersions batch without a bound family erase intersects every fence',
             'written.masked.extend(units);', ('written.masked.clear();',)),
            ('hold-gate-per-unit', 'H.9.1 an EraseVersions batch without a bound family erase intersects every fence',
             'written.masked.insert(*unit);', ('written.units.insert(*unit);',)),
            ('hold-gate-per-unit', 'HG2 K9 checks written units while masking units participate only in fence matching',
             '=> Some(&writes.units),', ('=> Some(&writes.masked),',)),
            ('hold-gate-per-unit', 'HG2 an ancestor mark advance only refuses affected decisions writing a unit that ancestor closed (REDESIGNED \u00a72.10-H.1.3, H.17.2(1), H.19 G8)',
             'if units.iter().any(|unit| (mask.closes)(unit)) {', ('if !units.is_empty() {', 'if false {')),
            ('hold-gate-per-unit', 'HG2 an ancestor mark advance only refuses affected decisions writing a unit that ancestor closed (REDESIGNED \u00a72.10-H.1.3, H.17.2(1), H.19 G8)',
             'if mask.mark <= mark_read(*index, *ancestor) { continue; }',
             ('if false { continue; }', 'if mask.mark <= mark_read(0, *ancestor) { continue; }')),
            ('hold-capture-awaits-descendant-terminals', 'HX a committing decision touching a held unit never appends',
             'return Err(hold_gated());', ('return Ok(());',)),
            ('hold-trail-floor', 'the retired mixed family is refused before checkpoint family claims (seam decision 17 Q1, P11)',
             'ReservationRegister::refuse_retired_snapshot(snapshots)?;', ('',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_hold_exact_p_and_historical_capture_mutants(self):
        """\u00a72.10-H-g (H.2.4, H.14, H.15.0, H.15.7, H.19 G9): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-capture-large', "H.15.7 a held copy's key is deterministic: hold, source table, source key, source version and writer database (§2.10-H.15.7)",
             '        digest.update(database.0);\n    }\n    let id: Digest',
             ('        digest.update(database.0);\n    }\n    digest.update(uuid::Uuid::new_v4().as_bytes());\n    let id: Digest',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_hold_precopy_mutants(self):
        """\u00a72.10-H-g2 (H.15.7, H.19 U10, G9 on pre-copies): each law rejects its mutant."""
        large = 'hold-capture-large'
        older = 'hold-after-older-erase'
        for shell, law, original, mutants in (
            # inline everything (TooLarge)
            # non-deterministic copy key (duplicate copies)
            (large, 'H.15.7 a pre-copied version is judged and copied no more, as a family version or as an issuer version (\u00a72.10-H.15.7)',
             'taken: copy.is_none(), ahead,', ('taken: copy.is_none(), ahead: false,',)),
            (large, 'H.15.7 a pre-copied version is judged and copied no more, as a family version or as an issuer version (\u00a72.10-H.15.7)',
             'repeated: copy.as_ref().is_some_and(|copy| !held_keys.insert(copy.key())),', ('repeated: false,',)),
            (large, 'H.15.7 a pre-copied version is judged and copied no more, as a family version or as an issuer version (\u00a72.10-H.15.7)',
             'if !precopied.contains(&(source.table.clone(), source.key.clone(), source.version)) {',
             ('if true {',)),
            (large, 'H.15.7 a pre-copied version that is also an issuer version is marked PresentLocal, so neither path copies it again (\u00a72.10-H.15.7)',
             'if local { adapter::CopyPresence::PresentLocal }',
             ('if local { adapter::CopyPresence::Present }',)),
            # U10: own freeze refuses its pre-copy
            # G9 on pre-copies
            (older, 'G9 a pre-copy at p survives an erase older by version than v decided after p: a copy carries the hold unit and only the generation units the erase leaves open (\u00a72.10-H.19 G9, FINAL RULE)',
             'held_attachments(&hold.id, image)',
             ('image.units.clone()',)),
            (older, 'G9 a pre-copy at p survives an erase older by version than v decided after p: a copy carries the hold unit and only the generation units the erase leaves open (\u00a72.10-H.19 G9, FINAL RULE)',
             '    units.retain(|unit| held_account::copy_carries(GenerationUnit::from_unit(unit).is_some(), closing.contains(unit)));\n',
             ('',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_withdrawing_an_observed_suffix_ends_its_generation(self):
        shell = "scoped-erase"
        for law, original, mutants in (
            ("withdrawing an observed decision suffix ends the Home writer's generation",
             'pub fn end_generation_and_withdraw_from(&mut self, position: u64) -> Vec<TxKey> {\n        self.next_generation();',
             ('pub fn end_generation_and_withdraw_from(&mut self, position: u64) -> Vec<TxKey> {',)),
            ("a new speculative generation is greater in the same writer incarnation and invalidates earlier snapshots",
             'self.generation.generation = kept_run::successor(self.generation.generation).expect("speculative generation exhausted");\n        self.live = Arc::new(());',
             ('self.generation.generation = kept_run::successor(0).expect("speculative generation exhausted");\n        self.live = Arc::new(());',
              'self.generation.generation = kept_run::successor(self.generation.generation).expect("speculative generation exhausted");',)),
            ("a new speculative generation is greater in the same writer incarnation and invalidates earlier snapshots",
             "self.footprint_index.clear();", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_scoped_erase_jobs_run_on_dues_owned_by_their_owner(self):
        """SHARD-v2 §5.1 (R56): the freeze clear and the compaction are dues of the issuer targeted at their owner, on the keeper-witnessed clock."""
        shell = "scoped-erase"
        for law, original, mutants in (
            ('a purge receipt landed is the settlement the adapter answers Purged by, read from the ledger alone (SHARD-v2 §2, R1)',
             'Ok(state) => Ok(observed(state)),',
             ('Ok(_) => Ok(Some(Timestamp::MIN)),',)),
            ('the adapter answers Purged by the same settlement a purge receipt is read by (SHARD-v2 §2, R1)',
             'match self.settlement(position, entry).await? {\n            Settlement::Purged(settled) => settled,',
             ('match Settlement::Pending {\n            Settlement::Purged(settled) => settled,',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_arm_observations_only_join_the_selected_read_set(self):
        for law, original, mutants in (
            ("the shared judge requires the selected observations before settling its outcome",
             "require_arm_observations(&judged, head, submit, &outcome)?;",
             ("let _ = &outcome;",)),
            ("only the selected arm contributes observation dependencies",
             "let mut observations = submit.arm_observations(selected).peekable();",
             ("let mut observations = submit.all_guards().peekable();",
              "let mut observations = submit.arm_observations(Branch::Primary).peekable();")),
            ("hosted first-round guard reads contain only common and selection premises",
             "for guard in submit.selection_guards() {",
             ("for guard in submit.all_guards() {",)),
            ("hosted resolution loads only the arm whose observations the judge requests",
             "predecessor.read_arm(adapter, branch, assigned, answer_replays)?;",
             ("predecessor.read_arm(adapter, adapter::Branch::Primary, assigned, answer_replays)?;",)),
            ("the predecessor marks the requested arm only after materialization",
             "self.read_guards(request, request.submit.arm_observations(branch), assigned, answer_replays, BTreeSet::new())?;",
             ("self.read_guards(request, request.submit.all_guards(), assigned, answer_replays, BTreeSet::new())?;",
              "self.observed_arm = Some(branch);")),
            ("the judge takes authority and selection from the guarded request",
             "let submit = &adapter.submit;",
             ("let submit = input.submit;",)),
            ("a decision keeps the condition reads along with only its selected observations",
             "self.selection_guards().chain(self.arm_observations(branch))",
             ("self.guards.iter().chain(self.arm_observations(branch))",
              "self.selection_guards().chain(self.all_ops().filter_map(Mutation::observation))")),
            ("embedded conflict overlap uses the deciding guard scope",
             "submit.conflict_guards(failed).map(|guard| match guard",
             ("submit.all_guards().map(|guard| match guard",)),
        ):
            self.check_rejected_replacements("arm-observations", law, original, mutants)

    def test_shard_arm_observations_only_collect_the_requested_owner_evidence(self):
        for law, original, mutants in (
            ("selection and arm rounds enumerate disjoint guard scopes (SHARD-v2 R43)",
             "submit.selection_guards().filter(move |_| arm.is_none())",
             ("submit.all_guards().filter(move |_| arm.is_none())",)),
            ("lazy opening of a round does not redeem a seal from either unused guard scope (SHARD-v2 R42)",
             ".filter(|branch| round.is_none_or(|round| round == GuardRound::Arm(*branch)))",
             (".filter(|_| true)",)),
            ("the judge waits for the selected arm's ordered evidence round (SHARD-v2 X2, R43)",
             "comparison::answer(read).ok_or_else(super::db_writer::need_reads)",
             ("Ok(comparison::answer(read).unwrap_or(true))", "Ok(true)")),
            ("the judge waits for the selected arm's ordered evidence round (SHARD-v2 X2, R43)",
             "self.reads().values().any(|read| comparison::answer(read).is_none())", ("false",)),
        ):
            self.check_rejected_replacements("shard-arm-observations", law, original, mutants)

    def test_ordered_write_admission_mutants(self):
        for law, original, mutant in (
            ("the ordered decision takes admission only from trusted authority and actual application effects",
             "record_admission(&mut decision, self.input.request)?;", "let _ = self.input.request;"),
            ("the ordered decision takes admission only from trusted authority and actual application effects",
             "if tx.carries_application_events() {", "if true {"),
            ("fresh and reopened admissions select nonrefused instant edits or application rows",
             "!matches!(self.receipt.outcome, super::Outcome::Refused { .. })\n            && (!self.metadata.instant_edits().is_empty()",
             "(!self.metadata.instant_edits().is_empty()"),
            ("fresh and reopened admissions select nonrefused instant edits or application rows",
             "&& (!self.metadata.instant_edits().is_empty()\n                || self.effects.iter().any", "&& (self.effects.iter().any"),
            ("fresh and reopened admissions select nonrefused instant edits or application rows",
             "if !self.carries_application_events() {", "if false {"),
            ("the ordered stage and replay stage each use the record admission",
             "write_admission: tx.write_admission.as_ref(),", "write_admission: None,"),
            ("the ordered stage and replay stage each use the record admission",
             "stage_record(&self.head, tx, Route::Replay,", "stage_unrecorded(&self.head, tx,"),
            ("admission is authenticated by the application entry without changing its transaction batch",
             "entry.push(Framed::encode(admission)?);", ""),
            ("only an authenticated entry or owner share opens recorded admission",
             "tx.metadata.custody_edep = entry.decode_section::<CustodyEdep>()?;\n        tx.write_admission = entry.decode_section::<EventAdmission>()?;",
             "tx.metadata.custody_edep = entry.decode_section::<CustodyEdep>()?;\n        tx.write_admission = None;"),
            ("only an authenticated entry or owner share opens recorded admission",
             "tx.write_admission = entry.decode_section::<EventAdmission>()?;\n        tx.receipt.admission = tx.write_admission.clone();\n        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_typed::submit::decision::Binding::from_bytes(&binding.0));\n        tx.reaction_retirements = entry.decode_section::<ReactionRetirements>()?;\n        tx.check_owner_sections()?;",
             "tx.write_admission = None;\n        tx.receipt.admission = tx.write_admission.clone();\n        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_typed::submit::decision::Binding::from_bytes(&binding.0));\n        tx.reaction_retirements = entry.decode_section::<ReactionRetirements>()?;\n        tx.check_owner_sections()?;"),
            ("fresh and reopened admissions select nonrefused instant edits or application rows",
             "if self.receipt.admission != self.write_admission { return Err(invalid_record()); }\n", ""),
            ("every owner-section check includes the write admission check",
             "        self.check_write_admission()?;\n", ""),
            ("every owner-section check includes the write admission check",
             "        if self.receipt.decision.is_some() && self.decision_outcome().is_none() { return Err(invalid_record()); }\n", ""),
            ("a reaction retirement rides only the frameless sources-retired refusal",
             "if !retired || self.adapter_frame.is_some() || !self.effects.is_empty() || !self.metadata.is_empty() {",
             "if !retired || self.adapter_frame.is_some() {"),
            ("stage stamps only application events and excludes engine bookkeeping",
             "&& *table != receipts_table()).then_some(table)", ").then_some(table)"),
            ("Arrow puts carry only the ordered application admission",
             "write_admission.filter(|_| application_event_table(effect).is_some())", "write_admission"),
            ("Arrow puts carry only the ordered application admission",
             "buffer.append_funded_put_document(table, &EntityId::Binary(key.clone()), Some(cells), document, *valid, admission)?;",
             "buffer.append_funded_put_document(table, &EntityId::Binary(key.clone()), Some(cells), document, *valid, None)?;"),
            ("a write admission section cannot be replayed as a standalone operation",
             "entry.any_in(SectionFamily::needs_transaction) || ", ""),
        ):
            self.check_rejected_replacements("authz-ordered-admission", law, original, (mutant,))

    def test_ordered_admission_custody_mutants(self):
        for law, original, mutant in (
            ("fresh resolution verifies recorded tag custody before staging a new application event",
             "and_then(|adapter| adapter.decision);\n    tx.check_owner_sections()\n}", "and_then(|adapter| adapter.decision);\n    Ok(())\n}"),
            ("fresh resolution verifies recorded tag custody before staging a new application event",
             "tx.receipt.admission = request.write_admission.clone();", "tx.receipt.admission = None;"),
            ("ordered and replayed records match presence and bytes to the canonical request commitment",
             "actual.as_ref().map(rtdb_value::admission::ClientAdmissionTag::commitment) != expected",
             "actual.is_some() != expected.is_some()"),
            ("ordered and replayed records match presence and bytes to the canonical request commitment",
             "admission.client_tag.as_ref().map(rtdb_value::admission::ClientAdmissionTag::try_from).transpose()", "Ok(None)"),
        ):
            self.check_rejected_replacements("authz-ordered-admission", law, original, (mutant,))

    def test_exact_replica_admission_mutants(self):
        for law, original, mutant in (
            ("exact replica admission proves tenant membership before checking rights",
             "if !target.access.admits(principal.tenant_member()) {",
             "if false {"),
            ("exact replica capability admission shares the cell pool and birth decision",
             "if capability.cell() != &target.cell {",
             "if false {"),
            ("exact replica capability admission shares the cell pool and birth decision",
             "target.pool.as_str(), target.id, &target.birth_key, target.access.explicit_ceilings(), RightSet::only(Right::Read),",
             "capability.pool().as_str(), target.id, &target.birth_key, target.access.explicit_ceilings(), RightSet::only(Right::Read),"),
            ("native compares the replica to the exact target before opening it",
             "|| replica.read.capability_scope() != Some((target.pool.as_str(), target.birth_key.as_slice()))",
             ""),
            ("native reopens the same replica target and read port before release",
             "if current.target != replica.target || !Arc::ptr_eq(&current.read, &replica.read) {",
             "if !Arc::ptr_eq(&current.read, &replica.read) {"),
        ):
            self.check_rejected_replacements("exact-replica-admission", law, original, (mutant,))

    def test_reaction_debt_controls(self):
        shell = "reaction-debt"
        exact_place = "every reaction-purpose slot projects into its exact table, enrollment and place including ordinary and superseded keyed addresses"
        bounded = "hosted reads the exact count and at most one first due at the same slot root through the shared observation"
        custody = "hosted checks live custody and returns the same slot root and cut that supplied both states"
        hosted_scope = "hosted admits unrestricted visibility before reading and rechecks the database's scope before delivering"
        embedded = "embedded admits unrestricted visibility and uses the same bounded exact-place observation"
        reconstruction = "embedded slot replacement and retention update the captured projection and restore rebuilds it"
        for law, original, mutants in (
            (exact_place, "None => ReactionDebtAddress::Ordinary,", ("None => return None,",)),
            (exact_place, "Some((_, _, generation, start)) => ReactionDebtAddress::Keyed(generation, start),",
             ("Some((_, _, generation, start)) if generation == current => ReactionDebtAddress::Keyed(generation, start),",)),
            (exact_place, "ReactionDebtSelection::new(row.table.clone(), place, id)?",
             ('ReactionDebtSelection::new(row.table.clone(), b"place", id)?',
              "ReactionDebtSelection::new(table.clone(), place, id)?")),
            (exact_place, "match slots.get(REACTION_PURPOSE)?", ('match slots.get("ordinary")?',)),
            ("the persisted fold applies debt edits to the same slot root as the slot replacements",
             "self.edit_reaction_debt(base, debt_changes, upgrade_debt, &mut edits.slots).await",
             ("", "self.edit_reaction_debt(base, debt_changes, upgrade_debt, &mut separate_root).await")),
            ("conversion retires the superseded slot and stages its successor rows in one fold",
             "rows.insert(wake.row, slots);", ("",)),
            ("conversion retires the superseded slot and stages its successor rows in one fold",
             "BTreeMap::from([(old_address.row().clone(), Slots::default())])", ("BTreeMap::new()",)),
            ("a fork routes the resulting slots through the debt-maintaining fold",
             "self.stage_rows(child, slots).await", ("Ok(child)",)),
            ("a restore routes the rewound slots through the debt-maintaining fold",
             "self.edit_rows(base.as_ref(), changes, DeadlineTransition::Transaction, checkpoint.is_some(), &mut edits).await?;", ("",)),
            (bounded, "let counts = self.debt_counts(&root, place).await?;",
             ("let _ = self.all_slots(roots).await?;\n        let counts = self.debt_counts(&root, place).await?;",)),
            (bounded, "let earliest = if counts.has_armed() { self.first_armed_due(&root, place).await? } else { None };",
             ("let earliest = self.first_armed_due(&root, place).await?;",
              "let earliest = if counts.has_armed() { self.first_armed_due(other, place).await? } else { None };")),
            ("retiring the minimum clears its due entry and equal dues keep separate slot addresses",
             "edits.insert(due_key(change, at), None);", ("",)),
            ("retiring the minimum clears its due entry and equal dues keep separate slot addresses",
             "key.extend_from_slice(&ordered_instant(at));", ("key.extend_from_slice(&ordered_instant(!at));",)),
            ("retiring the minimum clears its due entry and equal dues keep separate slot addresses",
             "key.extend_from_slice(&start.to_be_bytes());", ("",)),
            ("the due seek takes the first entry within the exact place prefix", "visit_prefix(&self.pages, root, prefix.clone(),",
             ("visit_prefix(&self.pages, root, vec![REACTION_DEBT],",)),
            ("the due seek takes the first entry within the exact place prefix",
             "first = Some(at);\n            Ok(false)",
             ("first = Some(at);\n            Ok(true)",)),
            ("no missing counter certifies zero for an uncovered legacy enrollment",
             "if counts.is_none() && !self.debt_covered(&root).await?", ("if false",)),
            ("legacy coverage is built from the same authoritative slot projection before count edits",
             "apply_change(counts.entry(change.place.clone()).or_default(), &change, edits)?;", ("",)),
            (embedded, "self.counts.get(place).copied().unwrap_or_default()", ("self.rows.iter().fold(ReactionDebtCounts::default(), fold)",)),
            (embedded, ".next().filter(|(selected, _, _)| selected == place)", (".last().filter(|(selected, _, _)| selected == place)", ".next()")),
            (embedded, "rtdb_typed::submit::reaction::require_read_scope(Some(scope))?;\n        self.require_live()?;\n        Ok(self.state.deadlines.reaction_debt(place))",
             ("self.require_live()?;\n        Ok(self.state.deadlines.reaction_debt(place))",)),
            (reconstruction, "state.deadlines = DeadlineSlots::from_rows(restored);", ("",)),
            (reconstruction, "ReactionDebtChange::between(row, &before, next)", ("None",)),
            (hosted_scope, "rtdb_typed::submit::reaction::require_read_scope(Some(&scope)).map_err(|_| Reason::Forbidden(Empty {}))?;", ("",)),
            (hosted_scope, "self.confirm_reader(database, admitted, &pool, &scope).await?;", ("",)),
            (custody, "let roots = read.roots;", ("let roots = unverified_roots;",)),
            (custody, "through: head.cut(), slots_root: roots.slots", ("through: current_cut, slots_root: roots.slots",)),
            (custody, "        read.confirm().await?;\n", ("",)),
            (custody, "Ok(read.view.handle().clear_family(&InflightBasis::of(&head), None, debt).await?)", ("Ok(Cleared::checked(debt))",)),
            ("the wire cut uses the database identity and cut of the selected holder",
             "database_id: Bytes::copy_from_slice(read.holder.0.as_bytes()),",
             ("database_id: Bytes::copy_from_slice(&request.database.0),",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_inherited_text_erasure_corrects_the_held_cut_with_its_mask(self):
        shell = "text-statistics-epoch"
        for law, original, mutant in (
            ("erasure applies the signed live transition after the bounded sample subtractions",
             "let (next, live) = self.correct_erasure_samples(at, corrections)?;",
             "let (next, live) = (self.clone(), BTreeMap::new());"),
            ("erasure applies the signed live transition after the bounded sample subtractions",
             "self.documents.values.subtract(range, step.count)", "()"),
            ("an inherited erase corrects matching source evidence at the unchanged row cut",
             "if decision <= at || at < self.through()",
             "if decision < at || at < self.through()"),
            ("an inherited erase corrects matching source evidence at the unchanged row cut",
             "next.update_partitions(head.into(), floor, live, PartitionUpdate::InheritedErasure)?",
             "next.update_partitions(decision.into(), floor, live, PartitionUpdate::InheritedErasure)?"),
            ("reflecting a mask installs its corrected samples and retires only unbacked images",
             "for (key, place) in self.unbacked.clone() {", "for (key, place) in self.images.keys().cloned() {"),
            ("reflecting a mask installs its corrected samples and retires only unbacked images",
             "index.text_epochs.retire_unbacked();", "index.text_epochs = TextEpochs::default();"),
            ("an unsharded lineage mask signs its correction against the same captured ancestor prefix",
             "step::after_models(erases, changed)?", "Some(erases)"),
            ("an unsharded lineage mask signs its correction against the same captured ancestor prefix",
             "self.text_corrections(&head, &erases, version).await?;", "self.text_corrections(&head, &[], version).await?;"),
            ("an unsharded lineage mask signs its correction against the same captured ancestor prefix",
             "let suffix = self.erasure_reader.inherited_subjects(uuid::Uuid::from_bytes(database), after, through).await?;",
             "let suffix = self.erasure_reader.inherited_subjects(uuid::Uuid::from_bytes(database), None, through).await?;"),
            ("mask replay installs correction and census before rebasing the unchanged cut",
             "self.install_lineage_mask(frame_version, &erases, evidence, &mask.rows)?;",
             "self.install_lineage_mask(frame_version, &erases, None, &mask.rows)?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_an_author_judges_a_text_index_definition(self):
        self.check_rejected_replacements(
            "text-statistics-epoch", "only an author judges a definition of a text index, over the rows that are there",
            "if matches!(text_writes, RecordTextWrites::Author) && authors_local_writes {\n        crate::index_settlement::require_definitions_countable(metadata.defines(), &write, histories, base, &meta)?;",
            ("if authors_local_writes {\n        crate::index_settlement::require_definitions_countable(metadata.defines(), &write, histories, base, &meta)?;",
             "if matches!(text_writes, RecordTextWrites::Author) && authors_local_writes {\n        crate::index_settlement::require_definitions_countable(metadata.defines(), &write, histories, base, before)?;"),
        )

    def test_numeric_sql_erase_needs_no_before_image_with_complete_checkpoints(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "exact SQL erase replay prefetches locality history only for legacy invalidation",
            "evidence.has_sources() && self.head.meta.has_unbacked_text_checkpoints(table)",
            ("evidence.has_sources()", "false"),
        )
        self.check_rejected_replacements(
            shell, "complete numeric SQL erase evidence bypasses legacy locality history",
            "if corrected.is_some_and(|evidence| evidence.has_sources()) && !meta.has_unbacked_text_checkpoints(table) {",
            ("if false {", "if corrected.is_some() {"),
        )

    def test_unsharded_admission_uses_the_committed_family_mask_without_resolution(self):
        for shell, law, original, mutants in (
            ("erased-units", "a family erase is owed until the reading database's own ledger resolves it, and an ancestor's resolution is not its own (R5c)",
             "all_lacking(&self.resolved, &self.family).into_iter()\n            .map(", ("self.family.iter()\n            .map(",)),
            ("erased-units", "fresh reads take the committed mask directly at every owner and resolve nothing before they serve (SHARD-v2 R52)",
             "        self.settle_confirmed_read().await?;\n        Ok(read)",
             ("        Ok(read)",)),
            ("erased-units", "fresh reads take the committed mask directly at every owner and resolve nothing before they serve (SHARD-v2 R52)",
             "        self.database.erasure_work().refresh_ledgers_now().await\n    }",
             ("        Ok(())\n    }",)),
            ("captured-erasure", "the admitted mask comes from fresh lineage marks with no resolution fence, at one shard and at every owner (SHARD-v2 R52)",
             "        self.database.erasure_reader.refresh(self.database.chain_of(descent), rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await\n    }",
             ("        self.database.erasure_reader.refresh(self.database.chain_of(descent), rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await\n    }",
              "        self.database.erasure_reader.refresh(self.database.chain_of(descent), rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await.and_then(|masks| masks.unresolved().is_empty().then_some(masks).ok_or_else(rtdb_log::no_writer))\n    }")),
            ("captured-erasure", "row admission and a feed's observation take the same committed family prefix, with no resolution fence (SHARD-v2 R52)",
             "        let (masks, _) = self.writes.read_masks().await?;\n        Ok(ReadAdmission { floor: floor.0, masks })",
             ("        let (masks, _) = self.writes.read_masks().await?;\n        let masks = if masks.unresolved().is_empty() { masks } else { return Err(follower_unavailable()) };\n        Ok(ReadAdmission { floor: floor.0, masks })",)),
            ("captured-erasure", "row admission and a feed's observation take the same committed family prefix, with no resolution fence (SHARD-v2 R52)",
             "    pub(crate) async fn observe_family_mask(&self) -> Result<Arc<LineageErasures>> {\n        self.writes.read_masks().await.map(|(masks, _)| masks)\n",
             ("    pub(crate) async fn observe_family_mask(&self) -> Result<Arc<LineageErasures>> {\n        Ok(LineageErasures::none())\n",)),
            ("captured-erasure", "unsharded typed and SQL change pages check the captured family mask before returning",
             "request, scope).await?;\n            self.handle.require_current_family(&InflightBasis::of(&head)).await?;\n            Ok(page)",
             ("request, scope).await?;\n            Ok(page)",)),
            ("captured-erasure", "unsharded typed and SQL change pages check the captured family mask before returning",
             "            ).await?;\n            self.handle.require_current_family(&InflightBasis::of(&head)).await?;\n            Ok(page)",
             ("            ).await?;\n            Ok(page)",)),
            ("captured-erasure", "a decoded redaction preserves its original event without the payload",
             "EventMask::Erase => None,\n        EventMask::Delete => Some(StoredEvent { admission: None, operation: StoredOperation::DELETE, ..event }),\n        EventMask::Redact => Some(StoredEvent { admission: None, operation: StoredOperation::Redacted, ..event })",
             ("Some(StoredEvent { operation: StoredOperation::DELETE, ..event })",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_held_erasure_preserves_subject_copies_and_masks_holds_and_exact_generations(self):
        for law, original, mutant in (
            ("a new held image drops only the generations its decision closes",
             "units.retain(|unit| held_account::copy_carries(GenerationUnit::from_unit(unit).is_some(), closing.contains(unit)));", ""),
            ("a new held image drops only the generations its decision closes",
             "copy_carries(GenerationUnit::from_unit(unit).is_some(), ", "copy_carries(true, "),
            ("the erase writes the original image before applying source masks",
             "Value::Binary(held_image(image))", "Value::Binary(Vec::new())"),
            ("the erase writes the original image before applying source masks",
             "let table = legal_hold_definition().table;\n                        emitted.extend(copies.into_iter().map(|row| Write::Put { table: table.clone(), row }));",
             "emitted.extend(copies.into_iter().map(|row| Write::Put { table: source_table.clone(), row }));"),
            ("the erase writes the original image before applying source masks",
             "view.require_hold_destinations(copies.iter().map(Row::key).collect())?;", ""),
            ("held reads are governed by hold ID",
             'Visibility { column: "hold".into() }', 'Visibility { column: "_place".into() }'),
            ("held reads are governed by hold ID",
             "table.is_legal_hold().then(|| &*HELD)", "Some(&*HELD)"),
            ("held reads are governed by hold ID",
             "table.is_legal_hold().then(|| &*HELD)", 'table.table.starts_with("held").then(|| &*HELD)'),
            ("generation selection binds both the protection and the exact generation",
             "let named = image(&self);",
             "let named = self.protection;"),
            ("a row has one generation per protection and bounds both attachment kinds",
             "if !protections.insert(generation.protection) { return false; }",
             "protections.insert(generation.protection);"),
            ("a filter over a held copy sees the unit of its hold and the unit of its record alone",
             "Cow::Owned(source.into_iter().chain([hold_unit(hold)]).collect())", "Cow::Borrowed(&row.units)"),
            ("a filter over a held copy sees the unit of its hold and the unit of its record alone",
             "Some(Value::Id(source)) => Some(held_source(source))", "Some(Value::Id(source)) => Some(source.clone())"),
            ("unit posting membership uses the same held selection",
             "put_postings(unit_digests(table, &row.units), expires,", "put_postings(Vec::new(), expires,"),
            ("the erase judge selects held versions by the unit posting set",
             "units.iter().filter_map(|unit| by_unit.get(unit.as_slice()))", "by_unit.values()"),
            ("hosted erase decisions recheck the posting candidates by the same membership",
             "if !units.is_disjoint(erased) {", "if true {"),
            ("a version's stored attachment digest is taken from its attachment cell",
             "attached(first, UnitDigest::of).ok_or_else(unlisted_units)",
             "Ok(attached(first, UnitDigest::of).unwrap_or_default())"),
            ("a matching hold unit or exact generation masks the held copy without a member's exact report",
             "units.iter().any(|unit| masks.closes_in_memory(&unit.0))",
             "units.iter().all(|unit| masks.closes_in_memory(&unit.0))"),
            ("a matching hold unit or exact generation masks the held copy without a member's exact report",
             "event_step::needs_columns(is_receipts_table(table), masks.has_closed_units())",
             "event_step::needs_columns(is_receipts_table(table), false)"),
            ("K11 persists the shared operation using the held attachment selection",
             "erasure_units_of(&job.table, event, &self.memory)\n", "event_units(event, &self.memory)\n"),
            ("R53 patches each retained file using that file's held attachment selection",
             "&site, file_subjects, erased.closed_units, source, &retracted, &routers",
             "&site, &subjects, erased.closed_units, source, &retracted, &routers"),
        ):
            self.check_rejected_replacements("held-image-erasure", law, original, (mutant,))

    def test_held_history_needs_original_evidence(self):
        for law, original, mutant in (
            ("retained images need the event generation, original basis and row key",
             "generations.get(&generation)", "generations.get(&0)"),
            ("retained images need the event generation, original basis and row key",
             "cells::event_written_basis(event), cells::event_binary(event, typed::ID)", "Some(head.meta.head().basis), None"),
            ("retained definitions follow their own version and generation",
             "entry(branch.generation)", "entry(0)"),
            ("held history visits all primary generations before appending native samples",
             ".chain(definitions.keys())", ""),
            ("held history visits all primary generations before appending native samples",
             "if !event_attached(event, &name, units)?", "if false"),
            ("native held samples keep their writer and live label",
             "step::sample_writer(ancestor,", "step::sample_writer(None,"),
        ):
            self.check_rejected_replacements("held-image-erasure", law, original, (mutant,))

    def test_embedded_retained_hold_capture_seeks_only_selected_unit_postings(self):
        law = "embedded retained hold capture seeks only the selected unit posting prefixes"
        for original, mutant in (
            ("Self::hold_state_tables(&state, digests, units, closed,",
             "Self::hold_state_tables(&state, closed.clone(), units, closed,"),
            ("self.unit_row_keys(units).into_iter().filter_map(move |key| self.rows.get(&key))",
             "self.rows.values()"),
            ("for event in table.unit_events(&digests)", "for event in table.rows.values().flatten()"),
            ("self.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))",
             "self.unit_keys.range(unit.0.to_vec()..).take_while(move |_| true)"),
        ):
            self.check_rejected_replacements("held-image-erasure", law, original, (mutant,))

    def test_an_erase_by_unit_reaches_the_rows_that_no_live_table_shows(self):
        for shell, law, original, mutants in (
            ("erased-units", "carrier images respect the generation and a put supplies its own written basis",
             "step::put_definition(old, defined)", ("step::put_definition(false, defined)",)),
            ("erased-units", "carrier images respect the generation and a put supplies its own written basis",
             "None => (cells::attached_units(stored, name)?, None, Some(event.as_ref()))",
             ("None => (BTreeSet::new(), None, Some(event.as_ref()))", "None => (cells::attached_units(stored, name)?, None, None)")),
            ("erased-units", "carrier images respect the generation and a put supplies its own written basis",
             "step::carrier_origin(written, version.version)", ("step::carrier_origin(None, version.version)", "step::carrier_origin(written, 0)")),
            ("erased-units", "only complete ended rows supply expiry groups and damaged erased rows are checked for count debt",
             "step::expiry_source(defined.def.expires, lacks.len(), ended)",
             ("step::expiry_source(defined.def.expires, 0, ended)", "step::expiry_source(true, lacks.len(), ended)")),
            ("erased-units", "only complete ended rows supply expiry groups and damaged erased rows are checked for count debt",
             "step::count_debt(lacks.len(), erased.len())", ("step::count_debt(lacks.len(), 0)", "step::count_debt(0, erased.len())")),
            ("erased-units", "each digest checks its own carrier bit across both suffixes",
             "retire_numbered_posting(&left, *number)", ("retire_numbered_posting(&left, 0)", "true")),
            ("erased-units", "an erase by unit reads the postings of dropped tables and the rows of every generation",
             "image_required(copies, name.is_legal_hold())", ("image_required(copies, false)", "image_required(false, name.is_legal_hold())")),
            ("erased-units", "an erase by unit reads the postings of dropped tables and the rows of every generation",
             "row_complete(room, versions.len(), *beyond)", ("row_complete(room, versions.len(), 0)", "row_complete(room, room, *beyond)")),
            ("erased-units", "an erase by unit reads the postings of dropped tables and the rows of every generation",
             ".chain(dropped.iter().map(|name| (name, None)))", ("",)),
            ("erased-units", "an erase by unit reads the postings of dropped tables and the rows of every generation",
             "let within = may_limit_history(changed.contains(&row),", ("let within = may_limit_history(false,",)),
            ("erased-units", "an erase by unit reads the postings of dropped tables and the rows of every generation",
             "unerased_carriers(unmasked_generation(view, &table, 0, events))", ("unerased_carriers(unmasked(view, &table, events))",)),
            ("erased-units", "an erase by unit seeks its postings and versions from version zero, also below a drop",
             "Reader::new(head, storage, at, memory)?.from_valid(valid_from);",
             ("Reader::new(head, storage, at, memory)?.from_valid(valid_from).showing_from(1);",)),
            ("held-image-erasure", "every file that can hold a version that a restore undid, or a row of an earlier table of the name, is searched by unit",
             ".unwrap_or_else(|| head.may_hold_undone(file.first, file.capped_at))", (".unwrap_or(false)",)),
            ("held-image-erasure", "every file that can hold a version that a restore undid, or a row of an earlier table of the name, is searched by unit",
             "tables.extend(unnamed.keys().cloned());", ("",)),
            ("held-image-erasure", "every file that can hold a version that a restore undid, or a row of an earlier table of the name, is searched by unit",
             "searched_below(undone, file.first.0, shown_from)", ("searched_below(undone, file.first.0, 0)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_member_resolution_requires_an_exact_attachment_digest(self):
        law = "a member's resolution erases exactly its versions carrying a unit the family erase names, by digest (R5c)"
        for original, mutants in (
            ("units.iter().map(index::digest_entries).collect::<Vec<KeyRange>>()", ("Vec::new()",)),
            ("Names::Copies(unit) => ([*unit].into(), Told::Every)", ("Names::Copies(_) => (BTreeSet::new(), Told::Every)",)),
            ("matches!(names, Names::Units(_));", ("false;",)),
            ("left.take(key.len(), carriers, found)", ("left.take(key.len(), carriers, &BTreeSet::new())",)),
            ("if !whole { return Ok((part, true)); }", ("if !whole { return Ok((part, false)); }",)),
        ):
            self.check_rejected_replacements("erased-units", law, original, mutants)

    def test_a_part_of_an_erase_goes_on_where_the_last_one_ended(self):
        for law, original, mutant in (
            ("a part of an erase reads a row through the masks of the parts before it, so it goes on where they ended",
             "self.visit_selected(&read.table, EventSelection::Span(read.iid, read.iid), Some(&columns), &mut |event| {\n                gathered.take(&event, named)?;",
             "self.visit_unmasked(&read.table, EventSelection::Span(read.iid, read.iid), Some(&columns), &mut |event| {\n                gathered.take(&event, named)?;"),
            ("a part of an erase learns the units of every version that it does not hold, and asks for each unit by digest",
             "if self.later.insert(unit)", "if self.later.remove(&unit)"),
            ("a part of an erase learns the units of every version that it does not hold, and asks for each unit by digest",
             "sought: units.iter().any(sought)", "sought: units.iter().all(sought)"),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_fusion_cannot_drop_one_projections_dependencies(self):
        law = "fusion carries the witnessed dependencies of every component read"
        self.check_rejected_replacements(
            "derived-read-footprint", law,
            "footprints.push(page.footprint.clone());",
            ("if component.weight.0 == 0.0 { continue; }\n            footprints.push(page.footprint.clone());",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", law,
            ".map(|(left, right)| left.combine(right))",
            (".map(|(left, _)| left)", ".map(|(_, right)| right)"),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", law,
            "footprints.iter().map(|footprint| footprint.derived.clone())",
            ("footprints.iter().take(2).map(|footprint| footprint.derived.clone())",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", law, "if self.shares_fuse_selection() {",
            ("if true {",),
        )

    def test_opening_a_derived_read_witness_needs_its_seal_and_read_context(self):
        self.check_rejected_replacements(
            "derived-read-footprint",
            "the shared witness opener authenticates before decoding either representation",
            "let payload = open_read_token::<DerivedReadToken>(database, keys, token).await?;",
            ("let payload = token;",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint",
            "read witness redemption authenticates the envelope before opening its evidence and checks its context",
            "let witness = tokens::open_derived_witness(self.database_id, self.keys.as_ref(), token).await?;\n        witness.check_context(*self.database_id.as_bytes(), incarnation, scope)?;",
            ("let witness = tokens::open_derived_witness(self.database_id, self.keys.as_ref(), token).await?;\n        let _ = (incarnation, scope);",),
        )

    def test_compact_witnesses_keep_the_same_evidence_on_both_paths(self):
        exact = "the compact witness retains the exact footprint and the existing length bound"
        for law, original, mutants in (
            (exact, "self.try_encode_as(Self::COMPACT_ENCODING, compact_witness_encoding)", ("Ok(None)",)),
            (exact, "encoding().serialize_into(&mut bytes, self)", ("encoding().serialize_into(&mut bytes, &())",)),
            (exact, "authenticated.len() > DerivedReadToken::MAX_BYTES", ("false",)),
            ("the writer opens the same sealed evidence as the live reader",
             "let opened = match tokens::open_derived_witness(database, keys, sealed).await {",
             ("let opened = match rtdb_index::witness::WitnessEvidence::decode(sealed) {",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_a_witnessed_guard_checks_ordered_signed_commits_at_the_predecessor(self):
        self.check_rejected_replacements(
            "derived-read-footprint", "one matcher judges every complete signed commit in version order (SHARD-v2 ix-guard)",
            "(new_member || matcher.commit(&writes, |_, _| true) == Matched::Recheck)",
            ("(new_member)", "(new_member || matcher.commit(&writes, |_, _| false) == Matched::Recheck)",
             "(matcher.commit(&writes, |_, _| true) == Matched::Recheck)"),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the ordered judge matches authenticated witness evidence from complete commits",
            "let context = witness.check_context(head.basis.database_id(), incarnation, scope);",
            ("let context = Ok(());",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the ordered decision routes authenticated witness evidence to its complete-commit judge",
            "Some(Ok(OpenedWitness::Derived(witness))) => witnessed_changes(view, &self.definitions, witness, request.visibility.read_scope(), None)?,",
            ("Some(Ok(OpenedWitness::Derived(_))) => WitnessCheck::Checked { first: None, expiry: None },",),
        )

    def test_witness_admission_requires_its_cut_above_both_floors(self):
        law = "both witness modes require a retained floor and the authenticated exact cut"
        for original, mutants in (
            ("meta.raised_floor().map(|floor| floor.position), view.head.erases_named_from(", ("None, view.head.erases_named_from(",)),
            ("erases_named_from(|table| *table == selected)", ("erases_named_from(|_| false)",)),
            ("view.head.erases_named_from(|table| *table == selected).map(|named| named.0))", ("None)",)),
            ("rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()", ("false",)),
            ("match view.exact(at.basis) {", ("match Ok(at) {",)),
            ("if confirmed != at {", ("if false {",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_an_oversized_witness_tries_intermediate_covers_before_places(self):
        law = "an oversized witness tries intermediate covers before covering places"
        for original, mutants in (
            ("while covered.footprint.merge_neighbours() {", ("while false {",)),
            ("if let Some(bytes) = covered.try_encode()? { return Ok(Some(bytes)); }", ("let _ = covered.try_encode();",)),
            ("if covered.footprint.cover_places() { return covered.try_encode(); }", ("return Ok(None);",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_live_summaries_bind_the_exact_scope_and_net_the_whole_commit(self):
        live = "live summaries use the signed answer matcher on their exact candidate ranges"
        count = "counts compare cardinality and occurrence evidence after the complete commit"
        groups = "groups compare the value after the complete commit and totals use their own matcher"
        totals = "totals compare the value after the complete commit"
        for law, original, mutants in (
            (live, "part.sections.folded(use_as == Use::Live)", ("part.sections.folded(use_as == Use::Unchanged)",)),
            (live, "entries.filter(|entry| keys.contains_candidate(&entry.key))", ("entries",)),
            (count, "delta.checked_add(entry.signed_summary().rows)", ("delta.checked_add(i128::from(entry.summary.rows))",)),
            (count, "delta = next;\n                    after = after.combine(ContributorDigest::signed(entry));",
             ("delta = next;\n                    after = *contributors;",)),
            (count, "i128::from(*count).checked_add(delta) != Some(i128::from(*count)) || after != *contributors", ("delta != 0", "after != *contributors")),
            (groups, "answer(next).is_some_and(|after| after == before)", ("true", "answer(next).is_some()")),
            (groups, "Self::Total(total) => return total.commit(entries, kept_rows)", ("Self::Total(_) => return Effect::Stable",)),
            (totals, "rtdb_index::total::observed_sum(before, *overflow) != rtdb_index::total::observed_sum(after, *overflow)", ("before != after",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_live_aggregate_contributor_witnesses(self):
        groups = "group witnesses compare the admitted contributor digest even when all group deltas net to zero"
        totals = "total witnesses compare both value and contributor changes after netting all signs"
        seed = "summary clock seeds preserve the originating version when deriving each slice"
        for law, original, mutants in (
            (groups, "if after != *contributors { return Effect::Recheck; }\n                !maintain_groups(inputs, keys, measures, deltas)",
             ("!maintain_groups(inputs, keys, measures, deltas)", "if after != *contributors { return Effect::Recheck; }\n                false")),
            (totals, "let mut changed = delta.rows + kept_rows != 0 || after_contributors != *contributors;",
             ("let mut changed = true;", "let mut changed = delta.rows + kept_rows != 0;")),
            (seed, "let image = Image { row, version };", ("let image = Image { row, version: synthetic };",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_complete_groups_restore_the_value_matcher_from_the_authenticated_recipe(self):
        groups = "complete groups must use a covered ordered plan and fold all prefixes before issuing value evidence"
        held = "held aggregate state stays in the authenticated recipe and is restored only after the erasure check"
        restore = "held live restoration replaces the matcher on the original authenticated section ranges"
        for law, original, mutants in (
            (groups, "&& !ordered {\n                return Err(invalid_predicate(\"No admitted ordered index covers the complete groups\"));",
             ("&& false {\n                ",)),
            (groups, "if !complete && examined == SECTION_PAGE_WORK {", ("if examined == SECTION_PAGE_WORK {",)),
            (held, "serialize_into(&mut recipe, &(operands, summary))", ("serialize_into(&mut recipe, &operands)",)),
            (held, "check_erasure(&self.erasure, self.witness.cut().basis.version())?;", ("",)),
            (held, "if held.recipe != recipe_digest(recipe)", ("if false",)),
            (held, "if kind == RecordedKind::LiveAggregate || held.witness.footprint().memberships().next().is_none()",
             ("if held.witness.footprint().memberships().next().is_none()",)),
            (restore, "Self::OrderedRanges(key) => key.same(section),", ("Self::OrderedRanges(_) => true,",)),
            (restore, "projection.sections = Arc::new(Sections::Summary(section, summary));", ("let _ = summary;",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_count_contributors_bind_the_admitted_signed_occurrence(self):
        identity = "count contributors bind their places and immutable originating versions with both signs"
        capture = "the complete signed count captures and seals the digest of its admitted summary"
        for law, original, mutants in (
            (identity, "digest.update(place);", ("digest.update([]);",)),
            (identity, "digest.update(entry.version.to_bytes());", ("digest.update(Version::default().to_bytes());", "")),
            (identity, "Sign::Minus => i256::ZERO.wrapping_sub(contribution)", ("Sign::Minus => contribution",)),
            (capture, "let (rows, selected) = read.count(range, window);", ("let (rows, selected) = read.count(range, None);",)),
            (capture, "let (rows, selected) = read.count(range, window);\n            contributors = contributors.combine(selected);",
             ("let (rows, selected) = read.count(range, window);\n            contributors = selected;",)),
            ("a complete count crosses every ordinary section frontier in its signed fold",
             "if !complete && examined == SECTION_PAGE_WORK {", ("if examined == SECTION_PAGE_WORK {", "if false {")),
            (capture, "count, contributors,", ("count, contributors: Default::default(),",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_an_indexed_family_depends_on_its_admitted_membership_group(self):
        read = "an indexed family reads its membership section under the same read scope and binds it to the data footprint"
        commits = "indexed membership changes join the complete data commit and supersede synthetic new family members"
        routing = "a witness groups the registry rows of its memberships by table and reads them under the reader's scope"
        interval = "membership observes only its ordered interval and nets signed coverage inside its fixed valid window"
        for law, original, mutants in (
            (read, "footprint.derived = Some(memberships.into_iter().fold(data, DerivedFootprint::with_membership));",
             ("footprint.derived = Some(data);",
              "footprint.derived = Some(memberships.into_iter().take(1).fold(data, DerivedFootprint::with_membership));")),
            (read, "keys.insert(key);\n        }\n        Some(admitted_versions(captured, defined, keys, None, budget).await?)", ("keys.insert(key);\n        }\n        Some(BTreeSet::new())",)),
            (read, "let visible = read.with_admitted_versions(admitted.as_ref());", ("let visible = read.with_admitted_versions(None);",)),
            (read, "dependency.members_at(&visible, cut.system_time)", ("dependency.members_at(&visible, Timestamp::MAX)",)),
            (interval, "ordered_keys(read, &self.range, ScanDirection::Forward, temporal)", ("ordered_keys(read, &self.range, ScanDirection::Forward, None)",)),
            (interval, "key >= self.range.1.as_slice()", ("false",)),
            (interval, "0..column", ("0..0",)),
            (interval, "ordered_member(key, self.member_column, &self.family)", ("ordered_member(key, 0, &self.family)",)),
            (interval, "rtdb_index::derive::entry_row(key, self.arity)", ("self.member(key)",)),
            (read, "dependency.registry_keys_at(&read, cut.system_time)", ("dependency.members_at(&read, cut.system_time)",)),
            (interval, "Some(window) => entry.temporal_bounds().map_or(0, |(slice, _)| slice.within(window)),",
             ("Some(window) => entry.temporal_bounds().map_or(0, |(slice, _)| slice.width()),",)),
            (interval, "width * entry.signed_summary().rows", ("width * entry.summary.rows",)),
            (commits, "commits.entry(position).or_default().extend(writes);", ("let _ = (position, writes);",)),
            (commits, "touches(&witness.footprint().parts_at(&place), asked)", ("false",)),
            (commits, "for (table, memberships) in registries {", ("for (table, memberships) in registries.into_iter().take(1) {",)),
            (commits, "causes.extend(ended);", ("let _ = ended;",)),
            (routing, "registries.entry(&membership.section.table).or_default().push(membership);",
             ("registries.insert(&membership.section.table, vec![membership]);",)),
            (routing, "let access = scope.for_table(visibility.is_some());\n    let label = visibility.map(|visibility| visibility.column.as_str());\n    let histories",
             ("let access = scope.for_table(false);\n    let label = visibility.map(|visibility| visibility.column.as_str());\n    let histories",)),
            ("one complete commit is compared against each selector independently", "membership.changed(entries)", ("Effect::Stable",)),
            ("a typed read deduplicates all selector results before judging its one answer",
             "let mut members = BTreeSet::new();\n    for place in predicate.exact_destinations() {",
             ("let mut members = Vec::new();\n    for place in predicate.exact_destinations() {",
              "let mut members = BTreeSet::new();\n    for place in std::iter::empty::<&Vec<u8>>() {",)),
            ("a typed read deduplicates all selector results before judging its one answer",
             "members.extend(places);\n        dependencies.push(dependency);",
             ("members = places;\n        dependencies.push(dependency);", "members.extend(places);")),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_membership_interval_sets_enforce_order_and_bind_each_family(self):
        law = "membership interval sets reject reversed and overlapping key ranges and keep each family"
        for original, mutants in (
            ("previous > lower", ("previous < lower", "false")),
            ("if lo >= hi { return Err(invalid(", ("if lo > hi { return Err(invalid(",)),
            ("(!intervals.is_empty()).then_some(Self(intervals))", ("Some(Self(intervals))",)),
            ("intervals.iter().map(move |interval| (interval.family.as_slice(), MembershipOperand",
             ("intervals.iter().take(1).map(move |interval| (interval.family.as_slice(), MembershipOperand",
              "intervals.iter().map(move |interval| (b\"other\".as_slice(), MembershipOperand")),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_unsigned_and_positioned_membership_witnesses_keep_the_same_selection(self):
        for law, original, mutants in (
            ("row-backed membership answers retain admitted destinations alongside every registry interval",
             "DerivedFootprint::rows(places, expiry)", ("DerivedFootprint::place_selection()",)),
            ("row-backed membership answers retain admitted destinations alongside every registry interval",
             "places.extend(members.iter().cloned());", ("",)),
            ("row-backed membership answers retain admitted destinations alongside every registry interval",
             "membership.as_ref().is_none_or(|(places, _)| places.contains(&row.place))", ("true",)),
            ("positioned membership events read captured data destinations, never the registry place or an empty whole table",
             "Some(places) => selected.at(places),", ("Some(_) => Some(selected),",)),
            ("found places become a selection only when there is one, because a selection that names none takes every place",
             "families: BTreeSet::new(), valid: self.valid, filter: self.row_filter()", ("families: self.families.clone(), valid: self.valid, filter: self.row_filter()",)),
            ("found places become a selection only when there is one, because a selection that names none takes every place",
             "(!places.is_empty()).then(|| Self {", ("Some(places).map(|places| Self {",)),
            ("positioned witnesses drain the observation before invalidation ends their row stream",
             "invalidated.drains_rows = Some(witness.interest.rows().is_some());", ("invalidated.drains_rows = Some(false);",)),
            ("positioned witnesses drain the observation before invalidation ends their row stream",
             "delivered.insert((observed, id), invalidated);", ("delivered.insert((id, observed), invalidated);",)),
            ("positioned witnesses drain the observation before invalidation ends their row stream",
             "                            witness.interest.drained(position, after_event.is_some(), observed)", ("                            position >= observed",)),
            ("positioned witnesses drain the observation before invalidation ends their row stream",
             "if !interests.witness_invalidated(id) { continue; }", ("let _ = interests.witness_invalidated(id);",)),
            ("partial positioned cursors still owe rows at the invalidating commit",
             "scan::told_through(position, partial, observed)", ("scan::told_through(position, false, observed)",)),
            ("embedded positioned pages judge the witness and drain its selected rows at the observed cut",
             "interest.drained(cursor.version().0, cursor.ordinal().is_some(), at.0)", ("cursor.version() >= at",)),
            ("embedded positioned pages judge the witness and drain its selected rows at the observed cut",
             "interest.rows(), interest.evidence.selection().valid, scope", ("interest.rows(), ValidSelect::All, scope",)),
            ("positioned pages without row interests preserve the cursor and read progress at the witness head",
             "adapter_changes_progress(head, request.after, request.after_event.is_some()",
             ("adapter_changes_progress(head, request.after, false",)),
            ("positioned pages judge a witnessed interest independently of its row receipt",
             "if request.interests.has_witnesses() {",
             ("if request.after_event.is_none() && request.interests.has_witnesses() {",)),
            ("positioned pages judge a witnessed interest independently of its row receipt",
             "self.opened.poll_changes(request, head.as_ref()).await",
             ("self.opened.poll_changes(request, None).await",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_kept_counts_join_their_own_admitted_commit(self):
        selected = "a selected kept count joins its own commit once inside the valid window"
        ordered = "the live ordered judge combines retained kept counts under the same place authority"
        for law, original, mutants in (
            (selected, "entry.time >= valid_until || !keys.contains_candidate(&key)", ("false",)),
            (selected, "!observed.insert((place.clone(), entry.time, entry.at))", ("false",)),
            (selected, "kept_at(section, &place, at, entry.at)", ("kept_at(section, &place, Timestamp::MAX)",)),
            (ordered, "total.as_ref().is_some_and(|total| total.carries_at(place))", ("true",)),
            (ordered, "if !carries_at(place) { return None; }", ("",)),
            (ordered, "meta.kept_count_at(section, place, (time, version))", ("None",)),
            (ordered, "kept_commits.insert(position, kept);", ("drop(kept);",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_the_parts_of_a_witness_are_merged_and_bounded_by_the_cut(self):
        shell = "derived-read-footprint"
        merged = "every owner's commits are merged by version and judged by the one matcher (SHARD-v2 ix-guard)"
        at_cut = "an owner's part above the pinned cut cannot invalidate it"
        coalesced = "the commits of one version across owners are one commit"
        self.check_rejected_replacements(
            shell, merged,
            "first_recheck(witness, Use::Live, merged)",
            ("first_recheck(witness, Use::Live, BTreeMap::new())",),
        )
        self.check_rejected_replacements(
            shell, merged, "for part in parts {",
            ("for part in parts.into_iter().take(1) {",),
        )
        self.check_rejected_replacements(
            shell, at_cut,
            "let needed = |at: &u64| witness_line::is_judged(*at, first_change, through.0);",
            ("let needed = |at: &u64| witness_line::is_judged(*at, first_change, u64::MAX);",
             "let needed = |at: &u64| witness_line::is_judged(*at, None, through.0);"),
        )
        self.check_rejected_replacements(
            shell, at_cut, "witness_line::first_change(&changes, through.0);", ("witness_line::first_change(&changes, u64::MAX);",),
        )
        self.check_rejected_replacements(
            shell, "a part's stale definition, erase or restore invalidates at any version",
            "conflict: conflict.map(|at| at.0), change", ("conflict: None, change",),
        )
        caused = "a live invalidation names the earliest commit that caused it, and the judged cut only for the clock"
        for original, mutants in (
            ("let change = recheck.or(first_change);", ("let change = recheck;", "let change = first_change;")),
            (".or(first_change), false, None))", (", false, None))",)),
            ("let lapsed = change.is_none() && clock.advance(now, &mut matcher) == Matched::Recheck;", ("let lapsed = false;",)),
        ):
            self.check_rejected_replacements(shell, caused, original, mutants)
        for original, mutant in (
            ("change_feed_step::witness_due(due, wall.as_micros())", "false"),
            ("clock.wake_at(premise, interests.witness_recheck(id))", "clock.wake_at(premise, None)"),
            ("change_feed_step::translated_wake(wall.as_micros(), premise.0, lower.0)", "premise.0"),
            ("wall.as_micros(), premise.0, prior, Some(UNWITNESSED_RECHECK_MICROS),", "wall.as_micros(), premise.0, prior, None,"),
        ):
            self.check_rejected_replacements(shell, "the keeper lower bound calibrates only a witnessed wake", original, (mutant,))
        self.check_rejected_replacements(
            shell, "a hosted invalidation is stamped with the cut of its causing commit, not the judged head",
            "adapter_witness_cause(head, at)", ("adapter_witness_cause(head, head.cut().basis.version())",),
        )
        self.check_rejected_replacements(
            shell, "a hosted invalidation is stamped with the cut of its causing commit, not the judged head",
            "position: Some(cause.basis.position()),", ("position: Some(head.cut().basis.position()),",),
        )
        self.check_rejected_replacements(
            shell, "a witness minted above the pinned cut is invalid there",
            "if parts.is_empty() || witness.cut().basis.position() > through.0 {",
            ("if witness.cut().basis.position() < through.0 {", "if false {"),
        )
        self.check_rejected_replacements(
            shell, coalesced,
            "let slot = merged.entry(position).or_default();",
            ("let slot = &mut (BTreeMap::new(), false);",),
        )
        self.check_rejected_replacements(
            shell, coalesced, "slot.0.entry(key).or_default().extend(entries);",
            ("slot.0.insert(key, entries);",),
        )
        self.check_rejected_replacements(
            shell, coalesced, "slot.1 |= new_member;", ("slot.1 = new_member;",),
        )

    def test_ordered_membership_guards_use_the_complete_predecessor(self):
        shell = "derived-read-footprint"
        law = "the ordered guard judges every admitted owner with the unchanged matcher"
        self.check_rejected_replacements(
            shell, law, "first_recheck(witness, Use::Unchanged, commits)",
            ("first_recheck(witness, Use::Live, commits)", "first_recheck(witness, Use::Unchanged, BTreeMap::new())"),
        )
        self.check_rejected_replacements(
            shell, law, "let WitnessPart { commits, first_change, conflict, .. } = merge_witness_parts(parts, through);",
            ("let WitnessPart { commits, first_change, conflict, .. } = merge_witness_parts(parts, Version(u64::MAX));",),
        )

    def test_a_witness_is_refused_where_the_database_is_placed(self):
        shell = "derived-read-footprint"
        self.check_rejected_replacements(
            shell, "an unsharded witness is still refused where the database is placed",
            "|| rtdb_fold_persisted::index::require_read_owner(view.head, head.basis).is_err()",
            ("|| false",),
        )

    def test_live_witness_registration_and_matching_use_admitted_evidence(self):
        self.check_rejected_replacements(
            "derived-read-footprint", "live registration redeems the seal under its own authority before admitting its read",
            "let witness = attachment.read_tokens().open_witness(",
            ("let witness = unchecked_open(",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "live registration redeems the seal under its own authority before admitting its read",
            "sealed, head.incarnation(), &admission.scope,",
            ("sealed, 0, &admission.scope,",),
        )
        for law, original, mutants in (
            ("a placed answer seals only eligible committed place-set evidence (R43, R66)",
             "read.local_sections, speculative.is_some(), indexed_members, exact_destinations, placed_summary,",
             ("true, false, indexed_members, exact_destinations, placed_summary,",
              "read.local_sections, false, indexed_members, exact_destinations, placed_summary,",
              "read.local_sections, speculative.is_some(), false, false, false,",
              "read.local_sections, speculative.is_some(), indexed_members, false, placed_summary,",
              "read.local_sections, speculative.is_some(), indexed_members, exact_destinations, false,")),
            ("a placed answer seals only eligible committed place-set evidence (R43, R66)",
             "(uses_text, answer.def.valid_time(), matches!(selection.valid, ValidSelect::At(_)))",
             ("(false, false, true)",)),
            ("Home applies watched witness changes from the earlier of the witness and row cursors (R43)",
             "FeedWait::begin(observed, witnessed, through, watch.control_progress());",
             ("FeedWait::begin(observed, None, through, watch.control_progress());",)),
            ("Home applies watched witness changes from the earlier of the witness and row cursors (R43)",
             "watch.touched(fold, after, through) || self.applied_router_touches(&watch, fold, after, through).await",
             ("watch.touched(fold, observed, through)",)),
            ("witness progress is the judged version and advances separately from the row cursor (R43)",
             "witness_position = witness_position.max(observed);", ("witness_position = position;",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)
        self.check_rejected_replacements(
            "derived-read-footprint", "the live evaluator consumes the same ordered evidence with the live matcher",
            "witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None)",
            ("witness_part_at(view, &definitions(view)?, witness, scope, Use::Unchanged, None)", "Ok(None)"),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the live evaluator consumes the same ordered evidence with the live matcher",
            "judge_witness_parts(witness, vec![part], head.cut().frontier(head.applied_version()), now)",
            ("judge_witness_parts(witness, Vec::new(), head.cut().frontier(head.applied_version()), now)",
             "judge_witness_parts(witness, vec![part], head.cut().basis.version(), now)"),
        )

    def test_a_live_summary_compares_the_net_clock_and_commit(self):
        fixed = "a fixed-window clock nets expirations at a commit with the signed writes before comparing"
        merged = "all owners' summary expirations and commits reach the same live clock fold"
        moving = "a moving valid instant schedules both signed ends on the frame clock"
        ends = "a row leaves a live total at the earlier of its two ends, and never after the commit that ends it"
        seed = "moving totals seed only visible slices and retained kept counts at their captured cut"
        for law, original, mutants in (
            (ends, "clock_at_valid_boundary(start, valid_at, slice.from)", ("None",)),
            (ends, "clock_at_valid_boundary(start, valid_at, slice.to)", ("None",)),
            (moving, "if let Some(at) = stay.until {", ("if let Some(at) = None {",)),
            (seed, "filter(|event| !event_after(event, at))", ("filter(|_| true)", "filter(|event| event.system_from <= at.system_time)")),
            (seed, "if access.admits(label.and_then(|column| row.visibility_label(column))) {", ("{",)),
            (seed, "places.iter().filter(|place| carries_at(place))",
             ("places.iter()",)),
            (seed, "meta.kept_count_timeline(section, place, (at.system_time, at.basis.position()))", ("meta.kept_count_timeline(section, place, view.cut.system_time)",)),
            (ends, "until <= time || never_enters", ("until < time || never_enters",)),
            (fixed, "inverse.sign = match entry.sign { Sign::Plus => Sign::Minus, Sign::Minus => Sign::Plus };", ("inverse.sign = entry.sign;",)),
            (fixed, "self.due(time, entries);", ("0;",)),
            (merged, "summary_slices.extend(part.summary_slices);", ("drop(part.summary_slices);",)),
            (merged, "(new_member || clock.commit(time, writes, kept_commits.remove(&position).unwrap_or_default(), &mut matcher) == Matched::Recheck)",
             ("(new_member)", "(clock.commit(time, writes, kept_commits.remove(&position).unwrap_or_default(), &mut matcher) == Matched::Recheck)")),
            (merged, "clock.advance(now, &mut matcher) == Matched::Recheck", ("false",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_text_statistics_epoch_keeps_the_erase_and_frequency_boundaries(self):
        self.check_rejected_replacements(
            "text-statistics-epoch", "the corpus delta counts each posting once under its sign and place",
            "*delta.corpus.frequencies.entry(term).or_default() += sign;",
            ("*delta.corpus.frequencies.entry(term).or_default() += sign * i128::from(entry.summary.length);",
             "*delta.corpus.frequencies.entry(term).or_default() += 1;"),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "transaction staging and replay fold statistics and signed sections together",
            "let index = crate::index_settlement::settle_write(&write, cut.basis.position(), histories, base, &mut meta, text_erase, publication, expiries)?;",
            ("let index = IndexDelta::new();",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "the authenticated root validates the epoch checkpoint at its own cut",
            "text_epochs.validate(cut.basis.version())?;",
            ("text_epochs.validate(Version(u64::MAX))?;", ""),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "epoch scoring consumes the published place statistics under whole-corpus admission",
            "captured.text_statistics(&key, place, &terms, access, live_at, remaining)",
            ("captured.text_statistics(&key, place, &terms, RowAccess::All, live_at, remaining)",
             "captured.text_statistics(&key, place, &terms, access, cut.system_time, remaining)"),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "whole-corpus admission spends the same budget at every place",
            "let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };\n        budget.spend(&local.epochs)?;",
            (
                "let Some(local) = select(place, access, 64)? else { return Ok(None); };\n        budget.spend(&local.epochs)?;",
                "let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };",
                "let Some(local) = select(place, access, budget.remaining())? else { continue; };\n        budget.spend(&local.epochs)?;",
            ),
        )
        epoch = "the same guard and live matcher include authenticated epoch advances"
        for mode, commits in (("Unchanged", "commits"), ("Live", "merged")):
            recheck = f"first_recheck(witness, Use::{mode}, {commits})"
            self.check_rejected_replacements(
                "text-statistics-epoch", epoch, f"{recheck}.or(first_change)", (recheck,),
            )
        self.check_rejected_replacements(
            "text-statistics-epoch", epoch,
            "if !meta.admits_text_statistics(&section.table, erasures)\n            || (erasures.has_inherited_unit_masks()",
            ("if (erasures.has_inherited_unit_masks()", "if meta.admits_text_statistics(&section.table, erasures)\n            || (erasures.has_inherited_unit_masks()"),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", epoch, "let change = recheck.or(first_change);",
            ("let change = recheck;",),
        )

        self.check_rejected_replacements(
            "fold-subfolds", "restore adds its cap and rewinds versioned subfolds",
            "text_epochs.rewind(rtdb_value::coord::Version(position))?;",
            ("",),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "replacement statistics are rebuilt under complete staged and exact-version erase masks",
            "erasures.erase_version(table, *iid, *version, (cut.system_time, cut.basis.position()));",
            ("",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "an erase with complete source evidence never clears or rebuilds its typed place",
            "if corrected.is_some_and(|evidence| evidence.covers_place(table, &place)) { continue; }",
            ("", "if corrected.is_some() { continue; }"),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "replacement statistics are rebuilt under complete staged and exact-version erase masks",
            "meta.clear_text_place_epochs(table, &place);",
            ("",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "an unapplied ancestor mask refuses the old text statistics",
            "if !head.meta.admits_text_statistics(&key.table, erasures) {",
            ("if false {",),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "the authenticated root validates the epoch checkpoint at its own cut",
            'None => return Err(invalid("The admitted text statistics snapshot is absent")),',
            ("None => TextEpochs::default(),",),
        )

    def test_text_statistics_axis_publication_and_exact_postings(self):
        for law, original, mutants in (
            ("a SQL validity transition applies the signed difference under ordinary drift",
             "previous.apply(cut, delta.corpus, floor)?",
             ("CorpusEpochs::from_corpus(cut, delta.corpus)?",)),
            ("a SQL validity transition applies the signed difference under ordinary drift",
             "documents: live.map_or(0, |live| live.documents),", ("documents: 0,",)),
            ("each scoring denominator independently checks its own drift and zero boundary",
             "advance_count(&mut next.length, cut, counts.length);",
             ("advance_count(&mut next.length, cut, counts.documents);", "")),
            ("only frequent terms publish and each changed term checks its own drift and threshold",
             "advance_frequency(axis, cut, live);", ("", "axis.publish(cut, Some(live));")),
            ("only frequent terms publish and each changed term checks its own drift and threshold",
             "match (axis.latest(), live >= FREQUENT_TERM_THRESHOLD) {",
             ("match (axis.latest(), live != 0) {",)),
            ("replay validates cut ordering and the drift of every live and published frequency axis",
             "self.terms.keys().chain(live.terms.keys()).all(term_admitted)",
             ("live.terms.keys().all(term_admitted)",)),
            ("a witness observes changes only to the frequent terms it read and its scoring denominators",
             "earliest = earliest.into_iter().chain(axis.first_after(since)).min();", ("",)),
            ("a witness observes changes only to the frequent terms it read and its scoring denominators",
             "for (term, at) in &selected.terms {", ("for (term, at) in &BTreeMap::new() {",)),
            ("a witness rejects a correction to the original value of any named axis",
             "if axis_values(n, l, values) != selected.values {", ("if false {",)),
            ("a witness rejects a correction to the original value of any named axis",
             "let values = axis_values(n, l, selected_terms.iter().map(|(term, (_, df))| (*term, *df)));",
             ("let values = axis_values(n, l, []);",)),
            ("signed changes keep the owner clock with the live sample and each publication",
             "self.values.insert(cut.at, Sampled { clock: cut.clock, value });",
             ("self.values.insert(cut.at, Sampled { clock: None, value });",)),
            ("signed changes keep the owner clock with the live sample and each publication",
             "live.clock = cut.clock;", ("", "live.clock = None;")),
            ("restore copies the original clock with each retained axis value",
             "if result.latest() != sample.value { result.values.insert(at, sample); }",
             ("if result.latest() != sample.value { result.values.insert(at, Sampled { clock: None, ..sample }); }",)),
            ("restore clips the sample tree at its retained cap",
             "result.values.keep(Version(0)..=cap);", ("",)),
            ("erasure applies the signed live transition after the bounded sample subtractions",
             "next.apply(at, cut.system_time.0, live, floor)",
             ("Ok(next)", "next.apply(at, cut.system_time.0, BTreeMap::new(), floor)")),
            ("sample subtraction checks the subtree minimum and retires newly rare samples",
             "if amount > minimum { return Err(invalid()); }", ("",)),
            ("sample subtraction checks the subtree minimum and retires newly rare samples",
             "samples.contains(&node.last) { return Self::less(node, amount); }",
             ("samples.contains(&node.last) { return Ok(Arc::clone(node)); }",)),
            ("sample subtraction checks the subtree minimum and retires newly rare samples",
             "Sampled { value, ..*sample }", ("*sample",)),
            ("sample tree serialization and lookup preserve each effective value at its original clock",
             "visit(self.first, Sampled { clock: sample.clock, value: sample.value.subtract(removed) });",
             ("visit(self.first, *sample);", "visit(self.first, Sampled { clock: None, value: sample.value.subtract(removed) });")),
            ("erase evidence is bound to the applying timed cut and its named place checkpoints",
             "if cut != self.head() { return Err(invalid()); }",
             ("", "if cut.basis != self.head().basis { return Err(invalid()); }")),
            ("erase evidence is bound to the applying timed cut and its named place checkpoints",
             "let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;\n                    let epochs = previous.apply_source_erasure",
             ("let previous = self.text_epochs(&key, b\"\").ok_or_else(invalid)?;\n                    let epochs = previous.apply_source_erasure",
              "let previous = self.text_epochs(&SectionKey { generation: 0, ..key.clone() }, &place).ok_or_else(invalid)?;\n"
              "                    let epochs = previous.apply_source_erasure")),
            ("the source directory points only to places that retain this exact row identity",
             "set.is_some_and(|epochs| epochs.source_versions(iid.0).next().is_some())", ("true",)),
            ("erase resolves native text sources from declared locality or the exact row identity directory",
             "base.meta.text_locations_of(table, iid).map(|(_, place)| place.to_vec()).collect()",
             ("BTreeSet::new()",)),
            ("an inherited erase corrects only retained source versions covered by its ledger suffix",
             "*through = (*through).max(Some(mark));", ("*through = Some(mark);",)),
            ("an inherited erase retires the prefix its ledger covers and the versions it names exactly, among those a place holds",
             "head.ledger_erase_slot(boundary, source).is_some()", ("boundary.time >= source.time",)),
            ("an inherited erase retires the prefix its ledger covers and the versions it names exactly, among those a place holds",
             "held.iter().copied().filter(|version| {", ("self.exact.iter().copied().filter(|version| {",)),
            ("source-backed replay verifies the numeric evidence before installing retired sources",
             "if &expected != corrections { return Err(invalid()); }",
             ("", "if false { return Err(invalid()); }")),
            ("source-backed replay verifies the numeric evidence before installing retired sources",
             "let mut next = self.fold_erasure(cut, corrections, floor)?;\n        next.sources = Some(sources);",
             ("let next = self.fold_erasure(cut, corrections, floor)?;",)),
            ("source-backed replay verifies the numeric evidence before installing retired sources",
             "let mut next = self.fold_erasure(cut, corrections, floor)?;\n        next.sources = Some(sources);\n        next.drop_emptied_labels(labels);",
             ("let mut next = self.fold_erasure(cut, corrections, floor)?;\n        next.sources = Some(sources);",)),
            ("a place under which every counted row version is erased is not held",
             "if set.is_emptied() && !place.is_empty() { return self.remove(&key, &place); }", ("",)),
            ("a named place that counts nothing after an erase is not held, whatever versions its record still names",
             "if epochs.counts_nothing() && !place.is_empty() {", ("if epochs.is_emptied() && !place.is_empty() {",)),
            ("a named place that has counted nothing for the readable window leaves by the clock of the commit",
             "self.head().system_time.before_at_the_earliest(window)", ("Timestamp(i64::MIN)",)),
            ("a restore brings back no named place that counted nothing at the restored cut",
             ".filter(|epochs| key.1.is_empty() || !epochs.sources_count_nothing())", ("",)),
            ("each commit drops the resting places last, in its writer and in every replay",
             "meta.retire_resting_text();", ("",)),
            ("erase corrects each original source interval and subtracts remaining live contribution once",
             "Some((next, _)) => next.previous().ok_or_else(invalid)?,",
             ("Some(_) => last,",)),
            ("erase corrects each original source interval and subtracts remaining live contribution once",
             "delta.subtract(live.edits());", ("",)),
            ("ordered numeric erase evidence rejects malformed intervals and noncanonical partition bytes",
             "step::valid_sample(sample.count, sample.from.0, sample.through.0, version)",
             ("sample.count != 0", "sample.count > 0 && sample.from <= sample.through",
              "step::valid_sample(sample.count, sample.from.0, sample.from.0, version)")),
            ("ordered numeric erase evidence rejects malformed intervals and noncanonical partition bytes",
             "step::valid_cut(version, cut.system_time.0)", ("version > 0",)),
            ("ordered numeric erase evidence rejects malformed intervals and noncanonical partition bytes",
             "step::valid_place(Some(labels.len()), sources.contains_key(place))", ("true",)),
            ("ordered numeric erase evidence rejects malformed intervals and noncanonical partition bytes",
             "step::valid_term(term.len())", ("true",)),
            ("every source is named and coverage records exactly the named table and place",
             "step::valid_place(places.get(place).map(BTreeMap::len), true)", ("true",)),
            ("every source is named and coverage records exactly the named table and place",
             "covered.entry(key.table.clone()).or_default().insert(place.clone());",
             ("covered.entry(key.table.clone()).or_default().insert(Vec::new());",)),
            ("ordered numeric erase evidence rejects malformed intervals and noncanonical partition bytes",
             "let places = ordered_codec::decode(&frame.partitions, invalid)?;",
             ("let places = bincode::deserialize(&frame.partitions).map_err(|_| invalid())?;",)),
            ("text statistics use fixed width integers and reject trailing bytes",
             ".with_fixint_encoding().reject_trailing_bytes()",
             (".with_varint_encoding().reject_trailing_bytes()", ".with_fixint_encoding().allow_trailing_bytes()")),
            ("the text statistics writer uses the reader codec and returns the section refusal",
             "codec().serialize(value).map_err(|_| invalid())",
             ("bincode::serialize(value).map_err(|_| invalid())", "Ok(codec().serialize(value).unwrap_or_default())")),
            ("text erase writes canonical partitions and reserves empty bytes for absent transitions",
             "if !self.has_sources() { Vec::new() }", ("if self.has_sources() { Vec::new() }",)),
            ("text writes admit only the canonical projection and SQL encodings",
             "ordered_codec::decode(&frame.projections, invalid)?", ("bincode::deserialize(&frame.projections).map_err(|_| invalid())?",)),
            ("text writes admit only the canonical projection and SQL encodings",
             "if !step::accepts_sql(stated.len(), sql.len())", ("if false",)),
            ("text writes admit only the canonical projection and SQL encodings",
             "ordered_codec::encode(&self.sql, invalid)?", ("Vec::new()",)),
            ("a text statistics section is accepted only as the encoding of the value it decodes to",
             "if !rtdb_value::canonical::is_encoding(bytes, &encode(&value, invalid)?) {",
             ("if false {",)),
            ("text write replay checks both the timed cut and its own admitted schema",
             "updates.cut() == receipt.timed_cut()",
             ("true",)),
            ("text write replay checks both the timed cut and its own admitted schema",
             "family == TextWriteUpdates::NAME && id == TextWriteUpdates::ID",
             ("family == TextWriteUpdates::NAME", "id == TextWriteUpdates::ID")),
            ("text erase replay checks the section admission and the erase cut before folding",
             "evidence.cut() == receipt.timed_cut()",
             ("true",)),
            ("text erase replay checks the section admission and the erase cut before folding",
             "id == TextEraseCorrections::ID",
             ("true",)),
            ("text erase replay checks the section admission and the erase cut before folding",
             "family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID",
             ("id == TextEraseCorrections::ID",
              "family == TextEraseCorrections::NAME && (id == TextEraseCorrections::ID || !evidence.has_sources())")),
            ("transaction evidence owns the complete typed text statistics transition of its named place",
             "if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }",
             ("", "if text_erase.is_some() { continue; }")),
            ("transaction evidence owns the complete SQL text statistics transition of its named place",
             "if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }",
             ("", "if text_erase.is_some() { continue; }")),
            ("the authenticated checkpoint persists the sampled axis values across reopen",
             "let bytes = &snapshot.partitions_with_source_histories;",
             ("let bytes = &snapshot.partitions_with_axes;", "let bytes = &snapshot.partitions_with_sample_clocks;")),
            ("source provenance and its label corpus apply the same signed transition",
             "history.apply(at, &changes)?;",
             ("", "history.apply(at, &SourceDeltas::new())?;")),
            ("the ordered writer carries typed source transitions and replay consumes that evidence",
             "RecordTextWrites::Author if !authored.is_empty() || !sql.is_empty() => Some(TextWriteUpdates::new(cut, authored, sql)?),",
             ("RecordTextWrites::Author if !authored.is_empty() => Some(TextWriteUpdates::new(cut, authored, sql)?),",
              "RecordTextWrites::Author if !authored.is_empty() || !sql.is_empty() => None,")),
            ("the ordered writer carries typed source transitions and replay consumes that evidence",
             "RecordTextWrites::Carried(Some(updates)) => TextPublication::Replay(updates),",
             ("RecordTextWrites::Carried(Some(updates)) => TextPublication::Derived,",)),
            ("ordered text source transitions publish at the maintained projection without masked before-images",
             "if let Some(recorded) = replay && recorded.len() != consumed.len() {",
             ("if false {",)),
            ("ordered text source transitions publish at the maintained projection without masked before-images",
             "publish_text_edit(meta, &name, place, visibility_column, edit.clone())?;",
             ("publish_text_edit(meta, &target.key.clone(), place, visibility_column, edit.clone())?;",)),
            ("the ordered writer authors numeric source evidence and validates the replayed retirement selection",
             "planned.get(place).is_none_or(|expected| expected.retired != edit.retired)",
             ("false",)),
            ("the ordered writer authors numeric source evidence and validates the replayed retirement selection",
             "if text_erase.is_some_and(TextEraseCorrections::has_sources) {",
             ("if foldable.as_ref().is_some_and(TextEraseCorrections::has_sources) {",)),
            ("the ordered writer authors numeric source evidence and validates the replayed retirement selection",
             "before.prepare_text_erase(cut, retiring)",
             ("Ok(TextEraseCorrections::new(cut, BTreeMap::new())?)",)),
            ("same-cut writes at a corrected place join the source evidence before publication",
             "crate::index_derive::join_erase(&mut text_publication, &target.key, &place, changes);", ("",)),
            ("the erase of the same decision gets the changes of the place that it corrects, for both engines",
             "edit.changes = changes;", ("",)),
            ("rare and mixed document frequencies include exactly the admitted posting contributions",
             "if mode.admits(label) { df += 1; }", ("df += 1;",)),
            ("SQL reads rare document frequencies from admitted postings at the pinned place",
             "if mode.admits(label) { *count += 1; }", ("*count += 1;",)),
        ):
            self.check_rejected_replacements("text-statistics-epoch", law, original, mutants)

    def test_text_statistics_epoch_visibility_cannot_be_widened(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "a restricted corpus selects only readable label digests",
            "epochs.select(at, clock.0, allowed, &terms, limit)",
            ("epochs.select(at, clock.0, None, &terms, limit)",),
        )
        self.check_rejected_replacements(
            shell, "unreadable partitions neither contribute statistics nor invalidate a restricted epoch selection",
            "if !selected.all || selected.versions.contains_key(label) { return None; }",
            ("if selected.versions.contains_key(label) { return None; }",),
        )
        self.check_rejected_replacements(
            shell, "only touched partitions publish from a complete signed label delta",
            "let previous = self.images.partitions.get(&label);",
            ("let previous = self.images.partitions.get(&None);",),
        )
        self.check_rejected_replacements(
            shell, "each sign uses the visibility of the version that produced it",
            "partitions.entry(*label).or_default().push(entry);",
            ("partitions.entry(None).or_default().push(entry);",),
        )
        self.check_rejected_replacements(
            shell, "typed statistics admit each signed contribution under its exact source version and keyed label",
            "places.entry(place).or_default().insert(version, (*label, delta));",
            ("places.entry(place).or_default().insert(version, (None, delta));", ""),
        )

    def test_text_statistics_epoch_respects_deadlines_and_sweeps(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "due unswept documents in an admitted partition require exact statistics",
            ".is_some_and(|expiry| expiry <= now))",
            (".is_some_and(|expiry| expiry < now))",),
        )
        self.check_rejected_replacements(
            shell, "only touched partitions publish from a complete signed label delta",
            "previous.apply(cut, delta.corpus, floor)",
            ("previous.start(cut, delta.corpus)", "previous.apply(cut, CorpusDelta::default(), floor)"),
        )
        self.check_rejected_replacements(
            shell, "a signed change shares unaffected label and deadline state",
            "partitions: OrdMap<TextLabel, Arc<CorpusEpochs>>,",
            ("partitions: BTreeMap<TextLabel, Arc<CorpusEpochs>>,",),
        )
        self.check_rejected_replacements(
            shell, "a signed change shares unaffected label and deadline state",
            "live: Option<OrdMap<i64, i128>>,",
            ("live: Option<BTreeMap<i64, i128>>,",),
        )
        self.check_rejected_replacements(
            shell, "deadline pruning keeps the last baseline at or below the floor",
            ".filter(|at| *at < baseline)",
            (".filter(|at| *at <= baseline)",),
        )

    def test_text_statistics_epoch_uses_current_slices_and_maintained_generations(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "non-temporal corpus changes fold only the slices current at the cut",
            "if time < slice.from || time >= slice.to { continue; }",
            ("", "if time <= slice.from || time > slice.to { continue; }"),
        )
        self.check_rejected_replacements(
            shell, "a non-temporal text read selects physical slices at the pinned cut",
            "else { ValidSelect::At(cut.system_time.0) };",
            ("else { ValidSelect::All };",),
        )
        self.check_rejected_replacements(
            shell, "staged text projections publish from the maintained generation at apply and replay",
            "let mut indexes: Vec<_> = index_targets(defined, generation, time).collect();",
            ("let mut indexes: Vec<_> = active_targets(defined, generation, time).collect();",
             "let mut indexes: Vec<_> = index_targets(defined, generation, i64::MIN).collect();"),
        )
        self.check_rejected_replacements(
            shell, "the text witness observes signed slices current at the applying commit",
            "if current_text { slice.from <= entry.time && entry.time < slice.to }",
            ("if current_text { true }",),
        )

    def test_erased_totals_cannot_keep_covered_keys_measures_or_identity(self):
        self.check_rejected_replacements(
            "kept-total-erasure", "definition admission checks the kept projection before staging or declaring it",
            "if crate::index_projection::reads_erased_field(def, &uncovered_fields) { return Err(Refusal::ErasedAggregateField); }",
            ("", "let _ = crate::index_projection::reads_erased_field(def, &uncovered_fields);"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "definition admission checks the kept projection before staging or declaring it",
            "if !lease.valid_at(identity.time.0) { return Err(invalid()); }",
            ("if false { return Err(invalid()); }",),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "definition admission checks the kept projection before staging or declaring it",
            "let target = def.evolution(&committed.def).map_err(|_| incompatible())?;",
            ("let target = def.clone();",),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "typed kept totals use only the immutable uncovered inputs",
            "let erased = ErasedColumns::Except(uncovered);",
            ("", "let erased = ErasedColumns::Columns(uncovered);"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "typed kept totals use only the immutable uncovered inputs",
            "erased.covers_declaration(*keeps_erased, *on_expire == OnExpire::Fold, group_by, sums)",
            ("erased.covers_declaration(*keeps_erased, false, group_by, sums)",
             "erased.covers_declaration(*keeps_erased, *on_expire == OnExpire::Fold, sums, sums)"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "typed kept totals use only the immutable uncovered inputs",
            "sums.iter().all(|name| def.column(name).is_some_and(|c| matches!(c.ty, ColumnType::Int64 | ColumnType::Decimal { .. })))",
            ("true",),
        )
        for law, original, replacement in (
            ("a live erase authors its group from the exact unexpired predecessor and committed coverage",
             "index_projection::counts_erased(projection, deadline, self.cut.system_time.0)", "index_projection::keeps_on_erase(projection)"),
            ("a live erase authors its group from the exact unexpired predecessor and committed coverage",
             "mark.ordinal == version.ordinal", "true"),
            ("a live erase authors its group from the exact unexpired predecessor and committed coverage",
             "let group = index_projection::kept_group(&defined, &projection, &image.project(added))?;", "let group = None;"),
            ("a grouped live carry requires its exact event in the record",
             "family::typed::kept_group_of(group, &source.place)", "family::typed::kept_group_of(group, b\"anywhere\")"),
            ("grouped live carries settle only unexpired predecessor events and preserve their valid admission boundaries",
             "event.ending(at.system_time.0) != Ending::Erase || carry.expiry_folded()", "carry.expiry_folded()"),
            ("grouped live carries settle only unexpired predecessor events and preserve their valid admission boundaries",
             "checkpoint::folds(*live_erase, at.0.0, floor.0)", "checkpoint::folds(false, at.0.0, floor.0)"),
        ):
            self.check_rejected_replacements("kept-total-erasure", law, original, (replacement,))
        self.check_rejected_replacements(
            "kept-total-erasure", "replaying a typed erase carries only the logical place into the kept total",
            "let (place, _) = rtdb_value::place::split_key(key).ok_or_else(crate::errors::invalid_record)?;",
            ("let place = key.as_slice();",),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "replaying a typed erase carries only the logical place into the kept total",
            "meta = meta.keep_total_count(table, place, projection, 1, floor)?;",
            ("", "meta = meta.keep_total_count(table, key, projection, 1, floor)?;",
             "meta = meta.keep_total_count(table, place, projection, 2, floor)?;"),
        )
        kept_reads = "if erased.covers_projection(&projection.partitions, group_by, &projection.filters, &projection.sums) {"
        self.check_rejected_replacements(
            "kept-total-erasure", "kept totals exclude every field covered by erasable units, including keys",
            kept_reads,
            tuple(kept_reads.replace(field, "&[]") for field in (
                "&projection.partitions", "group_by", "&projection.filters", "&projection.sums",
            )),
        )
        self.check_forbidden_replacements(
            "kept-total-erasure", "a carry never reads the erased row identity",
            "let mut group = ordered_place(row.place());",
            ("let mut group = ordered_place(row.id());", "let mut group = row.version().iid.to_vec();"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "the purge seal binds every kept total identity",
            "put_bytes(&mut hash, &total.projection);", ("let _ = &total.projection;",),
        )

    def test_terminal_row_deadline_retirement_preserves_only_the_frozen_fired_index(self):
        retire = "annex.row_deadlines = RowDeadlineRoots { slots: None, fired: roots.fired };"
        self.check_rejected_replacements(
            "row-deadline-head", "the seal clears active slots, freezes pending slots and removes the append reservation",
            retire, (retire.replace("slots: None", "slots: roots.slots"), retire.replace("fired: roots.fired", "fired: None")),
        )

    def test_publishing_a_row_due_cannot_clear_the_pending_slot(self):
        self.check_rejected_replacements(
            "row-deadline-head", "firing replaces the armed slot with the same event still pending",
            "*slot = Slot::FiredPending(fired);", ('self.0.remove(role);',),
        )

    def test_lineage_attachment_mutants(self):
        for law, original, mutant in (
            ("LW the exact descendant witness precedes ordered closure and attachment",
             "(PointWrite::Attach, Some(descendant)) => emitted.push(", "(PointWrite::Nothing, Some(descendant)) => emitted.push("),
            ("LW adoption removes the corresponding subject record only when it creates a binding",
             "if ends_attachment { emitted.push(binding.end_attachment()); }",
             ""),
            ("LW replay requires the exact recorded anchor-owner verdict",
             "if recorded != expected { return Err(invalid_record()); }", "if false { return Err(invalid_record()); }"),
            ("LW embedded shares exact probe admission before recording evidence",
             "check_probe_batch(bindings, &results).map_err(|_| Refusal::EvidenceUnavailable)?;", ""),
            ("LW embedded proves linked membership and checks labels before reading the exact retained point",
             "!visibility.admits_write_label(&binding.place)", "false"),
            ("LW hosted family pages scan bindings and lineage attachments under the same exclusive keyset",
             "let tables = [binding::table(), binding::attachment_table()];",
             "let tables = [binding::table()];"),
            ("LW hosted family pages scan bindings and lineage attachments under the same exclusive keyset",
             "(position.part, position.after.clone())", "(position.part, None)"),
            ("LW hosted family pages scan bindings and lineage attachments under the same exclusive keyset",
             "page.finish(ceiling, index as u32, part, readable[1], custody_edep)",
             "page.finish(ceiling, index as u32, part, false, custody_edep)"),
            ("LW a subject part preserves the candidate suffix and advances to attachments only at exhaustion",
             "Some(MemberSubjectPosition { table, part, after: Some(after) })",
             "Some(MemberSubjectPosition { table, part, after: None })"),
            ("LW a subject part preserves the candidate suffix and advances to attachments only at exhaustion",
             "Some(MemberSubjectPosition { table: 1, ..Default::default() })",
             "None"),
            ("LW a subject part preserves the candidate suffix and advances to attachments only at exhaustion",
             "page.next.or_else(|| Some(SubjectCandidatePosition { suffix: Vec::new(), place }))", "page.next"),
            ("LW the hosted scan resumes candidates or advances past the exhausted place",
             "owner.incarnation_at(cut.basis.position()), after, rows,",
             "owner.incarnation_at(cut.basis.position()), None, rows,"),
            ("LW the hosted scan resumes candidates or advances past the exhausted place",
             "let length = position.suffix.len();", "let length = 0;"),
            ("LW the hosted scan resumes candidates or advances past the exhausted place",
             "next_binding_place(&source, &query.predicate, boundary, &mut budget)",
             "next_binding_place(&source, &query.predicate, None, &mut budget)"),
            ("LW both named places and family ranges exclude the exhausted boundary",
             "place.as_slice() > after", "place.as_slice() >= after"),
            ("LW both named places and family ranges exclude the exhausted boundary",
             "after.map(|after| successor(&ordered_place(after)))",
             "after.map(ordered_place)"),
        ):
            self.check_rejected_replacements("unit-lineage-attach", law, original, (mutant,))

    def test_prepared_execution_carries_bound_settings_and_claims_into_the_context(self):
        shell = "prepared-execution"
        self.check_rejected_replacements(
            shell, "prepared rows bind and resolve settings before the execution context starts",
            "reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&arguments)));",
            ("let _ = reads;",),
        )
        self.check_rejected_replacements(
            shell, "prepared Arrow execution starts with bound settings and records the claim before a fast projection",
            "let settings = arrow_execution_settings(&read, query.settings(), &arguments)?;",
            ("let settings = StatementSettings::default();",),
        )
        self.check_rejected_replacements(
            shell, "prepared Arrow execution starts with bound settings and records the claim before a fast projection",
            "reads.record(query.transaction_claim_footprint_arrow(&context, &arguments, 0, types)?);",
            ("let _ = reads;",),
        )

    def test_sql_preparations_are_carried_by_the_idle_session_image(self):
        shell = "sql-preparation-handoff"
        reservation = "the reservation covers the supplied SQL image and every search path capacity"
        for law, original, replacement in (
            ("cloning keeps the original SQL, schema order and timezone together",
             "copy_image(&self.source, &self.search_path, &self.timezone)", "copy_image(&self.source, &[], &self.timezone)"),
            ("cloning keeps the original SQL, schema order and timezone together",
             "Self { source, search_path, timezone }", "Self { source: timezone, search_path, timezone: source }"),
            ("image equality compares the three fields of each operand",
             "(&other.source, &other.search_path, &other.timezone)", "(&other.source, &other.search_path, &self.timezone)"),
            ("image equality compares the three fields of each operand",
             "(&other.source, &other.search_path, &other.timezone)", "(&other.source, &self.search_path, &other.timezone)"),
            (reservation, "image.source.capacity()", "image.source.len()"),
            (reservation, "image.timezone.capacity()", "0"),
            (reservation, "image.search_path.iter().try_fold(bytes,", "image.search_path.iter().try_fold(0,"),
            (reservation, "with_schema(bytes, schema.capacity())", "with_schema(bytes, schema.len())"),
            (reservation, "memory.reserve(bytes)?", "memory.reserve(0)?"),
            (reservation, "Some(body) => OnceLock::from(body)", "Some(body) => OnceLock::new()"),
            ("a successful rebind can fill the retained definition only once", "self.bound.set(body)", "Some(body)"),
            ("the idle session captures and restores its own SQL preparations",
             "self.sql_preparations = preparations;", "drop(preparations);"),
            ("SQL EXECUTE and its description resolve the definition from the session",
             "let inner = self.statement_for_sql(&name).await?",
             "let inner = self.statements.get(&name).map(|entry| Arc::clone(&entry.prepared))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame(self):
        shell = "aligned-switch"
        for law, original, replacement in (
            ("a replay folds a frame's witness into its fold metadata",
             "held.transactions.fold_control(|meta| Ok(meta.witnessed(safe_lo)))",
             "Ok(())"),
            ("a replay folds a frame's witness into its fold metadata",
             "fold_fact(&mut held.witnessed, held.transactions.head().meta.witnessed_lo(), folded)",
             "fold_fact(&mut held.witnessed, None, folded)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_owner_binding_refuses_closed_and_reuses_live_incarnation(self):
        closed = "BindingState::Closed => Err(BindingRefusal::Closed)"
        live = "if unit.same(proposed) {\n                Ok(BindingDecision::Existing(unit))"
        conflict = "Err(BindingRefusal::Conflict { current: unit })"
        vacant = "BindingIntent::Propose(unit) => Ok(BindingDecision::Create(unit)),"
        for law, original, mutant in (
            ("a binding never attaches a closed or nonmatching incarnation", closed,
             "BindingState::Closed => Ok(BindingDecision::Create(proposed))"),
            ("a binding never attaches a closed or nonmatching incarnation", live, live.replace("unit.same(proposed)", "true")),
            ("a binding never attaches a closed or nonmatching incarnation", conflict,
             "Ok(BindingDecision::Existing(unit))"),
            ("a binding retry uses the live incumbent and creation requires vacancy", live,
             live.replace("Existing(unit)", "Create(unit)")),
            ("a binding retry uses the live incumbent and creation requires vacancy", vacant,
             "BindingIntent::Propose(unit) | BindingIntent::Existing(unit) => Ok(BindingDecision::Create(unit)),"),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_a_pass_leaves_the_postings_until_every_member_resolved(self):
        for law, original, mutants in (
            ("a pass asks which members have not resolved an erase before it plans, and covers nothing while one has not",
             "leaves_postings: !awaited.is_empty(),", ("leaves_postings: false,",)),
            ("a pass asks which members have not resolved an erase before it plans, and covers nothing while one has not",
             "} else if !awaited.is_empty() {", ("} else if false {",)),
            ("a pass that waits for a member visits no unit posting",
             "if self.leaves_postings { tables.retain(", ("if false { tables.retain(",)),
            ("a pass that takes the postings asks for the members again right before it writes",
             "wait.require_nobody().await?;", ("",)),
            ("the write gate counts every fresh waiter and refuses unresolved members",
             "super::taken_step::clear_to_write(members.len())", ("super::taken_step::clear_to_write(0)",)),
            ("the image and posting reviews use the same issuer obligation",
             "step::owes_no_resolution(entry.units.len(), !entry.resolves.is_empty())",
             ("step::owes_no_resolution(0, !entry.resolves.is_empty())",)),
            ("the wait includes the issuer and every resolution and part",
             "(!owes_no_resolution(entry)).then_some((issuer, position))", ("None",)),
            ("the wait includes the issuer and every resolution and part",
             ".chain(entry.part_of)", ("",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "Some(left)\n        } else {\n            None", ("Some(left)\n        } else {\n            Some(0)",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => ResolutionReading::Retired,",
             ("Err(_) => ResolutionReading::Retired,",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "ResolutionReading::Current(read?.shown(&image))", ("ResolutionReading::Current(true)",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "let mut left = self.erases.len();", ("let mut left = 1;",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "resolution_left(left, reading) else { return Ok(false) }", ("resolution_left(left, reading) else { continue }",)),
            ("only a retired ledger entry can bypass missing resolution evidence",
             "Ok(all_shown(remaining))", ("Ok(true)",)),
            ("the postings wait for every living member below the issuer, as its newest root shows it",
             "needs_evidence(ended, unposted, member.owing)", ("needs_evidence(ended, unposted, false)",)),
            ("the postings wait for every living member below the issuer, as its newest root shows it",
             "self.shown(member).await?;\n            standing", ("true;\n            standing",)),
        ):
            self.check_rejected_replacements("erased-units", law, original, mutants)

    def test_a_guard_counts_the_erases_that_the_ledger_tells(self):
        law = "a guard counts each erase of a selected row at the commit that the ledger tells"
        for original, mutants in (
            ("LedgerTarget::Exact(versions) => versions.iter().any(|version| admits(*version)),",
             ("LedgerTarget::Exact(_) => false,", "LedgerTarget::Exact(_) => true,")),
            # An erased row at a place that the guard does not name tells nothing.
            ("addresses.admits(key, &valid)", ("true",)),
            ("LedgerTarget::Whole { .. } => anywhere(),", ("LedgerTarget::Whole { .. } => true,",)),
            # An erase without an entry beside an older entry of the row.
            ("entered.chain(whole).chain(exact).collect()",
             ("if named.is_empty() { whole.into_iter().chain(exact).collect() } else { entered.collect() }",)),
            ("Ok(at) => changes.redacted = changes.redacted.into_iter().chain(at.map(Version)).min(),", ("Ok(_) => {}",)),
        ):
            self.check_rejected_replacements("erased-units", law, original, mutants)

    def test_a_writer_resolves_before_its_first_write(self):
        self.check_rejected_replacements("erased-units",
            "a writer has resolved every family erase that it knows of before it is granted its first write",
            "            self.database.erasure_work().require_family_resolved()?;\n", ("",))

    def test_a_resolution_finds_the_members_own_postings(self):
        for law, original, mutants in (
            ("a resolution lets an ancestor's erase of a posting hide no posting",
             "or_default(), rows, self.found_postings.contains(table));", ("or_default(), rows, false);",
              "or_default(), rows, self.found_postings.contains(table) || rtdb_typed::seek::expiry_table(table).is_some());")),
            ("a resolution lets an ancestor's erase of a posting hide no posting",
             "filter(|table| posts_units(table))", ("filter(|_| false)",)),
            ("a resolution reads the unit postings under its own masks",
             "for_family_resolution_reads(rtdb_typed::seek::is_units)", ("for_family_resolution_reads(|_| false)",)),
        ):
            self.check_rejected_replacements("erased-units", law, original, mutants)

    def test_ordered_binding_opens_only_the_admitted_minting_address(self):
        for law, original, mutant in (
            ("placement opens a binding address under its exact write grant",
             "verb: WriterVerb::Place { binds_unit }",
             "verb: WriterVerb::Place { binds_unit: false }"),
            ("the binding mint address write exception is limited to the exact admitted key",
             "&& visibility.admits_write_label(place)", "&& true"),
            ("the binding mint address write exception is limited to the exact admitted key",
             "*table == rtdb_typed::erase::binding::table()\n        &&", "true\n        &&"),
            ("opening the minting cell reads only the captured catalog",
             "let cell = head.place_row(table, key)",
             "let binding = self.read_unit_binding(key).await?;\\n        let cell = head.place_row(table, key)"),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_binding_preserves_the_sealed_proposal_through_replay(self):
        shell = "erased-units"
        self.check_rejected_replacements(
            shell, "canonical requests carry the sealed proposal bytes",
            "proposed_unit: Some(binding.intent.unit().bytes()),", ("proposed_unit: None,",),
        )
        self.check_rejected_replacements(
            shell, "replay binds a put's carrier to exactly the selected sealed proposals and its other units, and an add's to every unit it binds",
            "Some(exact) => applied.units == *exact,", ("Some(_) => !applied.units.is_empty(),",),
        )

    def test_selected_binding_is_atomic_at_its_owner(self):
        for law, original, mutant in (
            ("binding write authority is checked before observing the point",
             ".any(|binding| !judged.writes_label(Some(&binding.place)))", ".any(|_| false)"),
            ("a selected carrier attaches its resolved unit and may create its live binding in the same arm",
             "if let Mutation::PutBound { bindings, .. } = op && !defer_bindings {",
             "if let Mutation::PutBound { bindings, .. } = op {"),
            ("a selected carrier attaches its resolved unit and may create its live binding in the same arm",
             "bind_carrier(&overlay, table, bindings, &mut issued_bindings, &closing, &mut row, &mut emitted, &mut binding_verdicts, mutation, identity.position)?;",
             "let _ = bindings;"),
            ("a bound put neither creates twice in its overlay nor attaches a unit the same arm closes",
             "evidence.decide(intent, issued.get(&key).copied())",
             "evidence.decide(binding.intent, None)"),
            ("a bound put neither creates twice in its overlay nor attaches a unit the same arm closes",
             "issued.insert(key, unit);", "let _ = key;"),
            ("a bound put neither creates twice in its overlay nor attaches a unit the same arm closes",
             "if closing.contains(&bytes) { return Err(closed()); }", ""),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_no_request_names_an_entry_of_a_receipt(self):
        for law, original, mutant in (
            ("the entries that only a receipt carries have one prefix, and a unit that starts with it is one of them",
             "unit.starts_with(RECEIPT_DEPENDENCY)", "unit == RECEIPT_DEPENDENCY"),
            ("every reserved entry of a receipt starts with that prefix",
             "{ [DOMAIN, &[kind]].concat() }", "{ vec![kind] }"),
            ("no typed operation names an entry of a receipt as a unit",
             "table && supplied_units(op).into_iter().flatten().all(|unit| may_name(used, unit_name(unit)))", "table"),
            ("no counter of a condition is created under an entry of a receipt",
             "|| !add.units_on_create.iter().all(|unit| may_name(UnitUse::Attach, unit_name(unit)))", ""),
            ("an untyped put names no erasure unit, since no index would hold it",
             "UntypedPut::Unit => return Err(untyped_row_keeps_units()),", "UntypedPut::Unit => {}"),
            ("an untyped put names no erasure unit, since no index would hold it",
             "let unit = rows.iter().any(names_a_unit);", "let unit = false;"),
            ("an untyped put names no erasure unit, since no index would hold it",
             "author_step::untyped_put(unit, binary)", "author_step::untyped_put(unit, false)"),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_r97_unit_anchor_and_admission(self):
        self.check_rejected_replacements(
            "erased-units",
            "R97 reads the raw big-endian prefix from a unit id and rejects missing bytes",
            "let prefix = unit.first_chunk::<8>().ok_or_else(unit_id_too_short)?;\n    Ok(u64::from_be_bytes(*prefix))",
            (
                "let prefix = unit.last_chunk::<8>().ok_or_else(unit_id_too_short)?;\n    Ok(u64::from_be_bytes(*prefix))",
                "let prefix = unit.first_chunk::<8>().unwrap_or(&[0; 8]);\n    Ok(u64::from_be_bytes(*prefix))",
                "let prefix = unit.first_chunk::<8>().ok_or_else(unit_id_too_short)?;\n    Ok(u64::from_le_bytes(*prefix))",
            ),
        )
        self.check_rejected_replacements(
            "erased-units",
            "R97 admission checks attachments and erase selectors in both arms and counter creations in the condition",
            "validate_unit_ids(self.all_ops(), self.selected_adds(Branch::Primary))",
            ("validate_unit_ids(&self.ops, &[])",),
        )
        for law, original, mutant in (
            ("R97 binds the raw prefix to the complete closure digest of the same unit",
             "Self::from_parts(unit_prefix_number(unit)?, UnitDigest::of(unit)))", "Self::from_parts(unit_prefix_number(unit)?, UnitDigest::of(&unit[..8])))"),
            ("R97 retained registration uses stored attachments and skips held postings",
             "if event.header().op != EventOp::Put || is_held_units(table) {", "if event.header().op != EventOp::Put {"),
            ("R97 retained registration uses stored attachments and skips held postings",
             "let cell = read_put_column(event, UNITS, memory)?;", "let cell = read_put_column(event, \"image\", memory)?;"),
            ("R97 retained registration uses stored attachments and skips held postings",
             "UnitAnchorKey::of).ok_or_else(unlisted_units)?", "UnitAnchorKey::of).unwrap_or_default()"),
        ):
            self.check_rejected_replacements("erased-units", law, original, (mutant,))

    def test_binding_premise_is_positive_and_invalidated_by_closure(self):
        shell = "erased-units"

    def test_home_binding_at_the_selected_carrier(self):
        for law, original, mutant in (
            ("UB8 a missing Home binding reads the exact reference and carrier at the same predecessor",
             "predecessor.read_unit_binding(&binding, &carrier, &binding_locator, assigned.ok_or_else(invalid_record)?)?",
             "predecessor.read_unit_binding(&binding, &request.key, &binding_locator, assigned.ok_or_else(invalid_record)?)?"),
            ("UB8 a conflict names the exact reference at its carrier-local index",
             "binding_ref_index,\n                binding_ref: binding.clone(),",
             "binding_ref_index: 0,\n                binding_ref: binding.clone(),"),
            ("UB8 a conflict names the exact reference at its carrier-local index",
             "current,\n                binding_ref_index,\n                binding_ref: binding.clone(),",
             "current,\n                binding_ref_index,\n                binding_ref: bindings[0].clone(),"),
            ("UB8 a closure names the exact reference at its carrier-local index",
             "binding_ref_index,\n            binding_ref: binding.clone(),",
             "binding_ref_index: 0,\n            binding_ref: bindings[0].clone(),"),
        ):
            self.check_rejected_replacements("binding-cross-owner", law, original, (mutant,))

    def test_blind_binding_freeze_stays_internal(self):
        shell = "erased-units"
        for law, original, mutant in (
            ("both binding intents take the internal park while the anchor is frozen",
             "Self::Freezing => Err(BindingRefusal::Park),", "Self::Freezing => Err(BindingRefusal::Closed),"),
            ("a frozen incumbent parks before a different proposal can disclose it",
             "BindingState::Freezing => BindingEvidence::Freezing,",
             "BindingState::Freezing => BindingEvidence::Live { point, unit: rtdb_typed::erase::binding::BoundUnit::new_dated(point.cell, 0, [0; 10]).unwrap() },"),
            ("a frozen incumbent parks before a different proposal can disclose it",
             "BindingState::Freezing => BindingEvidence::Freezing,",
             "BindingState::Freezing => BindingEvidence::Vacant { point },"),
            ("a frozen incumbent parks before a different proposal can disclose it",
             "matches!(state, BindingState::Vacant | BindingState::Live(_))",
             "matches!(state, BindingState::Vacant | BindingState::Live(_) | BindingState::Freezing)"),
            ("The candidate cannot install a closed proposal",
             "binding_unit_state(self.view, proposed), current, BindingEvidence::Closed",
             "binding_unit_state(self.view, proposed), current, current"),
            ("a selected binding park does not produce an ordered refusal",
             "Err(Refusal::BindingParked) => return Err(crate::errors::binding_replan()),",
             "Err(Refusal::BindingParked) => return Err(unit_erasing()),"),
            ("a parked Submit uses the typed caller deadline",
             "binding_caller_end(request.adapter_submit().and_then(|(_, submit)| submit.within), grant)",
             "binding_caller_end(None, grant)"),
            ("a parked Publish uses the typed caller deadline",
             "super::binding_caller_end(within, admission.grant)", "super::binding_caller_end(None, admission.grant)"),
            ("a parked binding uses the earliest caller deadline and never extends its park",
             "tighter_limit(within.and_then(|within| within.before()), grant.map(|grant| grant.expiry))",
             "within.and_then(|within| within.before())"),
            ("a parked binding uses the earliest caller deadline and never extends its park",
             "previous_end.map_or(end, |previous| previous.min(end))", "end"),
            ("a parked binding times out with ordinary incomplete Busy",
             "if now >= end { return Err(expired); }", "if false { return Err(expired); }"),
            ("a parked binding times out with ordinary incomplete Busy",
             'Anomaly::from_code(crate::errors::INCOMPLETE, "The ordered predecessor is incomplete")',
             'Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASING, "The unit is frozen")'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_write_carrying_an_erased_unit_is_refused_on_every_path(self):
        shell = "erased-units"
        for law, original, replacement in (
            ("fresh reads take the committed mask directly at every owner and resolve nothing before they serve (SHARD-v2 R52)",
             "self.database.erasure_work().refresh_ledgers_now().await\n    }",
             "self.database.erasure_work().refresh_ledgers().await\n    }"),
            ("the erased-unit check refuses Erased naming the first closed unit and passes a port failure through",
             "|unit| ledger.is_erased(unit)).map_err(", "|unit| ledger.is_erased(unit).map(|_| false)).map_err("),
            ("the erased-unit check refuses Erased naming the first closed unit and passes a port failure through",
             "|unit| ledger.is_erased(unit)).map_err(", "|unit| Ok::<_, Anomaly>(ledger.is_erased(unit).unwrap_or(false))).map_err("),
            ("a unit marker lives in the reserved xt schema",
             'TableRef::new("xt", "erased_units")', 'TableRef::new("public", "erased_units")'),
            ("the unit digest hashes the unit under its dedicated domain",
             '    digest.update(b"rtdb.erased-unit.v1\\0");\n', ""),
            ("no transaction writes the xt schema, so only an erase by unit closes a unit",
             "engine: TableRef::engine_schema(schema) || ", "engine: "),
            ("xt is a schema of the engine", ' || schema == "xt"', ""),
            ("every row a decision puts is checked against the units closed at its head before it is written",
             "// No write lands a row carrying a unit an erase ordered at or before this decision closed.\n                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));\n                    rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;\n", "// No write lands a row carrying a unit an erase ordered at or before this decision closed.\n                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));\n"),
            ("every row a decision puts is checked against the units closed at its head before it is written",
             "// No write lands a row carrying a unit an erase ordered at or before this decision closed.\n                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));\n                    rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;\n",
             "// No write lands a row carrying a unit an erase ordered at or before this decision closed.\n                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));\n                    let _ = rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice));\n"),
            ("a fork-family member closes a unit its chain's erase ledgers name, whenever it was forked or restored (R5b)",
             "self.view.head.snapshot().closes_one([digest]);", "self.view.head.snapshot().closes_one([[0; 32]]);"),
            ("A published marker or a same-arm closure refuses the unit",
             "any(|version| version.cells.is_some());\n        super::adapter_resolve::is_closed(in_family, marked)", "any(|version| version.cells.is_some());\n        super::adapter_resolve::is_closed(in_family, false)"),
            ("an erase ledger entry names each unit its erase closed by digest alone (R5b)",
             "inflight_micros, units, resolves, erase_ordinals,\n        kept_totals,",
             "inflight_micros, units: Vec::new(), resolves, erase_ordinals,\n        kept_totals,"),
            ("a family member's read of its chain's ledgers closes every unit their entries name (R5b)",
             "entry.read_into(&mut ledger.masks, *db, position, &subjects)?;", "let _ = (&entry, &subjects);"),
            ("a remask past a moved ancestor's mark closes the units its new entries name (R5b)",
             "entry.read_into(&mut delta, db, position, &subjects)?;", "let _ = (&entry, &subjects);"),
            ("an entry read masks its versions, closes its units, and owes or resolves its family erase (R5c)",
             "erased.close_units(self.units.iter().copied(), deadline);\n        erased.close_generations(&self.purged_generations);",
             "erased.close_generations(&self.purged_generations);"),
            ("a descendant's lineage erasures hold every closure of each ledger it merges (R5b)",
             "        join(&mut self.closed, closed, sooner);\n", ""),
            ("a descendant's lineage erasures hold every closure of each ledger it merges (R5b)",
             "join(&mut self.due, due, sooner);", "let _ = due;"),
            ("a left entry records its own issuer table position and time",
             "left.record_entry(position, t_e);", "left.record_entry(0, t_e);"),
            ("each merged issuer and table keeps the first reading or joins both",
             "entry.insert(left.clone());", "entry.insert(LeftOut::default());"),
            ("each merged issuer and table keeps the first reading or joins both",
             "entry.get_mut().join_entries(left)", "*entry.get_mut() = left.clone()"),
            ("row masks join by latest posting widest boundary and earliest exact admission",
             "join(&mut self.versions, versions, admitted_before);", "let _ = versions;"),
            ("a unit is closed exactly when an erase of the chain named its digest (R5b)",
             "pub fn closes_in_memory(&self, unit: &[u8; 32]) -> bool { self.closed.contains_key(unit) }",
             "self.closed.is_empty() && unit.is_empty()"),
            ("an erase by unit owes the ledger entry naming the units its markers close, even with no version reached (R5b)",
             "    let owed = ErasedRows::with_units(owed, at, t_e, units);\n", ""),
            ("a record putting a unit's marker records an erase, so its entry has a legal deadline (R5b)",
             "                if *table == crate::erased_units::marker_table() {\n                    meta = meta.record_erase(erase_by()?)?;\n                }\n", ""),
            ("the owed ledger entry carries the units the erase closed (R5b)",
             "places: owed.places(), units: owed.units(),", "places: owed.places(), units: &[],"),
            ("a family member reads every other chain ledger's masking mark afresh before it decides a write (R5b)",
             "        self.refresh_ledgers_now().await?;\n        self.resolve_family_erasures().await\n    }",
             "        self.refresh_ledgers().await?;\n        self.resolve_family_erasures().await\n    }"),
            ("local member resolution uses ordered apply and marks the result (R56 K12)",
             "while let Some(erase) = self.database.erasure_reader.require_reading()?.erasures().unresolved().into_iter().next() {",
             "for erase in self.database.erasure_reader.require_reading()?.erasures().unresolved() {"),
            ("local member resolution uses ordered apply and marks the result (R56 K12)",
             "            self.database.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await?;\n", ""),
            ("local member resolution uses ordered apply and marks the result (R56 K12)",
             "FamilyResolution::new(member, erase.clone(), part)", "FamilyResolution::new(erase.issuer, erase.clone(), part)"),
            ("a serial write decision holds the family closure before it reads (R5b)",
             "let closure = self.database.erasure_work().hold_family_closure_keeping(request.held_copies()).await;\n        self.database.require_fresh_premises(premises)?;\n        closure?;",
             "self.database.require_fresh_premises(premises)?;"),
            ("a serial write decision holds the family closure before it reads (R5b)",
             "closure?;\n        let mut admission", "let _ = closure;\n        let mut admission"),
            ("a grouped decision holds the family closure before any of its writes (R5b)",
             "let family_mask_read = closure.as_ref().map_err(Clone::clone)?;",
             "let family_mask_read = &closure.clone().unwrap_or(LedgerMark::empty());"),
            ("a grouped decision holds the family closure before any of its writes (R5b)",
             "let closure = match self.database.erasure_work().hold_family_closure().await {\n            Ok(()) => self.database.family_hold_mask_read(),\n            Err(error) => Err(error),\n        };",
             "let closure = self.database.family_hold_mask_read();"),
            ("an erase's units travel and rest as digests of the unit, one shape for the marker row, the global record and the ledger",
             "EntityId::Binary(UnitDigest::of(unit).0.to_vec())", "EntityId::Binary(unit.to_vec())"),
            ("a record closes the units whose marker rows it puts into the marker table",
             "(LedgerPart::Closes, Self::Put { .. }) =>", "(LedgerPart::Keeps, Self::Put { .. }) =>"),
            ("an erase by unit closes each of its units in its own decision",
             "                        self.close_unit(&unit)?;\n", "                        let _ = unit;\n"),
            ("a submit's erases close their units before any of its rows are lowered",
             "        batch = batch.other(EngineOp::CloseUnits(closed.clone()));\n", ""),
            ("a typed submit reads the marker of every unit it puts in its first round",
             "    for unit in submit.put_units() {\n        keys.insert(",
             "    for unit in Vec::<Vec<u8>>::new() {\n        keys.insert("),
            ("the typed judge refuses a put carrying a unit its batch or an earlier erase closed, initial writes included",
             "        unerased(view, &closing, &write, mutation).map_err(|cause| {\n            if condition.is_empty() { cause } else { cause.at(SubmitSite::Condition) }\n        })?;\n",
             ""),
            ("the typed judge refuses a put carrying a unit its batch or an earlier erase closed, every emitted write included",
             "            unerased(view, &closing, &write, mutation)?;\n            cancellations.removes(view, ordinal, &write)?;\n            append(&mut overlay, &mut writes, write)?;",
             "            cancellations.removes(view, ordinal, &write)?;\n            append(&mut overlay, &mut writes, write)?;"),
            ("a put whose units meet the batch's own erases is refused whatever the order",
             "|unit| closing.contains(*unit), |unit| view.is_erased(unit)",
             "|_| false, |unit| view.is_erased(unit)"),
            ("the rights and the guards of a write are judged before it is told that a unit has to be looked up",
             "let closed = if_known(erased_unit(view, &unit))?;", "let closed = Some(erased_unit(view, &unit)?);"),
            ("the rights and the guards of a write are judged before it is told that a unit has to be looked up",
             "if_known(self.load_unit_binding(binding, locator, time))?", "Some(self.load_unit_binding(binding, locator, time)?)"),
            ("a removal is judged by the rights to its row before its units are asked for",
             "                // Whoever may not delete the row hears nothing of its units.\n                admit_removal(view, &raised, judged.generations, &closing, units, mutation)?;\n", ""),
            ("no record is appended with a unit in a table that posts none, and a record of the log is not asked", "        units_are_posted(&tx.effects).map_err(refused)?;\n", ""),
            ("no record is appended with a unit in a table that posts none, and a record of the log is not asked",
             "posting::delete_units(units.len(), posts_units(table))", "true"),
            ("no record is appended with a unit in a table that posts none, and a record of the log is not asked",
             "rtdb_value::unit_digest::attached(cells.get(rtdb_typed::model::UNITS), |_| ()).map(|listed| listed.len())", "Some(0)"),
            ("no record is appended with a unit in a table that posts none, and a record of the log is not asked",
             "*table == receipts, posts_units(table)", "true, posts_units(table)"),
            ("no record is appended with a unit in a table that posts none, and a record of the log is not asked",
             "effects.iter().all(is_posted)", "effects.iter().any(is_posted)"),
            ("the marker check uses the exact schema and table bytes",
             "marker_step::is_marker(table.schema.as_bytes(), table.table.as_bytes())", 'marker_step::is_marker(b"xt", table.table.as_bytes())'),
            ("the marker row names the digest of the supplied unit",
             "EntityId::Binary(UnitDigest::of(unit).0.to_vec())", "EntityId::Binary(unit.to_vec())"),
            ("recorded row units come from the supplied attachment cell",
             "marker_step::listed_units(attached(units, <[u8]>::to_vec))", "marker_step::listed_units(None)"),
            ("untyped authoring preserves unreadable attachment evidence",
             "attached(units, |_| ()).map(|listed| listed.len())", "Some(attached(units, |_| ()).unwrap_or_default().len())"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_family_purge_receipt_covers_each_members_work_and_counts_each_log_once(self):
        shell = "erased-units"
        work = "the family receipt includes the evidence of every position it settled from, and the work attributed to the erase (SHARD-v2 R53)"
        logs = "the family receipt settles a log only after every job accounted for its punctures"
        for law, original, replacement in (
            (work, "purge.include(MemberPurge::read(self, at, evidence).await?)?;", "let _ = (at, evidence);"),
            (work, "purge.attribute(receipt.work);", ""),
            (work, "self.progress.patched = work.patched;", "self.progress.patched += work.patched;"),
            (work, "self.progress.keyrings.extend(member.progress.keyrings);", ""),
            (work, "self.progress.audited.extend(member.progress.audited);", ""),
            (work, "self.landings_judged &= member.landings_judged;", "self.landings_judged |= member.landings_judged;"),
            (work, "self.progress.audits.settle_with(&member.progress.audits);", ""),
            (logs, "records.issuer, position, database, &progress).await?",
             "records.issuer, position, records.issuer, &progress).await?"),
            (logs, "member_log::holds(self.facts, self.found)?", "member_log::holds(self.facts, None)?"),
            (logs, "member_log::joined(held.facts, log.facts);", "log.facts;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_own_timed_global_write_ships_at_its_one_record(self):
        shell = "timed-global"
        for law, original, replacement in (
            ("SHARD-v2 §6 and R127 judge an append deadline at its granted instant",
             "let decision_time = if validation { now.max(cut.system_time) } else { cut.system_time };", "let decision_time = now;"),
            ("a write decided at or past its deadline is refused rtdb/window-expired",
             "}).fit(time) == crate::time_window::WindowFit::Late", "}).fit(time) == crate::time_window::WindowFit::Inside"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "Err(error) if error.is_caller_error() => (super::outcome::record_plain_refusal(&error)?, Decided::default()),",
             "Err(error) if error.is_caller_error() => (super::outcome::record_plain_refusal(&error)?, request_effects(request)),"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "request.otherwise.is_empty(),", "true,"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "claim_step::answer_only(validation, session_resolution(request),", "claim_step::answer_only(validation, true,"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "claim.basis.database_id() == view.cut.basis.database_id(), error,", "true, error,"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "error.code == rtdb_fold_persisted::errors::UNKNOWN_BASIS,", "true,"),
            ("a decided transaction's frame holds its transaction's entry alone",
             "        ..Append::undecided(version, at, writer_epoch.epoch, Record::Beacon)\n",
             "        entry,\n        ..Append::undecided(version, at, writer_epoch.epoch, Record::Beacon)\n"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_label_change_subtracts_under_the_old_label_and_adds_under_the_new(self):
        shell = "text-labels"
        for law, original, replacements in (
            ("a text contribution is counted under the label its own source version's stored cells carry (SHARD-v2 R57 §3.1)",
             "    Some((version_of(event), label))\n}", ("    Some((version_of(event), None))\n}",)),
            ("a label change is subtract-then-add: each source version's signed delta targets that version's own label (SHARD-v2 R57 §3.1)",
             "let label = labels.get(&version).ok_or_else(", ("let label = labels.values().next_back().ok_or_else(",)),
            ("a label change is subtract-then-add in the label partitions too: each signed entry targets its own version's label (SHARD-v2 R57 §3.1)",
             "let label = labels.get(&entry.version).ok_or_else(", ("let label = labels.values().next_back().ok_or_else(",)),
            ("a retracted SQL version's label is read from its own stored cells, beside the new versions' (SHARD-v2 R57 §3.1)",
             "let labels = written_rows.values().flatten().chain(&events)", ("let labels = events.iter()",)),
            ("neither the record nor the stored row of a batch spells a label",
             "ended = ended.iter().map(named).collect();", ("",)),
            ("neither the record nor the stored row of a batch spells a label",
             "labels.iter().map(named).chain(", ("labels.iter().cloned().chain(",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_inherited_erase_reflection_preserves_both_version_lines(self):
        for law, original, mutants in (
            ("a newly reflected issuer prefix holds its receiving version and lookup selects the first prefix covering the issuer position",
             "self.applied_lineage_erases.insert((issuer, through), at);",
             ("self.applied_lineage_erases.insert((issuer, through), Version(through));",)),
            ("a newly reflected issuer prefix holds its receiving version and lookup selects the first prefix covering the issuer position",
             ".range((issuer, position)..=(issuer, u64::MAX)).next()",
             (".range((issuer, position)..=(issuer, u64::MAX)).next_back()",)),
            ("reflection compaction keeps each issuer's last earlier prefix and every prefix on the retained line",
             "cut::superseded(prefixes, |(_, at)| *at < floor)",
             ("prefixes.len()", "cut::superseded(prefixes, |(_, at)| *at <= floor)")),
            ("an issuer position is local only on the common prefix across all intervening forks",
             "Ancestor::shared_through(self.ancestors(), issuer)", ("Some(u64::MAX)",)),
            ("an issuer position is local only on the common prefix across all intervening forks",
             "if self.contains_origin(Basis::new(issuer, position)) {\n            return Some(Version(position));",
             ("if true {\n            return Some(Version(position));", "if self.contains_origin(Basis::new(issuer, 0)) {\n            return Some(Version(position));")),
            ("an issuer position is local only on the common prefix across all intervening forks",
             "Ancestor::contains_origin(self.ancestors(), self.head().basis.database_id(), origin.database_id(), origin.position())",
             ("true", "Ancestor::contains_origin(self.ancestors(), origin.database_id(), origin.database_id(), origin.position())")),
        ):
            self.check_rejected_replacements("erased-units", law, original, mutants)

    def test_inherited_text_erasure_resolves_each_issuer_at_the_applying_cut(self):
        for law, original, replacements in (
            ("an inherited erase corrects only retained source versions covered by its ledger suffix",
             "let applying = self.record_lineage_masks(cut.basis.version(), erases);",
             ("let applying = self.clone();",)),
            ("an inherited erase corrects only retained source versions covered by its ledger suffix",
             "let retired = marks.retired(&applying, issuer, &versions);",
             ("let retired = marks.retired(&applying, erases[0].0, &versions);",)),
            ("an inherited erase retires the prefix its ledger covers and the versions it names exactly, among those a place holds",
             "|| (shared.is_some_and(|through| source.version <= through) && self.exact.contains(&source))",
             ("|| self.exact.contains(&source)",)),
        ):
            self.check_rejected_replacements("text-statistics-epoch", law, original, replacements)

    def test_a_generation_activates_only_when_every_owner_s_signed_sections_cover_it(self):
        shell = "section-coverage"
        for law, original, replacements in (
            ("SQL ordered reads use the claimed range and captured temporal bounds",
             "partition.index_clock(), |place| [range(place)]",
             ("partition.index_clock(), |_| [(Vec::new(), Vec::new())]",)),
            ("Shared SQL reads seek signed entries with their captured temporal bounds",
             "read.entries_bitemporal(range, ScanDirection::Forward, bounds, now)",
             ("read.entries_bitemporal(&(Vec::new(), Vec::new()), ScanDirection::Forward, bounds, now)",)),
            ("bitemporal entries net both signs within the half-open system window",
             "let system = Window { from: bounds.system_time.lower().0,",
             ("let system = Window { from: bounds.valid_time.lower().0,",)),
            ("bitemporal entries net both signs within the half-open system window",
             "net = net.with(self.amount(selection, entry), entry.sign == Sign::Plus, entry);",
             ("net = net.with(self.amount(selection, entry), true, entry);",)),
            ("a coverage answer covers only where an owner answered and none misses a section (SHARD-v2 ix-guard)",
             "pub fn complete(&self) -> bool { self.counts().complete() }",
             ("pub fn complete(&self) -> bool { self.missing == 0 }", "pub fn complete(&self) -> bool { self.owners > 0 }")),
            ("coverage counts preserve every field of the admitted observation",
             "rtdb_index::lifecycle::SectionCoverage { held: self.held, missing: self.missing, owners: self.owners }",
             ("rtdb_index::lifecycle::SectionCoverage { held: self.held, missing: 0, owners: 1 }",
              "rtdb_index::lifecycle::SectionCoverage { held: 1, missing: self.missing, owners: self.owners }")),
            ("a speculative overlay that did not derive the projection owes the section (SHARD-v2 ix-guard)",
             "let overlay = u64::from(!snapshot.covers_overlay_sections(key));", ("let overlay = 0u64;",)),
            ("an owner's evidence is the section each file and live segment carries, not a row count (SHARD-v2 ix-guard)",
             "FileSection::Missing => {\n                missing += 1;", ("FileSection::Missing => {",)),
            ("compaction opens each selected run or discards the partial input before repair",
             "else { continue 'keys };\n", ("else { continue };\n",)),
            ("compaction opens each selected run or discards the partial input before repair",
             "if !carry_step::none_lacks(&lacks) { continue; }\n", ("",)),
            ("the runs that a file holds of its sections go to the store until the decision says that they fit",
             "carry_step::run_to_store(&held, limit)", ("carry_step::run_to_store(&held, u64::MAX)",)),
            ("a segment begun above the cut, or ended before the index's generation, owes no section",
             "section_mark::asked(segment.positions().map(|(first, _)| first), segment.mark(key), key.generation, cut)",
             ("section_mark::asked(segment.positions().map(|(_, last)| last), segment.mark(key), key.generation, cut)", "segment.positions().is_some()")),
            ("an unflushed segment of the table covers an index only through its head section (SHARD-v2 ix-guard)",
             "if segment.complete_section(key).is_some() { held += 1 } else { missing += 1 }", ("held += 1",)),
            ("an unflushed segment of the table covers an index only through its head section (SHARD-v2 ix-guard)",
             "self.sections.get(key).filter(|section| section.complete).map(|section| &section.entries)",
             ("self.sections.get(key).map(|section| &section.entries)",)),
            ("repair and coverage enumerate live sources at the same cut with the same completeness check",
             "for segment in self.section_sources_at(key, cut)", ("for segment in self.segments()",)),
            ("repair and coverage examine the same overlays and preserve missing projection evidence",
             "self.index_overlays(key).all(|section| section.is_some())",
             ("self.index_overlays(key).any(|section| section.is_some())", "true")),
            ("a coverage read is answered from the signed sections at the cut, files and live segments",
             "crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())",
             ("crate::index::SectionCoverage { held: 1, missing: 0, owners: 1 }",)),
            ("a write to the table touches its coverage read",
             "if written.iter().any(|write| write.meets_table(table)) {\n                touched.insert(ReadKey::Coverage",
             ("if false {\n                touched.insert(ReadKey::Coverage",)),
            ("an index's activation carries the owners' section coverage into the decision (SHARD-v2 ix-guard)",
             "Ok(((table.clone(), identity), coverage.counts()))",
             ("Ok(((table.clone(), identity), SectionCoverage { held: coverage.held, missing: 0, owners: 1 }))",
              "Ok(((table.clone(), identity), SectionCoverage { held: coverage.held, missing: 0, owners: coverage.owners }))")),
            ("the adapter predecessor returns the guarded coverage for the requested projection (SHARD-v2 ix-guard)",
             "read_pieces::piece(&self.coverage, &(table.clone(), *identity), || self.lacks(Piece::Coverage, table)).copied()",
             ("Ok(SectionCoverage { held: 1, missing: 0, owners: 1 })",)),
            ("an index's activation requires a live stage and complete coverage from the decision basis (SHARD-v2 ix-guard)",
             "if !preparation.allows_activation(coverage) {",
             ("if !live {", "if !live || coverage.held == 0 {", "if !coverage.complete() {")),
            ("typed coverage is complete only with an owner answer and no missing section (SHARD-v2 ix-guard)",
             "activation_step::covered(self.owners, self.missing)",
             ("activation_step::covered(1, self.missing)", "activation_step::covered(self.owners, 0)")),
            ("SQL activation checks complete coverage and a matching lease on populated generations",
             "coverage.get(&target.key).is_none_or(|held| !preparation.allows_activation(held.counts()))",
             ("coverage.get(&target.key).is_none_or(|held| !held.complete())",
              "coverage.get(&target.key).is_some_and(|held| !preparation.allows_activation(held.counts()))",
              "coverage.get(&target.key).is_none_or(|held| !staged && held.held != 0)")),
            ("the shared activation rule checks coverage and the dialect's preparation requirement",
             "activation_step::activates(self, coverage.held, coverage.missing, coverage.owners)",
             ("coverage.complete()", "activation_step::activates(self, 0, coverage.missing, coverage.owners)",
              "activation_step::activates(self, coverage.held, 0, coverage.owners)")),
            ("preparation ends at the exclusive history-time deadline",
             "router_rules::before_deadline(decision_time, expires_at_micros)",
             ("router_rules::before_deadline(decision_time, i64::MAX)",)),
            ("SQL activation matches the exact staged definition at the deciding time",
             "stage.lease.valid_at(time.0) && stage.declaration.same_definition(declaration)",
             ("stage.lease.valid_at(time.0)", "stage.declaration.same_definition(declaration)")),
            ("an explicit SQL preparation checks its lease and installs stage metadata",
             "if held.is_some_and(|prior| prior.lease.owner != lease.owner) {",
             ("if false {",)),
            ("a refused record carries no metadata, and write effects only beside its typed frame",
             "record_shape::is_outcome_kept(refused, !tx.metadata.is_empty(), tx.adapter_frame.is_some(), !tx.effects.is_empty())",
             ("record_shape::is_outcome_kept(refused, false, tx.adapter_frame.is_some(), !tx.effects.is_empty())",
              "record_shape::is_outcome_kept(refused, !tx.metadata.is_empty(), true, !tx.effects.is_empty())")),
            ("a coverage request not held is a miss the next round reads",
             "self.held(ReadKey::Coverage { table: table.clone(), identity, generation })?;",
             ("",)),
            ("the SQL declarations at a cut are those of the table definitions in force at its version (SHARD-v2 ix-cut)",
             "meta.tables_at_version(version).flat_map(", ("meta.tables_at(Timestamp::MAX).flat_map(",)),
            ("typed and SQL declarations are resolved together at the same cut (SHARD-v2 ix-cut)",
             "rtdb_fold_persisted::index::declarations_at(&head.meta, cut.basis.version())", ("rtdb_fold_persisted::index::declarations_at(&head.meta, Timestamp::MAX)",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_forbidden_replacements(
            shell, "no activation judges one head's files alone",
            "let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;",
            ("let _ = rtdb_fold_persisted::index::unsectioned(view.head.snapshot(), &SectionKey { table: table.table_ref(), identity, generation });\n        let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;",))
        self.check_forbidden_replacements(
            shell, "coverage reads no row count",
            "    let (live_held, live_missing) = snapshot.live().section_coverage(key, cut);",
            ("    let (live_held, live_missing) = (snapshot.live().row_count().min(1), 0);",))

    def test_watch_coverage_keeps_the_exact_diagnostic_label_in_its_scope(self):
        shell = "section-coverage"
        self.check_rejected_replacements(
            shell, "Watch admits the same diagnostic label lengths as Prepare",
            "scope.lease_owner.len(), StageLease::MAX_OWNER_BYTES",
            ("if scope.lease_owner.is_empty() { usize::MAX } else { scope.lease_owner.len() }, StageLease::MAX_OWNER_BYTES", "0, StageLease::MAX_OWNER_BYTES",
             "scope.lease_owner.len(), usize::MAX"))
        self.check_rejected_replacements(
            shell, "Watch binds the entire selector to its echoed cursor scope",
            "after.scope.as_ref() == Some(scope), after.revision.len()",
            ("true, after.revision.len()", "after.scope.as_ref() == Some(scope), 32"))
        self.check_rejected_replacements(
            shell, "Watch validates the selector before opening the writer route",
            "if !valid_selector(scope, body.after.as_ref()) {",
            ("if false {",))
        self.check_rejected_replacements(
            shell, "Watch matches the diagnostic label exactly even when it is empty",
            "stage.owner.as_slice() == selected.lease_owner.as_ref()",
            ("(selected.lease_owner.is_empty() || stage.owner.as_slice() == selected.lease_owner.as_ref())",))

    def test_prefetch_bounds_charge_and_batch_basis(self):
        horizon = "every history key prevents a cut-only prefetch"
        count = "the earliest count horizon reaches both the reader and its reuse account"
        coverage = "coverage charges both names and the typed entry before accessing the catalog"
        batch = "a batch probe uses one cut and returns the coordinate of the charged batch"
        for law, original, mutant in (
            ("only admitted bytes enter the total", "prefetch_step::with_more(self.bytes, more)", "more"),
            ("an earlier basis checks its position before loading missing tables",
             "head.check_not_undone(position)?;", ""),
            ("an earlier basis checks its position before loading missing tables",
             "prefetch_step::is_resident(missing.len())", "true"),
            ("repeated row questions share only the same identity",
             "last == iid)) { rows.push((*iid, *since));", "last != iid)) { rows.push((*iid, *since));"),
            (horizon, " | ReadKey::Carriers(_)", ""),
            (horizon, "prefetch_step::history_from(history, set.cut.system_time.0)", "prefetch_step::history_from(false, set.cut.system_time.0)"),
            (count, "prefetch_step::earlier(held.0, asked.0)", "held.0"),
            (count, ".from_valid(valid_from).showing_from(", ".showing_from("),
            (count, "Account::fetched(has_keys, valid_from,", "Account::fetched(has_keys, Timestamp::MIN,"),
            (coverage, "coverage_bytes(entry, table.schema.len(),", "coverage_bytes(entry, 0,"),
            (coverage, "charge.hold(bytes)?;", ""),
            (batch, "prefetch_step::within_cut(pos, cut.basis.position())", "pos"),
            (batch, "reader.batch(head, target,", "reader.batch(head, pos,"),
            (batch, "Ok((position, time))", "Ok((target, time))"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("index-prefetch", law, original, (mutant,))

    def test_seek_duplicate_history_order_and_charge(self):
        law = "a projected seek restores the exact charged histories in reverse probe order"
        for original, mutant in (
            ("restored::restored(iids, order, histories, |a, b| a == b,", "restored::restored(iids, order, histories, |_, _| false,"),
            ("order.iter().rev().zip(restored)", "order.iter().zip(restored)"),
            ("output[place] = history;", "output[0] = history;"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements("index-prefetch", law, original, (mutant,))
        self.check_rejected_replacements(
            "index-prefetch", "a duplicate history charges every event before copying",
            "history.iter().try_for_each(charge)?;", ("history.iter().skip(1).try_for_each(charge)?;",))

    def test_index_activation_reads_coverage_at_the_guarded_basis(self):
        shell = "index-prefetch"
        self.check_rejected_replacements(
            shell, "adapter activation uses guarded section coverage",
            "Ok(((table.clone(), identity), coverage.counts()))",
            ("Ok(((table.clone(), identity), SectionCoverage { held: 1, missing: 0, owners: 1 }))",
             "Ok(((table.clone(), identity), SectionCoverage { held: coverage.held, missing: 0, owners: coverage.owners }))"))
        for original, replacements in (
            ("resident = head.make_resident(&needed).await?;",
             ("resident = head.clone();",)),
            ('if !head.unresident([table]).is_empty() {\n                    return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage',
             ('if false {\n                    return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage',)),
            ("crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())",
             ("crate::index::section_coverage(&reader.snapshot, &section, head.cut().basis.position())",)),
        ):
            self.check_rejected_replacements(
                shell, "section coverage is read at the prefetched decision basis with the catalog resident",
                original, replacements)
        self.check_rejected_replacements(
            shell, "coverage evidence cannot be reused at another decision basis",
            "if self.cut != at {\n            self.coverages.clear();",
            ("if self.cut == at {\n            self.coverages.clear();", "if self.cut != at {\n            let _ = &self.coverages;"))
        self.check_rejected_replacements(
            shell, "coverage evidence cannot be reused at another decision basis",
            "self.settled_deadlines.clear();", ("",))
        self.check_rejected_replacements(
            shell, "coverage evidence cannot be reused at another decision basis",
            "self.merge(fresh)?;", ("",))
        self.check_rejected_replacements(
            shell, "unrecorded index building has a retryable decision kind",
            "Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) =>\n            Outcome::Refused { error: index_building() }",
            ("Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) => Outcome::Then",))
        self.check_rejected_replacements(
            shell, "local coverage includes speculative rows",
            "let overlay = u64::from(!snapshot.covers_overlay_sections(key));",
            ("let overlay = 0;",))

    def test_a_decided_write_applies_only_after_its_index_reads_are_prefetched(self):
        shell = "index-prefetch"
        self.check_forbidden_replacements(
            shell, "no adopted frame applies without its index reads",
            "self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;",
            ("self.transactions.apply(frame_version.0, record)?;",))
        self.check_rejected_replacements(
            shell, "a decided write applies only after its index reads are prefetched",
            "let _funded = self.prefetch_index_reads(buffers, &record).await?;\n        self.apply_staged(position, record)",
            ("self.apply_staged(position, record)",
             "self.prefetch_index_reads(buffers, &record).await?;\n        self.apply_staged(position, record)",
             "let applied = self.apply_staged(position, record);\n        self.prefetch_index_reads(buffers, &record).await?;\n        applied"))

    def test_replay_refuses_no_ordered_record_for_its_size(self):
        self.check_rejected_replacements(
            "index-prefetch", "the reads of an ordered record are counted and refused by no size",
            "Admission::read(&self.memory.replay_overdraft())?",
            ("Admission::read(&self.memory.overdraft())?", "Admission::read(&self.memory)?", "replay_admission()?"))
        self.check_rejected_replacements(
            "index-prefetch", "a replay that finds the turn taken gives up its reads and waits",
            "            drop(admission);\n            admission = Admission::read(&self.memory.replay_overdraft_in_turn().await)?;",
            ("            admission = Admission::read(&self.memory.replay_overdraft_in_turn().await)?;",))
        self.check_rejected_replacements(
            "index-prefetch", "the names of the text indexes are admitted whatever their size",
            "        let mut admission = replay_admission()?;",
            ("        let mut admission = read_admission(64 << 20)?;",))
        self.check_rejected_replacements(
            "index-prefetch", "an admission for replay has no limit",
            "read_admission(usize::MAX as u64)", ("read_admission(64 << 20)",))

    def test_witness_authority_comes_from_the_predecessor(self):
        self.check_rejected_replacements(
            "witness-owners", "the ordered judge derives witnessed guards from the predecessor",
            "witnessed_changes(view, &self.definitions, witness, request.visibility.read_scope(), None)?",
            ("WitnessCheck::Checked { first: None, expiry: None }",))
        self.check_rejected_replacements(
            "witness-owners", "the single-log witness cannot stand for a placed history",
            "rtdb_fold_persisted::index::require_read_owner(view.head, head.basis).is_err()", ("false",))

    def test_an_answer_guard_requires_the_complete_predecessor(self):
        for law, original, mutants in (
            ("the predecessor judges the opened answer before the unchanged shortcut",
             "let check = witnessed_changes(view, definitions, answer.witness(), scope, Some(answer))?;",
             ("let check = WitnessCheck::Checked { first: None, expiry: None };",)),
            ("the predecessor judges the opened answer before the unchanged shortcut",
             "key.table == data && key.generation != generation", ("false",)),
            ("the folded predecessor enumerates carry places independently of row hits",
             "places.into_iter().try_fold(0, |count, place| {", ("places.into_iter().take(1).try_fold(0, |count, place| {",)),
            ("the folded predecessor enumerates carry places independently of row hits",
             "view.meta().kept_erased_total(section, place, through, valid_until)?", ("Default::default()",)),
        ):
            self.check_rejected_replacements("answer-owners", law, original, mutants)

    def test_routed_owner_sections_keep_all_selected_evidence(self):
        law = "owner metadata sections keep the selected text and row addresses and default the other fields"
        original = "Self { text_erase, text_writes, row_addresses, routed: true, ..Self::default() }"
        for shell in ("adopted-replay", "share-row-addresses"):
            self.check_rejected_replacements(shell, law, original, (
                original.replace("routed: true", "routed: false"),
                original.replace("text_erase,", "text_erase: None,"),
                original.replace("text_writes,", "text_writes: None,"),
                original.replace("row_addresses,", "row_addresses: None,"),
            ))

    def test_a_share_and_an_adopted_copy_carry_the_original_writer_receipts(self):
        shell = "share-row-addresses"
        for law, original, mutants in (
            ("a record applies only the addresses of its own version and database (SHARD-v2 R61)",
             "position, addresses.version().0, u128::from_be_bytes(receipt.basis.database_id()), u128::from_be_bytes(addresses.database())",
             ("position, position, u128::from_be_bytes(receipt.basis.database_id()), u128::from_be_bytes(addresses.database())",
              "position, addresses.version().0, u128::from_be_bytes(addresses.database()), u128::from_be_bytes(addresses.database())",
              "position, position, u128::from_be_bytes(addresses.database()), u128::from_be_bytes(addresses.database())")),
            ("the share's row addresses are one additive optional field (SHARD-v2 R61)",
             "optional OwnerSection row_addresses = 11;",
             ("optional OwnerSection row_addresses = 10;", "repeated OwnerSection row_addresses = 11;")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_resolve_and_replay_always_stage_the_receipt(self):
        shell = "receipt-handoff"
        for law, original, replacement in (
            ("the staged receipt borrows its decision and commitment from the same transaction",
             "receipt: &tx.receipt, fingerprint: tx.fingerprint,", "receipt: &tx.receipt, fingerprint: [0; 32],"),
            ("replay restores the recorded request and submitted frame from the record",
             "adapter_frame: message.adapter_frame,", "adapter_frame: None,"),
            ("record installation derives the mandatory row from the retained receipt and units",
             "base, tx.receipt.timed_cut(), tx.census_moment, record, row, floor,",
             "base, tx.receipt.timed_cut(), tx.census_moment, record, None, floor,"),
            ("resolution passes its bound receipt row to the same staging path",
             "base, tx.receipt.timed_cut(), tx.census_moment, record, row, floor,",
             "base, tx.receipt.timed_cut(), tx.census_moment, record, None, floor,"),
            ("staging appends the mandatory receipt before finalizing the buffer",
             "receipt.clone().append(cut, &mut buffer)?;", ""),
            ("staging appends the mandatory receipt before finalizing the buffer",
             "receipt.clone().append(cut, &mut buffer)?;", "if false { receipt.clone().append(cut, &mut buffer)?; }"),
            ("a kept erase receipt belongs to a request of erases by unit alone",
             "submit.guards.len(), submit.alternative.is_some(), cancelled.len(),",
             "0, submit.alternative.is_some(), cancelled.len(),"),
            ("a kept erase receipt belongs to a request of erases by unit alone",
             "submit.ops.iter().all(|op| op.answers(Ask::Erase))",
             "submit.ops.iter().any(|op| op.answers(Ask::Erase))"),
            ("every other erase, a native one included, withholds its receipt",
             "            _ => false,", "            _ => true,"),
            ("the embedded host keeps no digest of an erase it withholds",
             "let receipt = if decided.withheld {", "let receipt = if false {"),
            ("the embedded host keeps no digest of an erase it withholds",
             "decided.withheld = decided.erases() && !Evidence::from(decided.recorded.clone()).acknowledges_only(request);", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a record message that carries the receipt flag",
            "  optional bytes adapter_frame = 9;\n",
            ("  optional bytes adapter_frame = 9;\n  optional bool receipt_elsewhere = 10;\n",))
        self.check_forbidden_replacements(
            shell, "a transaction filter can suppress the receipt or carried row deadlines",
            "pub struct ResolvedTransact {",
            ("pub struct ResolvedTransact { receipt_elsewhere: bool,",
             "pub struct ResolvedTransact { foreign_deadlines: BTreeSet<RowAddress>,"))

    def test_replay_bounds_rooted_versions_and_derives_row_cells(self):
        shell = "adopted-replay"
        rooted = "a version is rooted iff it is at or below the opened root's frontier"
        row_cell = "a home table's row lies at Home, a placed table's at its iid's cell"
        for law, original, replacement in (
            (rooted, 'self.root.as_ref().map(|root| root.root_publish.frontier)',
             'self.root.as_ref().map(|root| Version(root.root_publish.through.0))'),
            (rooted, 'cut::covered(version, self.rooted_through())',
             'cut::covered(version, None)'),
            (row_cell, 'if class.is_home() {\n        return Ok(RowCell::Home);',
             'if false {\n        return Ok(RowCell::Home);'),
            (row_cell, 'RowCell::At(rtdb_fold_persisted::live::row_iid(keys, table, class, id, cells)?.cell())',
             'RowCell::At(rtdb_fold_persisted::live::row_iid(keys, table, class, id, cells)?.cell().next())'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_time_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind(self):
        """SHARD-v2 §6, R55: the store picks the instant, and the one judgement of a window is at the grant."""
        shell = "time-window"
        half_open = "a window is half-open: an instant at or past before is late, and one below not_before is early"
        for law, original, replacement in (
            (half_open, "at.0 >= before.0", "at.0 > before.0"),
            (half_open, "at.0 < not_before.0", "at.0 <= not_before.0"),
            ("a typed submission's window is its within, and a plain write's is its before only: not_before stays the witnessed bound's",
             "None => Self { not_before: None, before: request.window.before },",
             "None => Self { not_before: request.window.not_before, before: request.window.before },"),
            ("the sequencer judges the instant it assigned against the submission's window at grant, once",
             "Ok(at) => (window.fit(at), Some(at))", "Ok(at) => (WindowFit::Inside, Some(at))"),
            ("a grant request carries the window of its own submission",
             "writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?",
             "writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::OPEN)?"),
            ("the upper-bound shortcut needs an assigned instant inside the submitted window",
             "provisional.time.assigned().is_ok() && provisional.fit", "provisional.fit"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_log_keeps_version_order_along_each_stream(self):
        shell = "stream-order"
        for law, original, replacement in (
            ("at one shard only home's aligned nonnegative offset is accepted",
             "if self.offset >= 0 && self.ordinal == 0 && matches!(self.stream, FrameStream::Home) {", "if self.ordinal == 0 && matches!(self.stream, FrameStream::Home) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_multiplexed_log_replays_per_stream(self):
        shell = "multiplexed-replay"
        for law, original, replacement in (
            ("the Tx arm applies the record at the frame's own version unless the opened root holds it",
             "receipt = self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;", "receipt = self.transactions.apply_prefetched(&self.buffers, self.stream.version(lsn)?.0, record).await?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_placed_rows_are_keyed_alike_by_the_decision_and_by_staging(self):
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("a decision reads a row at the iid it keyed, else at row_iid under the head's class",
             "if let Some(iid) = self.placed_iid(table, id) { return Ok(iid); }\n", ""),
            ("a table the arm touched, or one holding rows or a definition, is not placed",
             "|| self.touched.contains(table) || !self.entities(table)?.is_empty()", "|| !self.entities(table)?.is_empty()"),
            ("staging declares a Place effect's placement before the effects after it",
             "buffer.declare_placement(table.clone(), placement.clone())?;", ""),
            ("key_placed notes nothing for a home row, refuses a delete by _id alone of a column-placed table and notes row_iid otherwise",
             "Keyed::Refused => return Err(", "Keyed::Refused if false => return Err("),
            ("locality_value is none at Home, the id where placed by _id, else the put's locality column value",
             "match locality(by, Cow::Borrowed(id), held) {", "match locality(PlacedBy::Id, Cow::Borrowed(id), held) {"),
            ("staging writes puts and deletes by their _id and a placed delete at its iid",
             "buffer.put(table.clone(), cells.clone(), *valid)?;", "buffer.delete(table.clone(), &EntityId::Null, *valid)?;"),
            ("staging writes puts and deletes by their _id and a placed delete at its iid",
             "key_place(table, id).as_ref(), *iid, *valid)?;", "None, *iid, *valid)?;"),
            ("staging erases by _id at row_iid and an EraseIid at its iid",
             "key_place(table, id).as_ref(), *iid)?;", "None, *iid)?;"),
            ("staging erases by _id at row_iid and an EraseIid at its iid",
             "buffer.erase(table.clone(), id)?;", "Interval::ALL, buffer.delete(table.clone(), &EntityId::Null, *valid)?;"),
            ("the TTL's trailing delete of a column-placed table is a DeletePlaced at the decision's entity_iid, else a Delete by _id",
             "None if by_column => Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, &id)?, valid, units: units.clone() },",
             ""),
            ("the TTL's trailing delete of a column-placed table is a DeletePlaced at the decision's entity_iid, else a Delete by _id",
             'let by_column = self.placement(table).column().is_some_and(|column| column != "_id");',
             "let by_column = self.placement(table).column().is_some();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_is_erased_at_its_place(self):
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("a row's iid at its locality value is the table's iid at that value's place",
             "self.iids.at(self.iids.place_of(&self.class, value), id)",
             "self.iids.of(id)"),
            ("a column-placed row is erased at the iid the decision keyed it at, every other row by its _id",
             'Some(column) if column != "_id" => Effect::EraseIid { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, id)? },',
             ""),
            ("key_placed_erase keys a home or id-placed row as key_placed does, a column-placed row at its named locality value, else only where the decision keyed it",
             "Addressed::At(iid) => self.view.reads.note_placed(table, id, iid),",
             "Addressed::At(_) => Ok(()),"),
            ("key_placed_erase keys a home or id-placed row as key_placed does, a column-placed row at its named locality value, else only where the decision keyed it",
             "rtdb_value::id::addressed(by, named, self.view.reads.placed_iid(table, id))",
             "rtdb_value::id::addressed(by, named, Some(iids.table_iids().of(id)))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_is_deleted_at_its_place(self):
        # RTDB.Writer.PlacedDelete laws and Controls.
        shell = "placed-row-keys"
        keying = "key_placed_delete keys a home or id-placed row as key_placed does, and a column-placed row as a delete at its named locality value, else only where the decision keyed it"
        for law, original, replacement in (
            ("delete_at pushes a DeletePlaced at the keyed iid",
             "self.effects.push(Effect::DeletePlaced { table: table.clone(), id, iid, valid, units: units.clone() });",
             "self.effects.push(Effect::Delete { table: table.clone(), id, valid, units: Default::default() });"),
            (keying,
             "let named = locality.and_then(|locality| iids.of(id, Some(locality)));",
             "let named = locality.map(|_| iids.table_iids().of(id));"),
            (keying,
             "rtdb_value::id::addressed(by, named, self.view.reads.placed_iid(table, id))",
             "rtdb_value::id::addressed(by, named, Some(iids.table_iids().of(id)))"),
            (keying, "self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;\n                Ok(Some(iid))",
             "Ok(Some(iid))"),
            ("a delete by _id keys without a locality value and a DeletePlaced with its row's, each deleting at the keyed iid, else by _id",
             "Some(iid) => self.delete_at(table, id.clone(), iid, valid, units)?,",
             "Some(_) => self.write(table, id.clone(), valid, Written::Delete(units))?,"),
            ("a delete by _id keys without a locality value and a DeletePlaced with its row's, each deleting at the keyed iid, else by _id",
             "rows.iter().map(|row| (&row.id, Some(&row.locality)))", "rows.iter().map(|row| (&row.id, None))"),
            ("the buffer deletes a placed row at the iid it is given",
             "self.append_to(table, StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::DELETE,",
             "self.append_to(table, StoredEvent { admission: None, position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid::default(), system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::DELETE,"),
            ("a placed delete's row is a row the transaction writes",
             "Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => Some(Ok(",
             "Effect::DeletePlaced { .. } => None,\n            Effect::Delete { table, id, .. } => Some(Ok("),
            ("a session delete of a row with a known locality value lowers to DeletePlaced, else to Delete by _id",
             "_ => rows.push(RowEffect::DeletePlaced { table: table.clone(), rows: vec![row], valid: Some(valid) }),",
             "_ => rows.push(RowEffect::Delete { table: table.clone(), ids: vec![row.id], valid: Some(valid) }),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_moves_as_a_delete_and_a_put(self):
        # RTDB.Writer.PlacedMove laws and Controls.
        shell = "placed-row-keys"
        keyed = "note_keyed leaves the row keyed at the iid it accepts"
        moves = "a row keyed at an iid other than the one it was read at is deleted there over its put's valid interval"
        for law, original, replacement in (
            (keyed, "let same = held.is_some_and(|row| row.iid == iid);", "let same = held.is_some();"),
            (keyed, "        placed.insert(key, row);\n", ""),
            ("a put keys its row as a put, every other write as neither put nor delete",
             "let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };",
             "let write = PlacedWrite::Other;"),
            ("vacated_iid reads the iid a moved row left", ".and_then(|row| row.vacated)", ".and(None)"),
            ("a moved row counts as present before at the place it left",
             "counted_row::recount(count, vacated, head, after)",
             "counted_row::recount(count, false, head, after)"),
            ("a column-placed table's put stages its moves' deletes before its puts",
             "    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    stage_put_with_iids(buffer, table, &page, memory)",
             "    stage_put_with_iids(buffer, table, &page, memory)"),
            ("a column-placed table's put stages its moves' deletes before its puts",
             "    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    stage_put_with_iids(buffer, table, &page, memory)",
             "    stage_put_with_iids(buffer, table, &page, memory)?;\n    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    Ok(())"),
            ("a row keyed at an iid other than the one it was read at is deleted there over its put's valid interval",
             "OutputColumn::new(batch.schema_ref().field(read_at), batch.column(read_at).as_ref())?",
             "mutation_column(batch, \"_iid\")?"),
            (moves, "if iid == iids.iid(row)? { continue; }", "if iid != iids.iid(row)? { continue; }"),
            (moves, "iid, system_from, valid_time,\n            operation: StoredOperation::DELETE,",
             "iid, system_from, valid_time: Interval::ALL,\n            operation: StoredOperation::DELETE,"),
            ("an update that may move a column-placed row takes the row-by-row path",
             "            return Ok(ArgumentTable::Unsupported);\n        }\n\n        let memory",
             "        }\n\n        let memory"),
            ("an update's put keeps the iid each row was read at",
             "put_columns(input, true, returning.as_ref())", "put_columns(input, false, returning.as_ref())"),
            ("an update's put keeps the iid each row was read at",
             "rows(table, input, RowKind::Put { read_at }, returning.map", "rows(table, input, RowKind::Put { read_at: None }, returning.map"),
            ("an update's put keeps the iid each row was read at",
             "field.name == name && is_write_column(field, returning)).map(Field::expression)",
             "field.name == name).map(Field::expression)"),
            ("an update's put keeps the iid each row was read at",
             "expressions.extend(returned_expressions(returning));\n    Ok((Arc::new(input.project(expressions)?), read_at))",
             "expressions.splice(..0, returned_expressions(returning));\n    Ok((Arc::new(input.project(expressions)?), read_at))"),
            ("the batched path is told whether the put is an update's",
             "                        read_at.is_some(),", "                        false,"),
            ("an update's put stages its moves at the column of the field its rows were read at",
             "mutation, read_at, memory)?", "mutation, None, memory)?"),
            ("an update's put stages its moves at the column of the field its rows were read at",
             "(0..at).collect::<Vec<_>>()", "(0..at).rev().collect::<Vec<_>>()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_control_stream_reader_laws(self):
        for shell, law, original, replacement in (
            ("control-stream-sites", "Control reserves its own stream ordinal",
             "Self::Control => Self::CONTROL_ORDINAL,", "Self::Control => 0,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_staging_release_retirement_preserves_the_floor_and_retry_window(self):
        self.check_rejected_replacements(
            "staged-publication", "staging release retirement scans a bounded prefix strictly below the History floor",
            "release_retirement_key(floor, &[])", ("release_retirement_key(floor.saturating_add(1), &[])",),
        )
        self.check_rejected_replacements(
            "staged-publication", "staging release retirement scans a bounded prefix strictly below the History floor",
            "Ok(candidates.len() < limit)", ("Ok(true)",),
        )
        self.check_rejected_replacements(
            "staged-publication", "retirement preserves a release retained under its retry window and deletes both exact ledger entries",
            "Ok(()) => break,", ("Ok(()) => {},",),
        )
        self.check_rejected_replacements(
            "staged-publication", "retirement preserves a release retained under its retry window and deletes both exact ledger entries",
            "retired_keys.sort_unstable();", ("",),
        )
        self.check_rejected_replacements(
            "staged-publication", "release records and their retirement index are written in one sorted edit",
            "rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));", ("",),
        )

    def test_control_stream_preserves_version_indexed_readers(self):
        for law, original, replacement in (
            ('exact Home evidence compares versions only on the Home stream',
             'Some(frame.checked_home_version(database, at, facts)?.0)',
             'Some(at.0)'),
        ):
            self.check_rejected_replacements("control-stream-sites", law, original, (replacement,))

    def test_decision_rounds_use_their_own_retry_keys_history_and_witnesses(self):
        source = "the first read distinguishes writes and both kinds of router receipt"
        receipt = "router receipt reads propagate invalid retry keys and preserve the namespace"
        history = "an unbounded first read includes the entire valid history"
        progress = "an empty read round requires a pending answer replay"
        witnesses = "a write receives both witnesses of its own frame in order"
        for law, original, mutant in (
            (source, "Source::Router(router),", "Source::Publication,"),
            (source, "Source::Calibration(router),", "Source::Resolution,"),
            (receipt, "First::Router(router) => router.retry()?,", "First::Router(_) => return Ok(BTreeSet::new()),"),
            (receipt, "receipt_read_key(&key.key, key.namespace)", "receipt_read_key(&key.key, None)"),
            (history, "decide_step::valid_from(bound, Timestamp::MIN.0)", "decide_step::valid_from(bound, 0)"),
            (progress, "replays.is_some_and(|replays| replays.awaits_reads())", "replays.is_some()"),
            (progress, "let count = keys.len();", "let count = 1;"),
            (progress, "next_round(keys, count, awaits_answers)", "next_round(keys, count, true)"),
            (witnesses, "context.frame.witnessed_lower, context.frame.witnessed_upper",
             "context.frame.witnessed_upper, context.frame.witnessed_lower"),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("window-pending", law, original, (mutant,))

    def test_fingerprints_require_original_identity_and_checked_intent_fields(self):
        fields = "the committed fields retain the database, retry key, window, lineage and all three parts"
        recovery = "recovery checks the retained commitments before binding publication and submission premises"
        fences = "a present fence binds its encoded premises to the submission"
        verbs = "a delete carries both valid times and an erase carries only the table and ids"
        arrow = "each Arrow row must decode to one document under its original header"
        sql = "the SQL fingerprint includes client binding fields and every supplied argument row"
        for law, original, mutant in (
            (fields, "&submit.database_id, submit.retry_key.as_bytes()", "submit.retry_key.as_bytes(), &submit.database_id"),
            (fields, "parts.premises, parts.primary, parts.alternative", "parts.alternative, parts.primary, parts.premises"),
            (fields, "within: submit.within.map(typed::history_window)", "within: None"),
            (recovery, "&submission.commitments()?", "&commitments(submit)"),
            (recovery, "bind_publication(base, submission.publication_manifest, submission.publication_intent)",
             "bind_publication(base, None, None)"),
            (fences, ".chain_update(premises.encode_to_vec())", ""),
            (verbs, "step::delete_fields(table, *valid_from, *valid_to, ids.ids())",
             "step::delete_fields(table, *valid_to, *valid_from, ids.ids())"),
            (verbs, "step::erase_fields(table, ids.ids())", "(IntentVerb::Delete, table, ids.ids())"),
            (arrow, "step::one_document(documents.document_at(row, memory)?.rows())", "documents.document_at(row, memory)?.rows().first()"),
            (arrow, 'None => Err(Anomaly::from_code(crate::errors::WRITE_INTENT_DIGEST, "One Arrow row reads back as one document")),',
             "None => Ok(()),"),
            (sql, "step::argument_header(args.types(), args.row_count())", "step::argument_header(args.types(), 0)"),
            (sql, "for row in args.rows() { self.put(&*row?)?; }", ""),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("recorded-request", law, original, (mutant,))

    def test_a_record_keeps_only_the_arm_its_answer_judged(self):
        shell = "recorded-request"
        for law, original, mutants in (
            ("only an applied arm, or the arm a bound had no room for, is kept",
             "cause.bound_denial().map_or(Self::Refused, |(branch, _)| Self::Full(branch))",
             # A refusal by the window or a fence would keep an arm nobody judged.
             ("Self::Full(cause.bound_denial().map_or(Branch::Primary, |(branch, _)| branch))",)),
            ("only an applied arm reads as applied",
             "kept_arm::applied(self.answered, &self.submit.ops, branch)", ("Some(self.submit.ops.as_slice())",)),
            ("the principal, the manifest and the answer of a record tell what kind it is",
             "self.principal == SWEEP_PRINCIPAL, self.publication_manifest.is_some())",
             ("false, self.publication_manifest.is_some())", "self.principal == SWEEP_PRINCIPAL, false)")),
            ("only an applied order of the writer's own reads as maintenance",
             "matches!(self.kind(), SubmissionKind::Maintenance(_)).then(|| self.sole()).flatten()", ("self.sole()",)),
            ("a record takes its operations from the kept arm alone and withholds every guard and the other arm",
             "KeptArm::Nothing => Vec::new(),", ("KeptArm::Nothing => submit.ops.clone(),",)),
            ("a record takes its operations from the kept arm alone and withholds every guard and the other arm",
             "guards: Vec::new(),\n                        ops,\n                        alternative: None,",
             ("guards: submit.guards.clone(),\n                        ops,\n                        alternative: None,",
              "guards: Vec::new(),\n                        ops,\n                        alternative: submit.alternative.clone(),")),
            # The record would open the commitment to a part it withholds.
            ("a record takes its operations from the kept arm alone and withholds every guard and the other arm",
             "blinding: submit.blinding.zip(kept).map(|(blinding, branch)| blinding.of_part(branch.into())),",
             ("blinding: submit.blinding.map(|blinding| blinding.of_part(Part::Premises)),",)),
            ("a record says whether the whole request names a binding point, and a kept arm cannot contradict it",
             "names_binding: submit.binding_points().next().is_some(),", ("names_binding: ops.iter().any(|op| !op.binding_refs().is_empty()),",)),
            ("a record says whether the whole request names a binding point, and a kept arm cannot contradict it",
             "            || (kept_names_binding && !submission.names_binding)\n", ("",)),
            ("a record that keeps no arm has no blinding",
             "            || (submission.blinding.is_some() && answered == Answered::Refused)\n", ("",)),
            ("a commitment binds its part, its key and whether and with what it is blinded",
             'None => digest.chain_update(b"plain\\0"),', ("None => digest,",)),
            ("a commitment binds its part, its key and whether and with what it is blinded",
             'digest.chain_update(b"blinded\\0").chain_update(blinding.0)', ('digest.chain_update(b"blinded\\0")',)),
            # One value for all parts: the record of a kept arm would open the other two.
            ("each part has a value of its own, made one-way from the requester's",
             ".chain_update(self.0).chain_update(part.tag())", (".chain_update(self.0)",)),
            ("the requester's value is not printed and has no serial form",
             "#[derive(Clone, Copy, Eq)]\npub struct Blinding(", ("#[derive(Clone, Copy, Debug, Eq)]\npub struct Blinding(", "#[derive(Clone, Copy, Eq, Serialize)]\npub struct Blinding(")),
            ("the units of an arm a bound denied are those it writes and those it binds",
             "        units.extend(ops.iter().flat_map(Mutation::binding_refs).map(|binding| binding.intent.unit().bytes()));\n", ("",)),
            ("the units of an arm a bound denied are those it writes and those it binds",
             "(!fit_denials.is_empty()).then_some(Branch::Primary),", ("None,",)),
            ("every commitment of a request is taken under the blinding of its own part",
             "blinding(Part::Premises).as_ref(), &premises)", ("None, &premises)",)),
            ("a blinding value of another length is refused before it is ordered",
             '.map_err(|_| invalid_request_status("A blinding value has 32 bytes"))).transpose()', (".ok()).flatten().map(Ok).transpose()",)),
            ("a hosted receipt depends on the units of the arm its bound denied",
             "let receipt_units = submit.denied_units(batch.outcome());", ("let receipt_units = BTreeSet::new();",)),
            ("the units a decision left on its receipt are bound with those it read",
             "        entries.append(&mut self.receipt_units);\n", ("",)),
            ("an ordinary request leaves its commitment alone",
             ".chain_update(canonical.as_bytes()).finalize().into()),", (".chain_update(request.key.as_bytes()).finalize().into()),",)),
            ("an arm is kept or committed to, never both and never neither",
             "|| submission.primary.is_some() == primary || (submission.alternative.is_some() && alternative)",
             ("", "|| submission.primary.is_some() == primary")),
            ("a recorded request that says more than its message has fields for does not open",
             "|| recorded.encode().as_bytes() != bytes {", ("{",)),
            ("a recorded submission has no field for a guard, a condition or an arm that was not answered",
             "  optional FencePremises fences = 7;", ("  optional FencePremises fences = 7;\n  repeated TypedGuard guards = 19;",)),
            ("a recorded submission has no field for a guard, a condition or an arm that was not answered",
             "  optional bool names_binding = 18;\n", ("  optional bool names_binding = 18;\n  optional RequestPremises kept_premises = 19;\n",)),
            ("a transaction record carries no request",
             '  reserved 8;\n  reserved "request";', ("  optional bytes request = 8;",)),
            ("a decision's record is formed from its request and its own outcome",
             "Answered::of(batch.outcome()))?;", ("Answered::Applied(adapter::Branch::Primary))?;",)),
            ("a native decision's record keeps no part of its request",
             "request: Some(RecordedRequest::of_canonical(request, &canonical_request, Answered::Refused)?),",
             ("request: Some(RecordedRequest::from_log(canonical_request.as_bytes().to_vec())),",)),
            ("replay refuses a record that keeps another arm than its frame answered",
             "if adapter.answered != Answered::of(frame.outcome()) {", ("if false {",)),
            # The deferred pass of 55247c0be591, which asked a full bound with the arm's bindings unread, then the same pass with
            # one of its four exits left out: a bound's refusal, a fit, a duplicate tuple and a scoped tuple.
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "    if defer_bindings { require_open_bindings(judged, ops, &closing)?; }\n", ("", "    if defer_bindings && submit.fit_condition().is_some() { require_open_bindings(judged, ops, &closing)?; }\n", "    if defer_bindings && submit.fit_condition().is_none() { require_open_bindings(judged, ops, &closing)?; }\n", "    if defer_bindings && submit.unique_conditions().is_empty() { require_open_bindings(judged, ops, &closing)?; }\n", "    if defer_bindings && submit.scoped_unique().is_none() { require_open_bindings(judged, ops, &closing)?; }\n",)),
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "                Opened::Closed => return Err(closed()),\n", ("                Opened::Closed => {}\n",)),
            # The pass of 843dc6de5e, which passed over the conflict of an existing unit whose closure is retired.
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "                Opened::Conflict { current } =>\n                    return Err(Refusal::BindingConflict { mutation, current, binding_ref_index, binding_ref: binding.clone() }),\n", ("                Opened::Conflict { .. } => {}\n",)),
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "                Opened::Parked => return Err(Refusal::BindingParked),\n", ("                Opened::Parked => {}\n",)),
            # A retired closure is known by the proposal's date alone.
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "            if matches!(binding.intent, BindingIntent::Propose(_)) && !view.binding_time().admits_proposal(unit) {", ("            if false {",)),
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "            if closing.contains(&unit.bytes()) { return Err(closed()); }\n", ("",)),
            ("no arm is kept, named, disclosed or passed over before all its units and labels are judged",
             "    if ops.iter().flat_map(Mutation::binding_refs)\n", ("    if !defer_bindings && ops.iter().flat_map(Mutation::binding_refs)\n",)),
            ("an arm's closed units are judged before the bounds it spends from",
             "            unerased(view, &closing, &write, mutation)?;\n", ("",)),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements(shell, law, original, mutants)

    def test_adapter_retries_use_the_recorded_receipt_anchor(self):
        for law, original, mutants in (
            ("receipt identity binds the namespace frame and length before the key",
             "address::namespace_frame(&namespace)", ("address::namespace_frame(&None)",)),
            ("receipt identity binds the namespace frame and length before the key",
             "hash.update([tag]);\n    hash.update(bytes);", ("hash.update(bytes);", "hash.update([tag]);")),
            ("receipt identity binds the namespace frame and length before the key",
             "hash.update((key.len() as u64).to_be_bytes());", ("", "hash.update((key.len() as u64).to_le_bytes());")),
            ("retained decoding borrows the body at the checked slot",
             "StoredReceipt::decode(body, anchor)",
             ("StoredReceipt::decode(body, Place::Home)",)),
        ):
            self.check_rejected_replacements("anchored-receipts", law, original, mutants)

    def test_anchored_receipts_are_read_where_they_are_written(self):
        shell = "anchored-receipts"
        for law, original, replacement in (
            ("TableIids::at is of at Home and placed at a place",
             "Iid(row_address::of_row(place, &self.of(id).0))", "self.of(id)"),
            ("a receipt row is staged at its anchor's iid of its id",
             "let iid = buffer.iids(&table).at(self.anchor, &self.id());", "let iid = buffer.iids(&table).of(&self.id());"),
            ("every effect that is staged stages its own row or none",
             "rows = rows.after(effect.stages_row(), buffer.staged_events(), effect_table_end(&buffer, effect))\n            .ok_or_else(crate::errors::invalid_record)?;",
             "rows = RowStep::at(buffer.staged_events());"),
            ("a record stages one receipt row",
             "rows.after(true, buffer.staged_events(), table_end(&buffer, &receipts_table())).ok_or_else(crate::errors::invalid_record)?;",
             "let _ = rows.after(true, buffer.staged_events(), table_end(&buffer, &receipts_table()));"),
            ("a staged put, delete or erase is at the address of its id",
             "let iid = self.row_iid(&table, &id, Some(&document))?;", "let iid = self.iids(&table).of(&id);"),
            ("a stated address is the address of its row before it is staged",
             "let iid = self.stated_iid(table, id, locality, stated)?;\n        self.erase_iid(table, iid)", "self.erase_iid(table, stated)"),
            ("a typed put lies at the address of its id",
             "iid: self.row_iid(table, id, cells)?, system_from", "iid: self.iids(table).of(id), system_from"),
            ("a committed write is applied by the group step, whose clock gives the basis",
             "*basis = durable.latest_completed_tx();", "*basis = Some(last.tx_key());"),
            ("columns recovers the anchor from _id alone",
             'let anchor = receipt_anchor(binary("_id")?, namespace, key).ok_or_else(invalid)?;',
             "let anchor = Place::Home;"),
            ("a home request's canonical bytes are its encoding and an anchored one's are the tag, its place and its encoding",
             "Place::At(place) => placed::bind(ANCHOR_CANONICAL, place, &payload),",
             "Place::At(_) => payload,"),
            ("a record binds the anchor its request named",
             "RecordedRequest(bind_place(payload, self.anchor))", "RecordedRequest(payload)"),
            ("the anchor tag begins with a byte no protobuf key takes",
             'b"\\xffrtdb.place.anchor.v1\\0"', 'b"\\x0artdb.place.anchor.v1\\0"'),
            ("the request's key is its message's first field",
             "message GuardedWrite {\n  optional bytes key = 1;", "message GuardedWrite {\n  optional bytes key = 9;"),
            ("an admission reads the request's key by its field number alone",
             "message RequestKey {\n  optional bytes key = 1;", "message RequestKey {\n  optional bytes key = 2;"),
            ("an admitted record's receipt key is its canonical request's key",
             "if *key != self.receipt.key || !time_matches {", "if !time_matches {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_publication_ingress_preserves_the_admitted_target_and_submit_envelope(self):
        for law, original, replacement in (
            ("the shared append envelope preserves publication rows and conditions",
             "rows: self.rows, fence_claims: self.fence_claims,", "rows: vec![], fence_claims: self.fence_claims,"),
            ("hosted AdmitPublicationPart lowers its part through the Submit envelope",
             "lower_publication_part(&request, wire_bytes, memory)", "lower_publication_part(&request, 0, memory)"),
            ("hosted AdmitPublicationPart lowers its part through the Submit envelope",
             "let part = lower_part(Verb::AdmitPublicationPart, target, part, wire_bytes, memory)?;",
             "let part = lower_part(Verb::AdmitPublicationPart, target, part, 0, memory)?;"),
            ("publication routing passes the admitted target to the local call",
             "local(call, target, body, wire_bytes)", "local(call, publication_target(&None)?, body, wire_bytes)"),
            ("every hosted Publish check before the receipt lookup leaves the key unsettled",
             "self.publish_order(&target, request, tag, memory).await.map_err(WriteStatus::unappended)?;",
             "self.publish_order(&target, request, tag, memory).await?;"),
            ("the shared writer classifies publication routing failures before handoff",
             "route.verb).await\n            .map_err(|error| status_before_handoff(verb, error))?;",
             "route.verb).await?;"),
            ("Publish asks Read again for the parts that its caller staged earlier",
             "parts.iter().chain(tail).any(Part::reads_rows)", "tail.is_some_and(Part::reads_rows)"),
        ):
            self.check_rejected_replacements("staged-publication", law, original, (replacement,))

    def test_a_renewed_upload_claim_revives_nothing_and_covers_every_object(self):
        renewal = (
            "a running job's claims get a later end only from its own epoch, while th"
            "e former end has its margin and no erase overtook its plan"
        )
        held = (
            "a job's object is held only by a claim of its writer epoch that ends no "
            "earlier than the end it is published under"
        )
        for law, original, replacement in (
            (renewal, "if self.database.authority()?.epoch.0 != root.epoch { return Err(no_writer()); }", ""),
            (renewal, "if !self.has_upload_lease_margin(root.upload_expires).await? { return Err(late_job()); }\n        let descent",
             "let descent"),
            (renewal, "        self.upload_lease_expires().await\n    }\n\n    /// Reports this database's `Collect`",
             "        Ok(root.upload_expires + 1)\n    }\n\n    /// Reports this database's `Collect`"),
            (held, "holds_object(epoch.0, expires, root.epoch, root.upload_expires)", "holds_object(epoch.0, expires, root.epoch, 1)"),
            (held, "if !held { return Ok(false); }", ""),
            ("an upload retains its original job epoch through re-preparation", "self.files = Err(late_job());", ""),
            ("a renewed end counts only while the former one has its margin after the claims were confirmed",
             "if !writer.uploads_held(held.root.upload_expires).await? { return Err(late()); }", ""),
        ):
            self.check_rejected_replacements("staged-publication", law, original, (replacement,))

    def test_publish_classifies_the_receipt_before_fresh_admission(self):
        refresh = "self.refresh_publication(admission, id).await.map_err(Anomaly::with_prior_use_unknown)?;"
        for gate in (
            "self.begin_publication(admission, id).await?;",
            "self.require_publication_order(admission).await?;",
            "self.require_current_turn(&turn)?;",
            "self.require_dedicated_turn()?;",
        ):
            self.check_forbidden_replacements(
                "staged-publication", "fresh publication admission cannot precede receipt lookup",
                refresh, (refresh + "\n        " + gate,),
            )
        for opened in (
            "let pages = self.publication_pages().await?;",
            "self.require_unreleased_publication(id, manifest).await?;",
        ):
            self.check_forbidden_replacements(
                "staged-publication", "the lookup of an earlier Publish decision opens no staging page",
                refresh, (refresh + "\n        " + opened,),
            )
        self.check_rejected_replacements(
            "staged-publication", "an exact Publish retry is answered by the lookup of its earlier decision",
            "Told::Found(heard(db.earlier_decision(call).await))", ("Told::Found(Outcome::Done(None))",),
        )
        self.check_rejected_replacements(
            "staged-publication", "Publish looks for its key on the refreshed serving database",
            "state.retry_publication(reads, &key, intent)", ("state.retry_publication(reads, &key, [0; 32])",),
        )
        self.check_rejected_replacements(
            "staged-publication", "paged Publish routes by the serving writer and leaves its key unsettled on early failures",
            "self.writer(&admitted, &target.name, epoch, WriterVerb::PublishPages).await.map_err(before)?",
            (
                "self.writer(&admitted, &target.name, target.writer_epoch, WriterVerb::PublishPages).await.map_err(before)?",
                "self.writer(&admitted, &target.name, epoch, WriterVerb::PublishPages).await?",
            ),
        )

    def test_every_recorded_publication_outcome_closes_the_key(self):
        shell = "staged-publication"
        for actual, replacement in (
            ("if !fields.admits(receipt.adapter.is_some()) { return Err(invalid_record()); }", ""),
            ("if !fields.admits(receipt.adapter.is_some()) { return Err(invalid_record().with_prior_use_unknown()); }", ""),
            ("publication_intent: fields.intent,", "publication_intent: Some(fields.fingerprint),"),
        ):
            self.check_rejected_replacements(
                shell, "publication intents require adapter evidence when storing and reopening a receipt",
                actual, (replacement,),
            )
        self.check_rejected_replacements(
            shell, "every recorded adapter outcome takes publication intent from its recorded request",
            "let publication_intent = if tx.receipt.adapter.is_some() {",
            (
                "let publication_intent = if tx.metadata.staging().is_some() {",
                "let publication_intent = if tx.receipt.adapter.is_some() && !matches!(&tx.receipt.adapter, Some(Evidence::Refused(Refusal::OutsideWindow(_)))) {",
                "let publication_intent = if tx.receipt.adapter.is_some() && !matches!(&tx.receipt.adapter, Some(Evidence::Refused(Refusal::Fence(_)))) {",
            ),
        )
        self.check_rejected_replacements(
            shell, "every occupied publication receipt key closes Stage",
            "Some(_) => Err(conflicting_key()),",
            ("Some(_) => Ok(()),",),
        )
        found = "let retained = find_receipt(reads, key, None)?;\n            let meta = &self.head().meta;"
        self.check_rejected_replacements(
            shell, "a present Publish receipt cannot become vacant", found,
            tuple(found.replace("?;\n", "?;\n            if let Some(row) = &retained && matches!(row.body()?.receipt.adapter, "
                                f"Some(Evidence::Refused(Refusal::{refusal}(_)))) {{ return Ok(None); }}\n")
                  for refusal in ("OutsideWindow", "Fence")),
        )
        self.check_rejected_replacements(
            shell, "a present Publish receipt cannot become vacant",
            "ReceiptStep::Replay(original) => return Ok(Some(original.into_replay())),",
            ("ReceiptStep::Replay(_) => return Ok(None),",),
        )
        stage_closure = "self.require_staging_units_open(units).await?;"
        self.check_rejected_replacements(
            shell, "Stage rechecks receipt closure after upload before comparing the install root",
            stage_closure + "\n                self.require_open_publication(id).await?;", (stage_closure,),
        )
        self.check_rejected_replacements(
            shell, "same-body Stage rechecks receipt closure against the held root before acknowledging",
            "let edit = edit.unwrap_or_else(|| StagingRootEdit::new(predecessor.clone(), predecessor));",
            ("let Some(edit) = edit else { return Ok(staged); };",),
        )
        self.check_rejected_replacements(
            shell, "a redacted receipt occupies its key and returns the original position as unverifiable",
            "ReceiptStep::RetryUnverifiable { position } => Refusal::RetryUnverifiable { position: rtdb_value::coord::Version(position) },",
            ("ReceiptStep::RetryUnverifiable { .. } => return Ok(None),",),
        )

    def test_publication_replay_binds_the_manifest_and_fence_premises(self):
        condition = "|| crate::adapter::recorded_fingerprint(submission, request.custody_edep(), request.client_admission_digest())? != tx.fingerprint"
        self.check_rejected_replacements(
            "staged-publication", "replay checks every typed record's fingerprint against the manifest and premises in its request",
            condition, (
                "",
                "|| (submission.publication_manifest.is_some() && crate::adapter::recorded_fingerprint(submission, request.custody_edep(), request.client_admission_digest())? != tx.fingerprint)",
                condition.replace("!=", "=="),
            ),
        )
        for original, mutant in (
            ("let base = submission_fingerprint(submit, submission.publication_manifest, submission.publication_intent)",
             "let base = submission_fingerprint(submit, None, submission.publication_intent)"),
            ("Ok(bind_submit_premises(base, &submission.fences, submission.custody_edep, tag))", "Ok(base)"),
            ("bind_fence_fingerprint(base, fences), custody_edep", "base, custody_edep"),
            ("bind_custody_edep_fingerprint(bind_fence_fingerprint(base, fences), custody_edep)", "bind_fence_fingerprint(base, fences)"),
        ):
            self.check_rejected_replacements(
                "staged-publication", "ordered fingerprints bind the manifest, fences and erasure dependency", original, (mutant,),
            )

    def test_staged_bindings_do_not_expose_an_undecided_erase(self):
        for law, original, mutant in (
            ("local Publish rejudges a selected binding after a candidate closure before settling the staged parts",
             "if resolved { crate::errors::binding_replan() } else { error }", "error"),
            ("local Publish rejudges a selected binding after a candidate closure before settling the staged parts",
             "bindings.iter().any(|verdict| verdict.verdict.unit().bytes() == unit)", "true"),
            ("Stage parks outside the ordering loop under the same deadline as Publish",
             "let mut reordering = super::Reordering::new(super::binding_caller_end(None, admission.grant));",
             "let mut reordering = super::Reordering::new(None);"),
            ("Stage parks outside the ordering loop under the same deadline as Publish",
             "Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {\n"
             "                    self.reorder(&mut reordering, &mut applied, error).await?;\n"
             "                }\n                Err(error) if super::Reordering::looks_up(&error)",
             "Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => return Err(error),\n"
             "                Err(error) if super::Reordering::looks_up(&error)"),
            ("paged Publish waits for the same ordered judgement as unary Publish before emitting any pages",
             "let reply = self.publish_parts(target, request, tag, generation_lease, memory).await?;", "let reply = self.publish_parts_without_ordering(target, request, tag, generation_lease, memory).await?;"),
        ):
            self.check_rejected_replacements("staged-publication", law, original, (mutant,))

    def test_staged_publication_folds_a_bound_manifest_and_judges_all_parts(self):
        shell = "staged-publication"
        for law, original, replacement in (
            ("stage and publish address the exact publication and keyed cell part",
             "address.encode_entry(id.receipt_key())", "address.encode_entry(id.key.clone())"),
            ("stage and publish address the exact publication and keyed cell part",
             "publication::parse_entry(key, rtdb_typed::model::MAX_KEY_BYTES)", "publication::parse_entry(key, usize::MAX)"),
            ("the reverse reader selects and checks exactly the requested unit",
             "custody, staging_range(&unit.0), self.memory", "custody, staging_range(&[]), self.memory"),
            ("the reverse reader selects and checks exactly the requested unit",
             "unit_custody_address(unit, &row.key, &row.value)", "unit_custody_address(unit, &row.key, &[])"),
            ("restore scans the complete directory and settles the opened receipt keys",
             "Vec::new()..publication::directory_end(), self.memory, |row| {\n            let (receipt_key, address)",
             "Vec::new()..vec![u8::MAX; 40], self.memory, |row| {\n            let (receipt_key, address)"),
            ("restore scans the complete directory and settles the opened receipt keys",
             "manifests.entry(receipt_key.to_vec())", "manifests.entry(row.key.clone())"),
            ("retirement reopens a derived key and compares the entire release address",
             "primary != release_key(key, release)", "false"),
            ("the staged byte charge replaces the replaced part's charge",
             "revise(root.charged_bytes(), old_charge, charge, limit)", "revise(root.charged_bytes(), 0, charge, limit)"),
            ("the staged byte charge replaces the replaced part's charge",
             "part_charge(&address, &key, body_bytes", "part_charge(&address, &[], body_bytes"),
            ("erasure and restore charge the complete directory key",
             "accumulate_release(&mut affected, receipt_key, &row.key, &address, &part)?;\n                parts.insert",
             "accumulate_release(&mut affected, receipt_key, receipt_key, &address, &part)?;\n                parts.insert"),
            ("erasure and restore charge the complete directory key",
             "accumulate_release(&mut affected, receipt_key, &row.key, &address, &part)?;\n            manifests",
             "accumulate_release(&mut affected, receipt_key, receipt_key, &address, &part)?;\n            manifests"),
            ("erasure and restore charge the complete directory key",
             "stored_charge(address, key, part).ok_or_else(exhausted)?", "stored_charge(address, receipt_key, part).ok_or_else(exhausted)?"),
            ("erasure and restore charge the complete directory key",
             "part_charge(address, key, part.body_bytes", "part_charge(address, &[], part.body_bytes"),
            ("publish binds the exact manifest before assembling the joint decision",
             "let entries = self.require_manifest(root, id, expected).await?;", "let entries = self.entries(root, id).await?;"),
            ("every part contributes guards, mutations and conditional effects to one decision",
             "if joint == (Joint::Mixed { at }) { return Err(PartError::MixedConditions); }", ""),
            ("every part contributes guards, mutations and conditional effects to one decision",
             "let on_false = gather(&parts, |part| part.on_false.as_slice());", "let on_false = Vec::new();"),
            ("a publication with any false-arm mutations must have a joint condition",
             "Joint::Absent => return Err(PartError::MissingCondition),", "Joint::Absent => None,"),
            ("open publications share the staging stock",
             "revise(root.charged_bytes(), old_charge, charge, limit)", "revise(root.charged_bytes(), old_charge, charge, u64::MAX)"),
            ("open publications share the staging stock",
             "revise(root.charged_bytes(), 0, growth, limit)", "revise(root.charged_bytes(), 0, growth, u64::MAX)"),
            ("acknowledged abandonment compares the exact manifest and releases all of its charge",
             "retire(root.charged_bytes(), &charges)", "retire(root.charged_bytes(), &[])"),
            ("acknowledged abandonment compares the exact manifest and releases all of its charge",
             "let parts = self.require_manifest(root, id, expected).await?;", "let parts = self.entries(root, id).await?;"),
            ("the rooted part decoder requires canonical body bytes",
             "if part.encode() != bytes { return Err(PartError::InvalidEncoding); }", ""),
            ("publication fingerprints commit to the manifest and ordered submission",
             ".chain_update(manifest).chain_update(submit)", ".chain_update(submit)"),
            ("Submit and Publish share the principal-scoped receipt key",
             "rtdb_typed::submit::receipt_key(&self.principal, &self.key)", "self.key.clone()"),
            ("the retained Publish intent must match before the original receipt is returned",
             "ReceiptStep::Replay(original) => return Ok(Some(original.into_replay())),",
             "ReceiptStep::Replay(original) => return Ok(None),"),
            ("the retained Publish intent must match before the original receipt is returned",
             "(stored.publication_intent, stored.receipt)", "(Some(stored.fingerprint), stored.receipt)"),
            ("only a successful publication settles its directory at the transaction cut",
             "decided.metadata.settle_staging(settlement.clone());", ""),
            ("the sealed receipt and the ordered request bind the same manifest",
             "|| frame.publication_manifest() != manifest", ""),
            ("stage settlement folds in the same transaction metadata as the receipt",
             "meta = meta.fold_control(&section, cut.basis.position())?;", ""),
            ("a staging directory edit folds against the exact predecessor",
             "&self.predecessor != held || (self.next == self.predecessor && self.time.is_none())", "self.next == self.predecessor"),
            ("a checkpoint records a held staging directory and its charge",
             "sections.push(Framed::encode(staging)?);", ""),
            ("a staging directory install compares the predecessor and spends only the balance increase",
             "!permits(charged, edit.next.charged_bytes(), staging_limit)", "!permits(0, edit.next.charged_bytes(), staging_limit)"),
            ("a directory only opens a publication's exact nonempty manifest",
             "parts.is_empty() || manifest(&parts) != expected", "parts.is_empty()"),
            ("a part load authenticates the body size and digest",
             " || !self.commits(&body)", ""),
            ("a staged part's digest commits to its body under the leaf's own salt",
             ".chain_update(salt).chain_update(bytes)", ".chain_update(bytes)"),
            ("a staged part's digest commits to its body under the leaf's own salt",
             "let digest = Self::commit_body(&salt, bytes);", "let digest = Self::commit_body(&[0; 32], bytes);"),
            ("a retried Stage finds its held part under the held salt",
             "previous.filter(|part| part.commits(body.bytes()))",
             "previous.filter(|part| part.digest == StagingPartRef::commit_body(&salt, body.bytes()))"),
            ("a part load authenticates the body size and digest",
             "body.len() as u64 != self.body_bytes || ", ""),
            ("a part load authenticates the body size and digest",
             "if self.body_bytes > isize::MAX as u64 {", "if false {"),
            ("the complete part tree must have the declared page sequence",
             "if !sequence.tree_row(&row.key, row.value.len()) {", "if false {"),
            ("the complete part tree must have the declared page sequence",
             "        if !sequence.complete() {", "        if false {"),
            ("the protected page charge uses the canonical reference count",
             "extensions::charge(\n            body_bytes, protected,", "extensions::charge(\n            0, protected,"),
            ("protected staged pages authenticate each chunk against its reference",
             " || cow_page::digest(&bytes) != page.digest", ""),
            ("protected staged pages form one complete ordered sequence of distinct allocations",
             " || !allocations.insert(page.address)", ""),
            ("protected staged pages form one complete ordered sequence of distinct allocations",
             "\n    if !sequence.complete() {", "\n    if false {"),
            ("an applied Stage that can't retire the replaced payload keys is told as open",
             "self.retire_staged_payload_keys().await.map_err(Anomaly::with_prior_use_unknown)?;", "self.retire_staged_payload_keys().await?;"),
            ("a Publish that fails before it asked for a lost history is told as open",
             "let pages = self.publication_pages().await.map_err(Anomaly::with_prior_use_unknown)?;", "let pages = self.publication_pages().await?;"),
            ("a Publish that fails before it asked for a lost history is told as open",
             "let current = self.require_prefix().map_err(Anomaly::with_prior_use_unknown)?", "let current = self.require_prefix()?"),
            ("a Publish decision that was sent tells its failure by the proved table",
             "FreshPremises::NONE).await.map_err(publish_order_failure)?;", "FreshPremises::NONE).await?;"),
            ("an Abandon retry compares the retained manifest and returns the original release",
             "abandon_run::Prior { same: prior.manifest == manifest, bytes", "abandon_run::Prior { same: true, bytes"),
            ("Abandon records its retry evidence in the same root edit that releases the parts",
             "edit.next = edit.next.with_releases(ledger);",
             "edit.next = edit.next.with_releases(None);"),
            ("a staging release uses the same expiry comparison as a Publish receipt",
             "super::adapter_resolve::expired_deadline(release.decided_at, retention, witnessed).is_some()", "false"),
            ("release replay skips positions undone by restore and applies the shared receipt expiry",
             "if !release_stands(by_caller, head.undone_restore(position).is_some()) {", "if false {"),
            ("release replay skips positions undone by restore and applies the shared receipt expiry",
             "newest.position < release.position", "newest.position > release.position"),
            ("release replay skips positions undone by restore and applies the shared receipt expiry",
             "rtdb_tx::transact::require_retained_staging_release(release, retention, head.witnessed_lower())?;", "let _ = release;"),
            ("restoring clears pending stock and retains the release ledger",
             "Self { open: None, release_ledger: self.release_ledger.clone() }", "Self::EMPTY"),
            ("the closing record installs K6 before submission to the log",
             "writes.database.settle_erased_staging(writer_epoch, &mut write).await", "Ok(())"),
            ("a staging edit installs the custody tree with the directory and charge",
             "StagingRoot::new(directory, charge, releases, custody)", "StagingRoot::new(directory, charge, releases, None)"),
            ("the part's authenticated bytes must match its unit descriptor",
             "if &decoded.units() != part.units()", "if false"),
            ("a reopened staging body binds its storage class to the unit set",
             "(Some(root), None) if wire.protected_pages.is_empty()", "(Some(root), _) if wire.protected_pages.is_empty()"),
            ("staging reachability includes the unit custody tree",
             "self.release_ledger().into_iter().chain(self.unit_custody())", "self.release_ledger().into_iter()"),
            ("staging reachability includes the unit custody tree",
             "if !visit_tree_pages(pages, root, &mut visit).await? { return Ok(false); }",
             "let _ = root;"),
            ("both sides of a staging edit use the current root decoder",
             "StagingRoot::from_wire(wire.predecessor.ok_or_else(invalid)?)?,",
             "StagingRoot::EMPTY,"),
            ("both sides of a staging edit use the current root decoder",
             "StagingRoot::from_wire(wire.next.ok_or_else(invalid)?)?,",
             "StagingRoot::EMPTY,"),
            ("a publication manifest binds the cell range independently of the part name",
             "manifest.append(key.cell.0, &key.name, part);", "manifest.append(None, &key.name, part);"),
            ("the cell manifest starts in its own domain and returns the completed digest",
             'Self(Sha256::new_with_prefix(b"rtdb.tx/staged-publication/cell-manifest',
             'Self(Sha256::new_with_prefix(b"rtdb.tx/staged-publication/manifest'),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "header::frame(endpoints, name.len())", "header::frame(None, name.len())"),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "Scope::Home(tag) => self.0.update(tag)", "Scope::Home(tag) => self.0.update([0xff])"),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "self.0.update(last);", "self.0.update(start);"),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "self.0.update(length);", ""),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "self.0.update(name);", ""),
            ("Home and inclusive endpoints precede the length, exact name and part",
             "self.0.update(part);", ""),
            ("each staged row address must lie within the claimed cell range",
             "!scope.contains(cell)", "false"),
            ("Publish rechecks every opened part's cell range before preparing settlement",
             "            part.validate_publish_cell(snapshot, address.cell, &placements).map_err(|_| moved(PublicationMoveCause::Placement))?;\n", ""),
            ("publication commands use the ordered after-cut actor queue",
             "self.call_keyed(|reply| AfterCutControl::StagePart", "self.call_control(|reply| AfterCutControl::StagePart"),
            ("a request that the writer never answered says what is known of its key",
             "self.input.reserve().await.map_err(|_| self.unsent(asked::Asked::Write))?;", "self.input.reserve().await.map_err(|_| self.unsent(asked::Asked::Step))?;"),
            ("a request that the writer never answered says what is known of its key",
             "self.input.send(submission).await.map_err(|_| self.unsent(asked))?;", "self.input.send(submission).await.map_err(|_| no_writer())?;"),
            ("a request that the writer never answered says what is known of its key",
             "self.prepare_work(work)).await.map_err(uncompared)?;", "self.prepare_work(work)).await?;"),
            ("a request that the writer never answered says what is known of its key",
             "res = result => res.map_err(|_| lost(asked::Loss::Unanswered(asked::Asked::Write)))?,",
             "res = result => res.map_err(|_| no_writer())?,"),
            ("a request that the writer never answered says what is known of its key",
             "() = self.input.closed() => return Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),",
             "() = self.input.closed() => return Err(self.unsent(asked::Asked::Write)),"),
            ("a refusal in the place of the writer's keeps its doubt about the key",
             "binding_incomplete().in_place_of(&refusal)", "binding_incomplete()"),
            ("a refusal in the place of the writer's keeps its doubt about the key",
             "Err(ending) => Err(ending.in_place_of(&refusal)),", "Err(ending) => Err(ending),"),
            ("a refusal in the place of the writer's keeps its doubt about the key",
             "refused.with_key(rtdb_value::error::Key::Uncompared)", "refused"),
            ("a Stage, a Publish and an Abandon have a key",
             "self.call_keyed(|reply| AfterCutControl::AbandonParts", "self.call_after_cut(|reply| AfterCutControl::AbandonParts"),
            ("a Stage, a Publish and an Abandon have a key",
             "asked::keyed(reply, control, Submission::AfterCut)", "asked::boxed(reply, control, Submission::AfterCut)"),
            ("Stage judges the rights to a row before it tells of its units, whether or not one is closed",
             "        if units.is_empty() || visibility.writes_every_label() { return Ok(()); }", "        return Ok(());"),
            ("Stage asks the rights to every row that its units go with",
             "                if admitted { Ok(()) } else {", "                if true { Ok(()) } else {"),
            ("Stage asks the rights to every row that its units go with",
             "staged_step::stage_access(definition, label)", "staged_step::stage_access(definition, None)"),
            ("Stage asks the rights to every row that its units go with",
             "staged_step::StageAccess::Refused => false,", "staged_step::StageAccess::Refused => true,"),
            ("Stage asks the rights to every row that its units go with",
             "let stored = entity_rows(view, def, &write.key())?;", "let stored = Vec::new();"),
            ("Stage checks every staged unit against the ordered closure predicate",
             "staged_step::closed_reference((location, unit), erased_unit(view, unit))?",
             "staged_step::closed_reference((location, unit), Ok(false))?"),
            ("Stage checks every staged unit against the ordered closure predicate",
             "staged_step::closed_reference(unit, erased_unit(view, unit))?",
             "staged_step::closed_reference(unit, Ok(false))?"),
            ("Stage checks every staged unit against the ordered closure predicate",
             "return Err(crate::errors::staged_binding_closed(location, unit.clone()));",
             "return Err(Anomaly::erased(unit.clone()));"),
            ("the ordered writer supplies its staging stock to Stage",
             "let staging_limit = db.options.staging_stock_bytes;", "let staging_limit = u64::MAX;"),
            ("publication ingress checks the database and binds the ordinary writer",
             "u128::from_be_bytes(target.database.0)", "u128::from_be_bytes(serving.0)"),
            ("publication ingress checks the database and binds the ordinary writer",
             "let binding = self.bind_writer(asked).await.map_err(pre)?;", ""),
            ("publication ingress checks the database and binds the ordinary writer",
             "u128::from_be_bytes(serving.0), target.writer_epoch,", "u128::from_be_bytes(serving.0), None,"),
            ("publication checks the database name and bounds each stage key",
             "name_fits(target.database.len(), None)", "true"),
            ("publication checks the database name and bounds each stage key",
             "name_fits(key.name.len(), Some(rtdb_typed::model::MAX_KEY_BYTES))", "name_fits(key.name.len(), None)"),
            ("publication ingress checks the database and binds the ordinary writer",
             "if !is_asked(asked, binding.epoch.0) {", "if false {"),
            ("publication ingress checks a named Stage or Abandon scope around its writer lookup",
             "self.scope_at(scope_epoch).await?;\n        let writer = self.attachment().adapter_writer(&self.cancellation).await;",
             "let writer = self.attachment().adapter_writer(&self.cancellation).await;"),
            ("publication ingress checks a named Stage or Abandon scope around its writer lookup",
             "self.scope_at(scope_epoch).await?;\n        let writer = writer.map_err", "let writer = writer.map_err"),
            ("the staged body passes through the shared submit envelope before lowering",
             "native_step::publication_body(\n        request.expect_epochs.is_some(), request.require_keeper_quorum,",
             "native_step::publication_body(\n        request.expect_epochs.is_some(), false,"),
            ("the staged body passes through the shared submit envelope before lowering",
             "arm.condition.is_some(), arm.on_false.as_slice()", "arm.condition.is_none(), arm.on_false.as_slice()"),
            ("the staged body passes through the shared submit envelope before lowering",
             "let on_false = lower_mutations(edits, &rows)?;", "let on_false = lower_mutations(&request.mutations, &rows)?;"),
            ("the staged body passes through the shared submit envelope before lowering",
             "if request.fence_lineage.is_some() {", "if false {"),
            ("the staged body passes through the shared submit envelope before lowering",
             "append::framing(request, wire_bytes, AppendMode::PublicationPart)?.bytes", "wire_bytes"),
            ("the staged body passes through the shared submit envelope before lowering",
             "    let append_bytes = append::framing(request, wire_bytes, AppendMode::PublicationPart)?.bytes;",
             "    let append_bytes = append::framing(request, wire_bytes, AppendMode::Submission)?.bytes;"),
            ("hosted Stage dispatches and echoes the admitted lease after checking every guard",
             "StageLease::Requested { until: Timestamp(until) }", "StageLease::Requested { until: Timestamp(0) }"),
            ("hosted Stage dispatches and echoes the admitted lease after checking every guard",
             "part.all_guards().filter_map(|guard| guard.predicate()).any(|predicate| predicate.every_place())", "false"),
            ("hosted Stage refuses erasure before queueing",
             "if part.carries_erasure() {", "if false {"),
            ("Submit ingress selects the submission envelope",
             "append::framing(request, wire_bytes, AppendMode::Submission)",
             "append::framing(request, wire_bytes, AppendMode::PublicationPart)"),
            ("only a staged false arm may omit its condition while keeping its mutation charge",
             "alternative.map_or(0, |alt| alt.on_false.len()),", "0,"),
            ("only a staged false arm may omit its condition while keeping its mutation charge",
             "AppendMode::PublicationPart), alternative.on_false.len()", "AppendMode::PublicationPart), 1"),
            ("only a staged false arm may omit its condition while keeping its mutation charge",
             "arm_observations(request).count(),", "0,"),
            ("the append charge includes every kind of choice and both holder populations",
             "tuple.final_holders.len()", "0"),
            ("ordinary counter mutations validate their own ordered bindings and conditions reject bindings",
             "ordered_bindings(bindings, mutation_index)?;", "ordered_bindings(bindings, 0)?;"),
            ("ordinary counter mutations validate their own ordered bindings and conditions reject bindings",
             "Ok(proto::Overflow::Refuse), add.bindings.len(),", "Ok(proto::Overflow::Refuse), 0,"),
            ("only a staged false arm may omit its condition while keeping its mutation charge",
             "mutations(&alternative.on_false, &mut budget)?;", ""),
            ("hosted Publish names the requested epoch for ordering and checks the serving epoch for disclosure",
             "pin_settlement(ended.leaves_open(), ended, &retry_key)?", "pin_settlement(false, ended, &retry_key)?"),
            ("hosted Publish names the requested epoch for ordering and checks the serving epoch for disclosure",
             "if self.key_applied(&change, key).await {", "if false {"),
            ("hosted Publish names the requested epoch for ordering and checks the serving epoch for disclosure",
             "self.publish_scope(writer.epoch.0).await?;", "self.publish_scope(epoch).await?;"),
            ("hosted Publish names the requested epoch for ordering and checks the serving epoch for disclosure",
             "append_as(&change, &writer, epoch), submit_grant(&self.principal)",
             "append_as(&change, &writer, writer.epoch.0), submit_grant(&self.principal)"),
            ("hosted Publish names the requested epoch for ordering and checks the serving epoch for disclosure",
             "self.publish_scope(writer.epoch.0).await.map_err(WriteStatus::unsettled)?;\n        self.check_reader_authority().await.map_err(left_open)?;",
             "self.check_reader_authority().await.map_err(left_open)?;"),
            ("hosted Publish bounds and admits the terminal part before queueing it with the manifest",
             "lower_part(Verb::Publish, target, part, wire_bytes, memory)", "lower_part(Verb::Publish, target, part, 0, memory)"),
            ("hosted Publish bounds and admits the terminal part before queueing it with the manifest",
             "id, manifest, terminal.as_ref(), within", "id, manifest, None, within"),
            ("hosted Publish bounds and admits the terminal part before queueing it with the manifest",
             "Some(request_digest), requirement,", "Some(request_digest), Default::default(),"),
            ("hosted Publish forwards the admitted terminal part unchanged to the writer",
             "self.writes.publish_publication_with_edep(admission, requirement, id, manifest, terminal.cloned(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader)",
             "self.writes.publish_publication_with_edep(admission, requirement, id, manifest, None, within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader)"),
            ("hosted Publish forwards the admitted terminal part unchanged through the serving attachment",
             "self.handle.publish_publication(\n            admission, requirement, id, manifest, terminal, within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader,\n        )",
             "self.handle.publish_publication(\n            admission, requirement, id, manifest, None, within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader,\n        )"),
            ("a cancelled write of the adapter keeps its outcome open",
             "ok_or_else(|| interrupted().with_prior_use_unknown())?", "ok_or_else(interrupted)?"),
            ("the retained Publish intent distinguishes an absent terminal part and commits the exact body",
             "digest.update([u8::from(tail.is_some())]);", "digest.update([0]);"),
            ("the retained Publish intent distinguishes an absent terminal part and commits the exact body",
             "digest.update(Sha256::digest(tail.encode()));", "digest.update([0; 32]);"),
            ("queued publication checks both the bound epoch and grant expiry",
             "self.require_grant_unexpired(expiry)?;\n                Ok(TransactionOrder::Granted { epoch, expiry, erases })",
             "Ok(TransactionOrder::Granted { epoch, expiry, erases })"),
            ("queued publication checks both the bound epoch and grant expiry",
             "                self.write_view().require_adapter_epoch(admission.writer.epoch)?;\n", ""),
            ("staging reachability follows the authenticated directory's part references",
             "let part = StagingPartRef::decode(&row.value)?;", ""),
            ("protected staged page inventory needs no payload key",
             "if !visit(Reached { key: ObjectKey::new(chunk.object_key())?, recorded })", "if false"),
            ("current roots protect staging while historical birth roots exclude it",
             "if follow != Names::Birth {\n                if !BoundedCatalog::visit_staging_objects",
             "if follow == Names::Birth {\n                if !BoundedCatalog::visit_staging_objects"),
            ("checkpoint retirement compares the old and new staging graphs",
             "into.retired.extend(old.difference(&new).cloned());", ""),
            ("the staging keyring publishes before ordering the root edit",
             "pages.finish().await?;\n            self.commit_staging_root(",
             "self.commit_staging_root("),
            ("Abandon publishes its keyring before ordering its release",
              "        pages.finish().await?;\n        self.commit_staging_root(admission, id, edit.at_stage_decision(at, None)?, StagingRootInstall::Abandon).await?;",
             "        self.commit_staging_root(admission, id, edit.at_stage_decision(at, None)?, StagingRootInstall::Abandon).await?;"),
            ("staging root installation rechecks publication admission before append",
             "let order = self.begin_publication(admission, id).await?;\n        let staging_limit = match install",
             "let order = TransactionOrder::Local;\n        let staging_limit = match install"),
            ("a protected Stage checks closures before allocation and again at installation",
             "self.require_staging_units_open(&staged_units).await?;\n        self.require_open_key(id, None).await?;",
             "self.require_open_key(id, None).await?;"),
            ("a protected Stage checks closures before allocation and again at installation",
             "            StagingRootInstall::Stage { units, staging_limit, manifest, .. } => {\n                self.require_staging_units_open(units).await?;\n", "            StagingRootInstall::Stage { units, staging_limit, manifest, .. } => {\n"),
            ("a protected Stage checks closures before allocation and again at installation",
             "if units.is_empty() { return Ok(()); }\n        self.erasure_work().refresh_ledgers_now().await?;",
             "if units.is_empty() { return Ok(()); }\n        self.erasure_work().refresh_ledgers().await?;"),
            ("a tail claim protects each stage allocation before its sealed upload",
             "records.claim_log_tail(self.database, self.next, std::slice::from_ref(&key)).await?;",
             ""),
            ("protected payload keys are registered before uploading sealed pages",
             "records.claim_staged_payload(\n                self.database, StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() },\n            ).await?;", ""),
            ("protected payload keys are registered before uploading sealed pages",
             "StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() }", "StagedPayloadKey { address, epoch: self.epoch, seal, units: ProtectedUnits::new(Default::default()).unwrap() }"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "let authority = self.flush_read().settled_authority()?.ok_or_else(no_writer)?;\n        let _ = self.flush_read().policy_head(authority).await?;", "let authority = self.authority()?;"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "lets_payload_go(payload.epoch, epoch, held.as_ref().is_none_or(|held| held.contains(&payload.address)))",
             "lets_payload_go(payload.epoch, u64::MAX, held.as_ref().is_none_or(|held| held.contains(&payload.address)))"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "lets_payload_go(payload.epoch, epoch, held.as_ref().is_none_or(|held| held.contains(&payload.address)))",
             "lets_payload_go(payload.epoch, epoch, false)"),
            ("a failure of a publication is told as final only as the verified step says",
             "failed(error.effect(), error)", "Outcome::NotDone(error)"),
            ("a failure of a publication is told as final only as the verified step says",
             "let write = after_release_lookup(&error.kind);", "let write = rtdb_value::ending::WriteState::NotSent;"),
            ("a failure of a publication is told as final only as the verified step says",
             "after_order(&error.kind, rechecked)", "after_order(&error.kind, false)"),
            ("a root is published on the mark of its own database, over the state it was prepared for, and again only as it was",
             "answers_for(told.database() == database, told.through(), through)", "answers_for(true, told.through(), through)"),
            ("a root is published on the mark of its own database, over the state it was prepared for, and again only as it was",
             "same_fold: existing.fold == image.fold,", "same_fold: true,"),
            ("a root is published on the mark of its own database, over the state it was prepared for, and again only as it was",
             "Self::predecessor(state) == self.previous,", "true,"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "held = Some(root.protected_payloads(&reader).await?);", "held = Some(BTreeSet::new());"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "if payload.seal.lineage != lineage {", "if false {"),
            ("only a settled root can release an unheld staged payload at or below the writer epoch",
             "authority.epoch.0, self.options.units.lineage(), &root, &time).await", "u64::MAX, self.options.units.lineage(), &root, &time).await"),
            ("an erased staged part is removed from the ordered root before puncture",
             "write.decision = Some(writer.pipeline.settle_erased_staging(write.version.0, decision, edit)?);",
             "write.decision = Some(decision);"),
            ("staged payload custody survives until the puncture has settled in both regions",
             "self.witness_retirement(database, &[LeaseScope::Unbounded], time).await?;\n        delete_missing_ok(self.store, &key).await",
             "delete_missing_ok(self.store, &key).await?;\n        self.witness_retirement(database, &[LeaseScope::Unbounded], time).await"),
            ("staged payload custody survives until the puncture has settled in both regions",
             "self.store.puncture_object(&object, payload.seal).await?;", ""),
            ("staged payload custody survives until the puncture has settled in both regions",
             "if !is_gone(Cut::Object, regions(self.store.keys().settle(ring).await?)) {", "if false {"),
            ("staged payload custody survives until the puncture has settled in both regions",
             "BeforeCut::Retry => return Err(unavailable()),", "BeforeCut::Retry => {}"),
            ("staged payload custody survives until the puncture has settled in both regions",
             "match before_cut(regions(self.store.keys().settle(ring).await?)) {", "match BeforeCut::Done {"),
            ("staged payload custody survives until the puncture has settled in both regions",
             "if !is_gone(Cut::Object,", "if !is_gone(Cut::Family,"),
            ("regional key observations retain their meaning for late and staged payloads",
             "KeyringRegions::Behind => Regions::Behind,", "KeyringRegions::Behind => Regions::Retired,"),
            ("an acknowledged abandonment retires keys from the installed root even on retry",
             "Ask::Retire => db.retire_staged_payload_keys().await.map(|()| Told::Done),", "Ask::Retire => Ok(Told::Done),"),
            ("a unit erase retires closed staging before it publishes its ledger entry",
             "self.retire_staged_payload_keys().await?;\n                self.erasure().write_owed_ledger_entry", "self.erasure().write_owed_ledger_entry"),
            ("the part descriptor authenticates and charges its decision fold set",
             "decision_fold_set.as_ref(), true,", "None, true,"),
            ("the part descriptor authenticates and charges its decision fold set",
             "part.decision_fold_set = decision_fold_set;", ""),
            ("the fold set retains the mark and exact folded copies above it",
             "let copies = closures.into_iter().filter(|&at| fold_evidence::separate(database_mark, at)).collect();", "let copies = BTreeSet::new();"),
            ("the fold set retains the mark and exact folded copies above it",
             " || self.copies.contains(&at)", ""),
            ("the staging stock admits growth before writing a part's body",
             "revise(root.charged_bytes(), old_charge, charge, limit)", "revise(root.charged_bytes(), old_charge, 0, limit)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_staged_closure_capture_uses_the_installed_codec_and_exact_copies(self):
        for law, original, mutant in (
            ("the fold set retains the mark and exact folded copies above it",
             "let copies = closures.into_iter().filter(|&at| fold_evidence::separate(database_mark, at)).collect();",
             "let copies = closures.into_iter().collect();"),
            ("the fold set retains the mark and exact folded copies above it",
             "!fold_evidence::ordered_issuers(&lineage.0)", "false"),
            ("the fold set writes every admitted prefix and copy",
             "fold_evidence::write_prefix(database, through)", "fold_evidence::write_prefix(database, None)"),
            ("the fold set writes every admitted prefix and copy",
             "copies: self.copies.iter().copied().collect()", "copies: Vec::new()"),
            ("the fold set validates copies and issuers before collection",
             "fold_evidence::canonical(wire.database_mark, &wire.copies)", "fold_evidence::canonical(None, &wire.copies)"),
            ("the fold set validates copies and issuers before collection",
             "fold_evidence::read_prefix(prefix.database, prefix.through)", "fold_evidence::read_prefix(prefix.database, None)"),
            ("the fold set validates copies and issuers before collection",
             "!fold_evidence::ordered_issuers(&lineage)", "false"),
        ):
            self.check_rejected_replacements("staged-publication", law, original, (mutant,))
        self.check_forbidden_replacements(
            "staged-publication", "no write of the adapter is cancelled as one that was not applied",
            "self.serve_keyed(cancellation, self.handle.abandon_publication(admission, id, manifest)).await",
            ("cancellation.run_until_cancelled(self.handle.abandon_publication(admission, id, manifest)).await.ok_or_else(interrupted)?",))

    def test_scoped_erasure_removes_staged_unit_custody(self):
        shell = "staged-publication"
        for law, original, replacement in (
            ("scoped erasure confirms each reverse hit in the directory before releasing it",
             "matches.entry(key).or_default().insert(unit);", "matches.entry(key).or_default();"),
            ("a lapse and an erase take a whole publication and close its key in the same edit",
             "        edit.next = edit.next.with_releases(self.record_releases(root, records).await?);\n", ""),
            ("a lapse and an erase take a whole publication and close its key in the same edit",
             "release_fact(manifest(&parts), released, position, decided_at, disposition)?",
             "release_fact(manifest(&parts), 0, position, decided_at, disposition)?"),
            ("a lapse closes the key under its own name",
             "self.close_publications(root, over, position, decided_at, StagingDisposition::Lapsed)",
             "self.close_publications(root, over, position, decided_at, StagingDisposition::Abandoned)"),
            ("a release that no caller made stands through a restore",
             "if !release_stands(by_caller, head.undone_restore(position).is_some())", "if head.undone_restore(position).is_some()"),
            ("scoped erasure confirms each reverse hit in the directory before releasing it",
             "if !indexed.is_subset(part.units()) {", "if false {"),
            ("scoped erasure closes the whole publication of each erased part in one edit",
             "StagingRootEdit::new(predecessor.clone(), edit.next)",
             "StagingRootEdit::new(predecessor.clone(), edit.next.with_releases(None))"),
            ("retiring a staging leaf releases its stock and all its reverse entries together",
             "retire(root.charged_bytes(), &charges)", "retire(root.charged_bytes(), &[])"),
            ("retiring a staging leaf releases its stock and all its reverse entries together",
             "            custody.extend(part.units().iter().map(|unit| custody_key(*unit, &key)));\n", ""),
            ("retiring a staging leaf releases its stock and all its reverse entries together",
             "if !keys.insert(key) {", "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "scoped erasure opens no staged body while preparing removal",
            "            closing.insert(receipt_key.to_vec());",
            ("            self.read_body(&part).await?;\n            closing.insert(receipt_key.to_vec());",),
        )

    def test_staged_guard_prefix_only_restricts_the_change_suffix(self):
        shell = "staged-publication"
        for law, original, replacement in (
            ("Stage charges and persists the checked guard prefix on its part leaf",
             "!units.is_empty(), unchanged_prefix.as_ref(),", "!units.is_empty(), None,"),
            ("the protected page charge uses the canonical reference count",
             "matches!(self.body, PartBody::Protected { .. })", "false"),
            ("the protected page charge uses the canonical reference count",
             "fold.map(|f| f.wire().encoded_len() as u64)", "None"),
            ("Stage charges and persists the checked guard prefix on its part leaf",
             "part.unchanged_prefix = unchanged_prefix;", ""),
            ("Publish passes the verified parts' own guard prefixes to the joint judge",
             ".reuse_staged_guards(prefixes)?", ".reuse_staged_guards([])?"),
            ("a staged prefix certifies only guards that passed through the staged predecessor",
             ".is_some_and(|in_window| !in_window || !predicate.matches(row))", ".is_some()"),
            ("a staged prefix certifies only guards that passed through the staged predecessor",
             "changes.expiring.len(), changes.redacted.is_some()", "changes.expiring.len(), false"),
            ("a staged prefix certifies only guards that passed through the staged predecessor",
             "changes.wholesale.is_some(), changes.expiring.len()", "false, 0"),
            ("a staged prefix certifies only guards that passed through the staged predecessor",
             "staged_step::all_clear(&changes.images,", "staged_step::all_clear(&changes.images[..0],"),
            ("a staged prefix certifies only guards that passed through the staged predecessor",
             "through, mask: view.head.snapshot().lineage_erasures().read_fingerprint(), guards, absent_guards,",
             "through, mask: [0; 32], guards, absent_guards,"),
            ("a usable staged prefix keeps the original basis and restricts only the candidate-key scan",
             "&& mask == view.head.snapshot().lineage_erasures().read_fingerprint()", ""),
            ("a usable staged prefix keeps the original basis and restricts only the candidate-key scan",
             "rows_step::prefix_span(since.0, through, view.cut.basis.position(), prefix_eligible(view, defined))",
             "rows_step::prefix_span(through, through, view.cut.basis.position(), true)"),
            ("a usable staged prefix keeps the original basis and restricts only the candidate-key scan",
             "place_changes_after(view, defined, predicate, Version(basis), Version(suffix), commit)?",
             "place_changes_after(view, defined, predicate, Version(suffix), Version(suffix), commit)?"),
            ("a usable staged prefix keeps the original basis and restricts only the candidate-key scan",
             "Ok(changes) if changes.wholesale.is_none() => return Ok(Ok(changes)),",
             "Ok(changes) => return Ok(Ok(changes)),"),
            ("a usable staged prefix keeps the original basis and restricts only the candidate-key scan",
             "changed_rows(view, &def.table, predicate, changed_after)?",
             "changed_rows(view, &def.table, predicate, since)?"),
            ("Stage certifies only a proven absence on its local public non-expiring definition",
             "&& staged_step::all_clear(&sought_rows(view, def, predicate)?, |row| !predicate.matches(row))", ""),
            ("Stage certifies only a proven absence on its local public non-expiring definition",
             "absent_guards.insert(u32::try_from(index).map_err(|_| invalid_record())?);", "absent_guards.insert(0);"),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "|| mask != view.head.snapshot().lineage_erasures().read_fingerprint()", ""),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "view.meta().restored_after(through)", "false"),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "definition_at_or_before(view, &table, through)", "true"),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "|| change_basis_time(view, &table, Version(through))?.is_err()", ""),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "let keys = changed_rows(view, &predicate.table, predicate, Version(through))?;",
             "let keys = changed_rows(view, &predicate.table, predicate, Version(0))?;"),
            ("present unchanged preserves the receipt seek",
             "if predicate.valid.is_present() => None,", "if predicate.valid.is_present() => request.staged_absent.get(predicate),"),
            ("an invalidated absence prefix uses the ordinary range judge",
             "staged_absence_rows(view, def, predicate, prefix)?", "staged_absence_rows(view, def, predicate, None)?"),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "prefix else { return sought_rows(view, defined, predicate); };", "prefix else { return Ok(Vec::new()); };"),
            ("a certified absence reads only changed keys while its prerequisites still hold",
             "        return sought_rows(view, defined, predicate);", "        return Ok(Vec::new());"),
            ("a checked absence ordinal can only certify its corresponding range guard",
             "if predicate.pinned_keys().is_some() { return Err(invalid_record()); }", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_stage_registration_keeps_the_subject_and_cell_of_each_eligible_row(self):
        shell = "staged-publication"
        for law, original, replacement in (
            ("Stage registers newly carried units in both arms and condition creates",
             "fn ops(&self) -> impl Iterator<Item = &Mutation> {\n        self.primary.iter().chain(&self.on_false)",
             "fn ops(&self) -> impl Iterator<Item = &Mutation> {\n        self.primary.iter()"),
            ("Stage registers newly carried units in both arms and condition creates",
             "Mutation::Put { row, .. } => units.extend(row.units.iter().cloned()),",
             "Mutation::Put { .. } => {},"),
            ("Stage registers newly carried units in both arms and condition creates",
             "Mutation::PutBound { row, .. } => {\n                    units.extend(row.units.iter().cloned());", "Mutation::PutBound { row, .. } => {"),
            ("Stage registers newly carried units in both arms and condition creates",
             "units.extend(op.binding_refs().iter().map(|binding| binding.intent.unit().bytes()));", ""),
            ("the staging directory includes every sealed proposal in its protected unit set",
             "units.extend(self.stage_binding_refs().map(|(_, binding)| binding.intent.unit().bytes()));", ""),
            ("the staging directory includes every sealed proposal in its protected unit set",
             "op.binding_refs().iter().enumerate().map(move |(index, binding)|",
             "op.binding_refs().iter().take(1).enumerate().map(move |(index, binding)|"),
            ("each carrier supplies all its original references to Submit and Stage",
             "Self::PutBound { bindings, .. } | Self::Add(BoundedAdd { bindings, .. }) => bindings,", "Self::PutBound { bindings, .. } | Self::Add(BoundedAdd { bindings, .. }) => & bindings[..1],"),
            ("Stage registers newly carried units in both arms and condition creates",
             "        for add in self.condition_adds() {\n            units.extend(add.units_on_create.iter().cloned());\n        }\n", ""),
            ("Stage registers newly carried units in both arms and condition creates",
             "if self.carries_erasure() {", "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_saturating_adds_read_the_right_state_and_record_every_result(self):
        shell = "saturating-adds"
        select = "a bounded add's headroom and refusal read the evolving state"
        record = "every selected bounded add records its result, including a zero delta, before its write"
        for law, original, replacement in (
            (select, "let current = with_row_key(&add.place, &add.id, |key| overlay.row(&add.table, key))?;\n",
             "let current = with_row_key(&add.place, &add.id, |key| view.row(&add.table, key))?;\n"),
            (select, "Overflow::Clamp => bounded_add::clamped(before, add.delta, add.min, add.max),",
             "Overflow::Clamp => bounded_add::clamped(0, add.delta, add.min, add.max),"),
            (record, "                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta });",
             "                if delta != 0 { adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta }); }"),
            ("inverted bounds are refused",
             "    if add.min > add.max { return Err(Refusal::CounterBound { mutation }); }\n    if add.expires",
             "    if add.expires"),
            ("inverted bounds are refused",
             "checked_add(&def, add, mutation)?;\n                let column = overlay.label_column(&add.table);",
             "\n                let column = overlay.label_column(&add.table);"),
            ("a decoded frame keeps ordered results",
             "\n                    || !adds.is_sorted_by(|left, right| left.mutation_ordinal < right.mutation_ordinal)", ""),
            ("replay returns the committed frame's recorded results",
             "adds: adds.clone(), row_deadlines: row_deadlines.clone(),",
             "adds: Vec::new(), row_deadlines: row_deadlines.clone(),"),
            ("replay returns the committed frame's recorded results",
             "condition_adds: condition_adds.clone(),", "condition_adds: Vec::new(),"),
            ("the selected successful condition records every delta by group ordinal",
             "condition_adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: add.delta });",
             "condition_adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: 0 });"),
            ("only the primary branch runs the add condition",
             "(Branch::Primary, Some(Condition::Adds(group))) => group.adds(),",
             "(_, Some(Condition::Adds(group))) => group.adds(),"),
            ("recorded condition deltas agree with every member of the authenticated condition",
             ".len() != results.len() || writes.len() < condition.len()", ".len() > results.len() || writes.len() < condition.len()"),
            ("recorded condition deltas agree with every member of the authenticated condition",
             "result.effective_delta != add.delta", "result.effective_delta > add.delta"),
            ("a condition refusal addresses the group and keeps that site when the selected arm is attached",
             "conditional_adds(view, group).map_err(|cause| cause.at(SubmitSite::Condition))?",
             "conditional_adds(view, group)?"),
            ("a condition refusal addresses the group and keeps that site when the selected arm is attached",
             "            if condition.is_empty() { cause } else { cause.at(SubmitSite::Condition) }\n",
             "            cause\n"),
            ("an already located or protected-row refusal keeps its original disclosure",
             "Self::At { .. } | Self::ProtectedRowUnreadable | Self::StoredContradiction { .. } | Self::BoundUnread { .. } => self,",
             "Self::At { .. } | Self::BoundUnread { .. } => self,"),
            ("the public submission reply carries the refusal site alongside the existing reason",
             "refusal_site = site.map(|site| site as i32);", "refusal_site = None;"),
            ("the public submission reply carries the refusal site alongside the existing reason",
             "refusal_evidence = evidence;", "refusal_evidence = None;"),
            ("the public submission reply carries the refusal site alongside the existing reason",
             "verdict, recorded_at, (effect, appended_nothing),", "verdict, recorded_at, (effect, false),"),
            ("the public submission reply carries the refusal site alongside the existing reason",
             "data::recorded_refusal(&cut, &database)?;", ""),
            ("the public submission reply carries the refusal site alongside the existing reason",
             "refusal_answer(recorded_at)", "Answer::Refused"),
            ("a counter created from zero starts with its supplied erasure units",
             "units: add.units_on_create.clone(),", "units: Default::default(),"),
            ("counter creation units are included in unit closure prefetch for either arm and the condition",
             "condition_adds.iter().flat_map(|add| add.units_on_create.iter().cloned()).collect()",
             "BTreeSet::new()"),
            ("counter creation units are included in unit closure prefetch for either arm and the condition",
             "Mutation::Add(add) => units.extend(add.units_on_create.iter().cloned()),",
             "Mutation::Add(_) => {}"),
            ("counter creation units are included in unit closure prefetch for either arm and the condition",
             "new_units(self.all_ops(), self.selected_adds(Branch::Primary))",
             "new_units(self.ops.iter(), &[])"),
            ("condition bounds read the predecessor and the resulting writes compose within each row",
             "match edited {", "match live {"),
            ("the row that an add creates fills the gap between the live slices of the row, as the mutations before the add leave them",
             ".iter().filter(|row| row.live_at(self.time)).map(|row| row.valid)", ".iter().map(|row| row.valid)"),
            ("the row that an add creates fills the gap between the live slices of the row, as the mutations before the add leave them",
             "judged.free_span(&def, || overlay.slices(&add.table,", "judged.free_span(&def, || view.versions(&add.table,"),
            ("condition bounds read the predecessor and the resulting writes compose within each row",
             "let opening = view.row(def, &entry.key().1)?;", "let opening = overlay.row(def, &entry.key().1)?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_expired_row_is_absent_to_every_read_and_decision_and_no_write_lands_one(self):
        shell = "row-expiry"
        for law, original, replacement in (
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             "judged.require_label(overlay.label_column(table), row)?;", ""),
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             "judged.require_row_write(column, row)?;\n                        intervals", "intervals"),
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             "intervals.insert(overlap);", "intervals.insert(valid);"),
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             ".filter(|row| row.live_at(identity.time.0))", ".filter(|_| true)"),
            ("a put is judged on the label of the row it writes and of each version it replaces",
             "                judged.require_replaced_writes(column, &row, || Ok(overlay.slices(table, &row.key())?.into_owned()))?;\n", ""),
            ("a replaced version is judged unless its label is that of the put or every label is the caller's",
             "column == crate::model::PLACE) || self.visibility.writes_every_label()", "column == crate::model::PLACE) || !self.visibility.writes_every_label()"),
            ("a change to a definition needs a caller that may write every label",
             "Mutation::PrepareIndex { def, .. } => {\n                judged.require_change(Written::EveryRow)?;\n",
             "Mutation::PrepareIndex { def, .. } => {\n"),
            ("a change to a definition needs a caller that may write every label",
             "return Err(Refusal::InvalidMutation { mutation }); }\n                judged.require_change(Written::EveryRow)?;\n",
             "return Err(Refusal::InvalidMutation { mutation }); }\n"),
            ("an edit of a row deadline is judged on the row that the deadline ends",
             "        judged.require_ended_writes(column, ended, || Ok(overlay.slices(&table, &key.bytes)?.into_owned()))?;\n",
             ""),
            ("an edit of a row deadline is judged on the row that the deadline ends",
             "    for edit in &row_deadlines {",
             "    for edit in row_deadlines.iter().filter(|edit| edit.armed.is_some()) {"),
            ("a removal is judged on the label of each version that it ends",
             "judged.require_ended_writes(column, valid.at(identity.time.0), || Ok(overlay.slices(table, &key)?.into_owned()))?;",
             ""),
            ("an ended version is judged unless its table has no label or every label is the caller's",
             "if column.is_none() || self.visibility.writes_every_label()",
             "if column.is_some() || self.visibility.writes_every_label()"),
            ("an arm with no writes or results validates at the predecessor",
             "&& writes.is_empty() && adds.is_empty() && row_deadlines.is_empty() && cancelled.is_empty() && erasures.is_empty()",
             "&& writes.is_empty()"),
            ("an interval delete ends a deadline only if it covers the commit instant",
             "            Write::Delete { table, key, valid, .. } if !valid.at(self.commit_time).contains(self.commit_time) =>\n                (table, Cow::Borrowed(key.as_slice()), Takes::Evidence, &[][..]),\n",
             ""),
            ("a write that leaves its row names the deadlines of it that had ended",
             "Write::Put { table, row } => (table, Cow::Owned(row.key()), Takes::Evidence, &[][..]),",
             "Write::Put { .. } => return Ok(()),"),
            ("replay compares a bounded delete with the selected arm at its assigned time",
             ".is_some_and(|requested| requested.intersection(valid) == Some(valid))",
             ".is_some_and(|requested| requested.overlaps(valid))"),
            ("a row is live strictly before its expiry and always without one, by one rule",
             "Some(end) => end > at,", "Some(end) => end >= at,"),
            ("a row is live strictly before its expiry and always without one, by one rule",
             "Some(end) => end > at,\n        None => true,", "Some(end) => end > at,\n        None => false,"),
            ("a row's liveness is the one expiry rule",
             "pub fn live_at(&self, at: i64) -> bool { expiry_live_at(self.expires, at) }",
             "pub fn live_at(&self, at: i64) -> bool { expiry_live_at(None, at) }"),
            ("the opening selects the assigned slice and checks its live label before returning it",
             "let row = stored.filter(|row| row.live_at(self.time));", "let row = stored;"),
            ("the opening selects the assigned slice and checks its live label before returning it",
             "|row| Ok(row.live_at(self.time) && selected(row)?))", "|row| Ok(selected(row)?))"),
            ("the judge's view is at the batch's assigned time",
             "let judged = AtCommit { view, visibility, work, generations, time: time.0 };", "let judged = AtCommit { view, visibility, work, generations, time: observed.0 };"),
            ("the overlay shares the opening slice and liveness rules with its own effective label",
             ("let stored = self.stored(table, key)?;\n"
              "        self.view.live_row(self.label_column(table), stored)"), ("let stored = self.stored(table, key)?;\n"
                                                                                    "        Ok(stored)")),
            ("an unchanged guard conflicts at the head with a matching row expired since its basis",
             "expiring: &expiring,", "expiring: &[],"),
            ("an unchanged guard conflicts at the head with a matching row expired since its basis",
             "                    redacted,\n", "                    redacted: None,\n"),
            ("an unchanged guard conflicts at the head with a matching row expired since its basis",
             "Ok(conflict.map(Version))",
             "Ok(None)"),
            ("an unchanged guard's question is asked at the read's present and the commit's time",
             "unchanged::Question::at(predicate.valid.present(), view.time)", "unchanged::Question::at(None, view.time)"),
            ("an unchanged guard conflicts at the head with a matching row expired since its basis",
             "expires: row.expires, admitted:", "expires: None, admitted:"),
            ("the mounted counter step distinguishes absence from a live row without a deadline",
             "judge_step::counter_expiry(live.map(|row| row.expires), requested)", "judge_step::counter_expiry(live.and_then(|row| row.expires.map(Some)), requested)"),
            ("an add writes its row expiring at its resulting expiry", "    row.expires = expires;\n", ""),
            ("an add's expiry is admitted only in a table with a lifetime",
             "if add.expires.is_some() && !def.expires { return Err(Refusal::InvalidMutation { mutation }); }", ""),
            ("a missing opening tests each request before combining output deadlines and continues after false",
             "unexpired: expiry_live_at(add.expires, view.time), accepted,", "unexpired: true, accepted,"),
            ("a put already expired at the commit refuses Expired",
             "if !row.live_at(identity.time.0) { return Err(Refusal::Expired { mutation }); }", ""),
            ("an add whose row would be expired at the commit refuses Expired",
             "if !expiry_live_at(expires, identity.time.0) { return Err(Refusal::Expired { mutation }); }", ""),
            ("an unchanged guard's changes carry the shown rows that ended between its basis and the commit",
             "changes.expiring = rows_that_expired(view, defined, predicate, after, commit)?;", ""),
            ("the rows that ended since a basis are sought from its clock up to the commit",
             "expiring_keys(view, &defined.def.table, predicate, clock, Some(commit))?",
             "expiring_keys(view, &defined.def.table, predicate, commit, None)?"),
            ("every expiry range uses the predicate and both decision bounds",
             "step::scan_bounds(sought_ends(after.0, through))", "step::scan_bounds(sought_ends(after.0, None))"),
            ("a selected expiry contributes its exact address or refuses the read",
             "ends_in(expires, after.0, through).then(|| predicate.admits_place(&place))", "Some(true)"),
            ("a selected expiry contributes its exact address or refuses the read",
             "step::entry_plan(admitted, place.len(), id.len())", "step::entry_plan(admitted, id.len(), place.len())"),
            ("a selected expiry contributes its exact address or refuses the read",
             "step::take_address(plan, place, id).map_err(|()| invalid_record())?", "step::take_address(plan, place, id).ok().flatten()"),
            ("the rows that can end a witness are live at its basis",
             "typed::ends_by_time(row.expires, live_at.0)", "row.expires.is_some()"),
            ("the rows that can end a witness are live at its basis",
             ".filter(|event| basis.is_none_or(|basis| !event_after(event, basis)));", ".filter(|event| event.system_from <= live_at);"),
            ("a typed change read drops a row expired at its batch's time",
             "let shown = visible && selects(after) && row(after).live_at(at);", "let shown = visible && selects(after);"),
            ("the hosted change projection takes its batch time from the touch position",
             "row.shared_selection(touch.visible, time.0, def.map(|def| &def.def), touch.origin)", "row.shared_selection(touch.visible, 0, def.map(|def| &def.def), touch.origin)"),
            ("the hosted change projection takes its batch time from the touch position",
             "times.get(&touch.at).ok_or_else(incomplete)?", "times.get(&read.after).ok_or_else(incomplete)?"),
            ("a before image must also be live at the batch's time",
             "self.before.retain(|image| row(image).live_at(at));\n", ""),
            ("a put that leaves a selection ends a selected image that expired unswept",
             "let ended = !self.before.is_empty();", "let ended = false;"),
            ("a typed read answers only rows live at its evaluation time",
             "let put = put.filter(|(row, _)| live_at.is_none_or(|at| row.live_at(at.0)));\n", ""),
            ("a typed read answers only rows live at its evaluation time",
             "timeline.take(timeline_edit(header, put.is_some())).into_iter().peekable()", "timeline.take(timeline_edit(header, true)).into_iter().peekable()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_no_deadline_is_armed_on_an_absent_row(self):
        shell = "row-lifetime"
        for law, original, replacement in (
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "if !present { return Err(Refusal::RowAbsent { mutation: edit.mutation_ordinal as usize }); }", ""),
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "Some(table) => overlay.row(&table, &key.bytes)?.is_some(),", "Some(table) => overlay.stored(&table, &key.bytes)?.is_some(),"),
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "            None => false,\n        };\n        if !present", "            None => true,\n        };\n        if !present"),
            ("the batch's overlay answers a row only live at the commit's time",
             ("let stored = self.stored(table, key)?;\n"
              "        self.view.live_row(self.label_column(table), stored)"), ("let stored = self.stored(table, key)?;\n"
                                                                                    "        Ok(stored)")),
            ("an absent row is refused on the wire as RowAbsent naming the edit",
             "tx::Refusal::RowAbsent { mutation } => Reason::RowAbsent(refusal::RowAbsent { mutation_index: index(mutation) }),",
             "tx::Refusal::RowAbsent { .. } => Reason::InvalidRequest(Default::default()),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_settles_row_deadlines_atomically_with_the_append_that_removes_their_row(self):
        shell = "row-settle"
        for law, original, replacement in (
            ("a removal ends every slot on its rows before the record's own edits arm theirs (SHARD-v2 R12)",
             "index.removed(roots, &self.removals)", "index.removed(roots, &Default::default())"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_deadline_settlement_opens_only_the_transaction_from_its_own_frame(self):
        for law, original, replacement in (
            ("a participant's copy and a coordinator's Xact settle the share they carry, which holds the rows their shard owns alone (SHARD-v2 R12)",
             "    let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(carried)?;\n    Ok(Some(tx))",
             "    let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(&[])?;\n    Ok(Some(tx))"),
        ):
            self.check_rejected_replacements("row-settle", law, original, (replacement,))

    def test_a_fired_deadline_page_filters_before_it_merges_and_a_held_copy_follows_its_place(self):
        shell = "shard-holder-reads"
        gate = "if !admitted { continue; }"
        for law, original, mutants in (
            ("a fired-deadline page applies the caller's authority to an entry before it is counted or named by a position (SHARD-v2 R30)",
             gate, ("", "examined += 1;\n                " + gate, "if false && !admitted { continue; }")),
            ("a fired-deadline page applies the caller's authority to an entry before it is counted or named by a position (SHARD-v2 R30)",
             "FiredBody::Unread(_) => admits.admits_database(entry.db).await?,", ("FiredBody::Unread(_) => true,",)),
            ("a fired-deadline page applies the caller's authority to an entry before it is counted or named by a position (SHARD-v2 R30)",
             "after = Some(entry.at);", ("after = FiredDuePosition::from_name(entry.at.name().to_owned());", "")),
            ("a fired-deadline page walks the index by its own scan position, so a refused entry is passed without naming it in a token (SHARD-v2 R30)",
             "fired.row_page(&pool, selection, scan.as_deref(), want)", ("fired.row_page(&pool, selection, after.as_ref().map(FiredDuePosition::name), want)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "a fired-deadline page never filters by the caller's authority after it has verified an entry at its holder (SHARD-v2 R30)",
            "                match judged {\n",
            ("                match judged {\n"
             "                    JudgedFired::Listed(due) if !admits.admits(&FiredDue { db: due.db, timer: due.timer() }).await? => {}\n",),
        )

    def test_text_epochs_are_published_and_read_under_one_cap(self):
        shell = "shard-text-epochs"
        r36 = "SHARD-v2 ix-stats, R36"
        placed = "!meta.placed()"
        for law, original, mutants in (
            (f"each owner publishes the label epochs of the places it holds in its own head on apply, placed or not ({r36})",
             "let epoch_eligible = !defined.def.valid_time();",
             (f"let epoch_eligible = !defined.def.valid_time() && {placed};", "let epoch_eligible = false;")),
            (f"a placed owner republishes an erased place's epochs only where it holds the place ({r36})",
             "if meta.placed() && rows.is_empty() && !held.contains(&(table, place.clone())) { continue; }",
             ("", "if false { continue; }", "if meta.placed() && rows.is_empty() { continue; }")),
            (f"a reader whose admitted labels exceed the cap over the read's places reads the exact summary ({r36})",
             "if !whole.admits(per_place.saturating_mul(places) as u64) { return Err(PartitionLimit); }",
             ("if !whole.admits(per_place as u64) { return Err(PartitionLimit); }", "")),
            (f"a place's admitted epochs are charged against the whole read's cap ({r36})",
             "if self.0.spend(epochs.len() as u64) { Ok(()) } else { Err(PartitionLimit) }",
             ("if self.0.spend(0) { Ok(()) } else { Err(PartitionLimit) }", "")),
            (f"a head's published statistics are the admitted label partitions at the cut, within the read's remaining cap ({r36})",
             "epochs.select(at, clock.0, allowed, &terms, limit)",
             ("epochs.select(at, clock.0, None::<[Option<[u8; 32]>; 0]>, &terms, limit)",
              "epochs.select(at, clock.0, allowed, &terms, usize::MAX)",
              "epochs.select(at, system_time.0, allowed, &terms, limit)")),
            (f"a single database's read sums through the same function as an owner of a pinned cut ({r36})",
             "head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, live_at, limit,",
             ("head, erasures, key, place, terms, RowAccess::All, cut.basis.version(), cut.system_time, live_at, limit,",
              "head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, live_at, usize::MAX,",
              "head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, cut.system_time, limit,",
              "head, erasures, key, place, terms, access, cut.basis.version(), head.cut().system_time, live_at, limit,")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            (f"text epoch publication is never gated on the database being unplaced ({r36})",
             "let epoch_eligible = !defined.def.valid_time();",
             (f"let epoch_eligible = !defined.def.valid_time() && {placed};",)),
            (f"an erase republishes the replacement epochs on a placed owner too ({r36})",
             "if places.is_empty() { return Ok(()); }",
             ("if places.is_empty() || meta.placed() { return Ok(()); }",)),
            (f"an owner's prefetch reads the history its epochs bootstrap from, placed or not ({r36})",
             "        let registry = cells::definitions();\n        let mut definitions = derive::registry_definitions(",
             ("        if self.head.meta.shard_placement().is_absent() { return Ok(BTreeSet::new()); }\n"
              "        let registry = cells::definitions();\n        let mut definitions = derive::registry_definitions(",)),
            (f"an owner's prefetch reads the definitions an erase's republish needs, placed or not ({r36})",
             "let erase_statistics = tx.effects.iter().any(|effect| needs_legacy_typed_erase(tx, effect))",
             ("let erase_statistics = self.head.meta.shard_placement().is_absent() && tx.effects.iter().any(|effect| needs_legacy_typed_erase(tx, effect))",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_a_held_copy_and_its_entries_have_one_owner_and_their_addresses_name_its_source_row(self):
        shell = "shard-holder-reads"
        for law, original, mutants in (
            ("held-copy routing uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             'pub const LEGAL_HOLD_SCHEMA: &str = "sys";',
             ('pub const LEGAL_HOLD_SCHEMA: &str = "public";',)),
            ("held-copy routing uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             'pub const LEGAL_HOLD_NAME: &str = "held";',
             ('pub const LEGAL_HOLD_NAME: &str = "other";',)),
            ("held-copy routing uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             "schema == LEGAL_HOLD_SCHEMA && table == LEGAL_HOLD_NAME",
             ("table == LEGAL_HOLD_NAME", "schema == LEGAL_HOLD_SCHEMA")),
            ("held-copy routing uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             "matches_legal_hold_table(self.schema.as_str(), self.table.as_str())",
             ("matches_legal_hold_table(self.schema.as_str(), self.table.split('$').next().unwrap())",)),
            ("the typed held table uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             "rtdb_value::id::matches_legal_hold_table(&self.schema, &self.name)",
             ('self.name == "held"',)),
            ("the typed held table uses the canonical sys.held identity (SHARD-v2 R33, R75)",
             "schema: rtdb_value::id::LEGAL_HOLD_TABLE.0.to_owned()",
             ('schema: "public".to_owned()',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_router_generation_is_its_place_s_and_its_owner_orders_it_and_every_holder_retires_its_copy(self):
        shell = "shard-routers"
        for law, original, replacements in (
            ("a model is retired only once the erase purged its stored copy (SHARD-v2 ix-routers I3)",
             "self.require_router_purge(erased_at, model).await?;", ("",)),
            ("the router surface requires a post-erase issuer retirement for every affected model",
             "retirement.database == issuer &&", ("true &&",)),
            ("a retirement counts only after the erase (SHARD-v2 ix-routers I3)",
             "retirement.retired_at > erased_at", ("retirement.retired_at >= Version(0)",)),
            ("a router follow-up requires issuer coverage and regional settlement",
             "evidence.covered.contains_key(&issuer)", ("true",)),
            ("a router follow-up is owed only once the erase reached what it waits on (SHARD-v2 ix-routers I3)",
             "if !retirement_ready(issuer.0, &evidence) {", ("if false {",)),
            ("purge status checks the original issuer for router retirements",
             "evidence.retired_routers(*self.issuer.as_bytes()", ("evidence.retired_routers([0; 16]",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_sql_epoch_publication_and_erasure_use_the_signed_place(self):
        for law, original, mutants in (
            ("SQL epochs use the signed locality for deadline deltas, term identities and checkpoint publication",
             "let labels = partitions.entry(place).or_default();",
             ("let labels = partitions.entry(Vec::new()).or_default();",)),
            ("SQL publishes epochs under the same place that keys the term counts",
             "meta.install_text_epochs(target.key.clone(), place, next);",
             ("meta.install_text_epochs(target.key.clone(), Vec::new(), next);",)),
            ("SQL publishes epochs under the same place that keys the term counts",
             "key_terms(&mut delta.corpus, snapshot, key, &place);",
             ("key_terms(&mut delta.corpus, snapshot, key, b\"\");",)),
            ("SQL due partitions fold the exact version-local replacement as a signed delta",
             "let changes = previous.replace_written_sources(&counted, written.remove(&place).unwrap_or_default())?;",
             ("", "let changes = written.remove(&place).unwrap_or_default();")),
            ("SQL due partitions fold the exact version-local replacement as a signed delta",
             "let counted: BTreeSet<_> = iids.union(&due_iids).copied().collect();",
             ("let counted = iids.clone();", "let counted = due_iids.clone();")),
            ("SQL replay consumes its numeric transitions without re-deriving a covered place",
             "if carried.as_ref().is_some_and(|(_, places)| places.contains_key(&place)) { continue; }",
             ("", "if carried.is_some() { continue; }")),
            ("SQL replay consumes its numeric transitions without re-deriving a covered place",
             "if *name != target.key { continue; }", ("",)),
            ("a named SQL erase clears the epochs under the erased put's canonical locality",
             "let place = sql::put_place(table, class, cells)?;",
             ("let place = Vec::new();",)),
            ("a source-backed SQL erase keeps the corrected checkpoint at its locality",
             "if !corrected.is_some_and(|evidence| evidence.covers_place(table, HOME)) {",
             ("if true {",)),
        ):
            self.check_rejected_replacements("text-statistics-epoch", law, original, mutants)

    def test_sql_activation_uses_guarded_coverage_and_preparation(self):
        guarded = "coverage.get(&target.key).is_none_or(|held| !preparation.allows_activation(held.counts()))"
        self.check_rejected_replacements(
            "section-coverage", "SQL activation checks complete coverage and a matching lease on populated generations",
            guarded,
            ("coverage.get(&target.key).is_none_or(|held| !staged && held.held != 0)",
             "coverage.get(&target.key).is_none_or(|held| !held.complete())"),
        )
        self.check_forbidden_replacements(
            "section-coverage", "covered placed SQL declarations activate through the same decision as home (wave 46 I5/I9)",
            guarded,
            (f"placed_activation || {guarded}",),
        )

    def test_a_row_iid_and_a_sql_place_key_share_one_locality_derivation(self):
        shell = "placed-row-keys"
        for law, original, mutants in (
            ("row_iid keys a home row by TableIids::of and a placed row at the place of its locality value (via locality_value)",
             "Some(locality) => keys.table(table).at(keys.place_of(class, &locality), id),",
             ("Some(locality) => keys.table(table).of(id),", "Some(_) => keys.table(table).at(Place::Home, id),")),
            ("locality_value is none at Home, the id where placed by _id, else the put's locality column value",
             'Locality::At(value) => Ok(Some(value.into_owned())),', ('Locality::At(_) => Ok(None),',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_typed_table_is_placed_by_one_declaration_one_placer_and_never_changes_its_placement(self):
        shell = "typed-place"
        v = "SHARD-v2 typed place_by"
        for law, original, mutants in (
            (f"a table's placement is part of its definition and never changes: a define that adds, changes or drops it is refused ({v})",
             'if self.place_by != current.place_by { return Err(format!("Table {table} cannot change how it is placed")); }',
             ("", 'if false { return Err(format!("Table {table} cannot change how it is placed")); }')),
            (f"a placed table declares the one catalog placement SQL PLACE BY declares, for itself and each index table ahead of their storage ({v})",
             "if def.place_by.is_some() || placed(&table) {", ("if placed(&table) {", "if def.place_by.is_some() && false {")),
            (f"a delete of a row of a placed table names its key's place as its locality value ({v})",
             "locality: rtdb_value::place::split_key(key).filter(|_| is_placed).map(|(place, _)| entity_id(place)),",
             ("locality: rtdb_value::place::split_key(key).filter(|_| false).map(|(place, _)| entity_id(place)),",)),
            (f"an index entry of a placed table carries the place cell its locality is read from ({v})",
             "if placed { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }", ("", "if false { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }")),
            (f"an erase of an index entry of a placed table names its row's place ({v})",
             "let erase = |index, key: Vec<u8>, place: Vec<u8>| if placed {", ("let erase = |index, key: Vec<u8>, place: Vec<u8>| if false {",)),
            (f"a record declares only the placements its frame's defines declare ({v})",
             "|| tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))", ("", "|| false")),
            (f"a decision prefetches a typed row at the iid of the place its key carries ({v})",
             "let typed_row = |table: &TableRef, key: &[u8]| typed_row(lineage_keys, &class(table), table, key, meta.head().system_time);",
             ("let typed_row = |table: &TableRef, key: &[u8]| point(lineage_keys, table, &entity_id(key));",)),
            (f"the one placer locates a logical place by the placement class of its table, as the lineage places a SQL locality value ({v})",
             "keys.place_of(class, &EntityId::Binary(name.to_vec()))", ("Place::Home", "keys.place_of(&PlacementClass::Home, &EntityId::Binary(name.to_vec()))")),
            (f"the declared placement of a table is read from the head's catalog ({v})",
             "place_in(snapshot.lineage_keys(), snapshot.placement(table), name)",
             ("place_in(snapshot.lineage_keys(), &PlacementClass::Home, name)",)),
            ("a SQL row's place key is empty at Home and otherwise the typed handle of the locality value its iid is keyed by (SHARD-v2 one SQL place key)",
             "locality_value(table, class, id, document)?.map_or_else(Vec::new, |locality| locality.handle_bytes())",
             ("locality_value(table, class, id, document)?.map_or_else(Vec::new, |_| Vec::new())",
              "locality_value(table, class, id, document)?.map_or_else(|| vec![0], |locality| locality.handle_bytes())")),
            ("a SQL place key is located by the lineage as the row's iid is placed (SHARD-v2 one SQL place key)",
             "placement_step::locality_key(key, EntityId::from_handle_bytes(key))",
             ("placement_step::locality_key(&[], EntityId::from_handle_bytes(key))",
              "placement_step::locality_key(key, EntityId::from_handle_bytes(&[]))")),
            ("a SQL place key is located by the lineage as the row's iid is placed (SHARD-v2 one SQL place key)",
             "LocalityKey::Typed(id) => id,", ("LocalityKey::Typed(_) => EntityId::Binary(key.to_vec()),",)),
            ("a SQL place key is located by the lineage as the row's iid is placed (SHARD-v2 one SQL place key)",
             "LocalityKey::Binary(bytes) => EntityId::Binary(bytes.to_vec()),",
             ("LocalityKey::Binary(_) => EntityId::Binary(Vec::new()),",)),
            ("a SQL place key is located by the lineage as the row's iid is placed (SHARD-v2 one SQL place key)",
             "keys.place_of(class, &locality)\n}", ("Place::Home\n}", "keys.place_of(class, &EntityId::Binary(key.to_vec()))\n}")),
            ("SQL signed row images take their place only from the canonical SQL place key (wave 46 I1/I9)",
             "sql_place_key(table, class, &id, Some(cells))", ("Ok(Vec::new())", "Ok(id.handle_bytes())")),
            ("SQL signed row images take their place only from the canonical SQL place key (wave 46 I1/I9)",
             "fn place(&self) -> &[u8] { &self.place }", ("fn place(&self) -> &[u8] { &[] }",)),
            ("the declared placer locates a typed table's names as bytes and every other table's as SQL place keys (SHARD-v2 one SQL place key)",
             "if rtdb_typed::model::typed_table(&table.schema, &table.table) {", ("if true {", "if false {")),
            ("a row's iid is keyed by the one locality derivation a SQL place key shares (SHARD-v2 one SQL place key)",
             "Ok(match locality_value(table, class, id, document)? {", ("Ok(match None::<EntityId> {",)),
            ("staging applies every row deadline carried by the frame",
             "for edit in row_deadlines {", ("for edit in row_deadlines { continue;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, f"a typed definition declares no catalog placement of its own: the one declaration is lowered in the adapter's lower ({v})",
            "pub struct TableDef {",
            ("fn declares() { let _ = Declaration::Place(PlacementClass::Home); }\npub struct TableDef {",),
        )
        self.check_forbidden_replacements(
            shell, f"no placer locates a typed place by its bytes alone: every locator names the table ({v})",
            "pub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {",
            ("fn home_place(_: &[u8]) -> Place { Place::Home }\npub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {",
             "static PLACES: fn(&[u8]) -> Place = |_| Place::Home;\npub fn declared_place(head: &HeadState, table: &TableRef, name: &[u8]) -> Place {"),
        )

    def test_a_placed_typed_read_orders_nothing_in_the_shard_layer_applies_a_total_s_policy_once_and_merges_the_feed_by_version(self):
        shell = "placed-typed-reads"
        for law, original, mutants in (
            ("a total reads each owner's sections apart and takes each one's wide partial (SHARD-v2 typed reads, R35)",
             'let partials: Vec<_> = reads.into_iter().map(|read| {',
             ('let partials: Vec<_> = reads.into_iter().take(1).map(|read| {',)),
            ("a total's overflow policy is applied once, to the combination of the owners' partials (SHARD-v2 typed reads, R35)",
             'let total = rtdb_index::total::combine(&partials, sums.len()).add(&grouped);',
             ('let total = partials[0].clone();',)),
            ("a total's overflow policy is applied once, to the combination of the owners' partials (SHARD-v2 typed reads, R35)",
             'let summed = rtdb_index::total::finish(total, *overflow)?;',
             ('let summed = rtdb_index::total::finish(total, Overflow::Clamp)?;',)),
            ("a covering row path takes every candidate and slice order from the ordered merge (SHARD-v2 typed reads, R34)",
             "if defined.def.valid_time() { order_slices(&mut decoded_rows, |(_, row)| row.valid.from); }", ("",)),
            ("a covering row path takes every candidate and slice order from the ordered merge (SHARD-v2 typed reads, R34)",
             "order_slices(&mut resolved, |(_, (row, _))| row.valid.from);", ("",)),
            ("the general ordered page takes every candidate and slice order from the ordered merge (SHARD-v2 typed reads, R34)",
             "OrderedMerge::new(plan.reverse, runs)?;", ("OrderedMerge::new(false, runs)?;",)),
            ("the general ordered page takes every candidate and slice order from the ordered merge (SHARD-v2 typed reads, R34)",
             "if defined.def.valid_time() { order_slices(&mut versions, |(_, (row, _))| row.valid.from); }", ("",)),
            ("the ordered merge emits only what its proven step selects and drains a tie before a limit applies (SHARD-v2 typed reads, R34)",
             "candidate::tied(self.reverse, suffix, place, candidate::position_of(self.heads.first().copied()))",
             ("false", "self.heads.first().is_some_and(|next| next.0 == suffix)")),
            ("the ordered merge emits only what its proven step selects and drains a tie before a limit applies (SHARD-v2 typed reads, R34)",
             "candidate::range_of(self.heads.first().copied()).ok_or_else(disordered)?", ("0",)),
            ("the ordered merge emits only what its proven step selects and drains a tie before a limit applies (SHARD-v2 typed reads, R34)",
             "selection::advance(self.reverse, &mut self.heads, suffix).ok_or_else(disordered)?;",
             ("let _ = selection::advance(self.reverse, &mut self.heads, suffix);",)),
            ("the ordered merge emits only what its proven step selects and drains a tie before a limit applies (SHARD-v2 typed reads, R34)",
             "selection::arrange(reverse, &mut heads);", ("",)),
            ("each version's touch is emitted once, whichever streams hold it (SHARD-v2 typed reads)",
             '.any(|held| *held == touch)',
             ('.any(|held| false)',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("the section sources of a placed read order nothing: they concatenate the owners' sections (SHARD-v2 typed reads, R34)",
             "self.sections(key, &KeyRanges::from(range), &[], budget).await",
             ("{ Vec::<u8>::new().sort(); self.sections(key, &KeyRanges::from(range), &[], budget).await }",
              "{ let _ = std::collections::BinaryHeap::<u8>::new(); self.sections(key, &KeyRanges::from(range), &[], budget).await }")),
            ("a covering row path orders no answer itself: only the ordered merge and its slice order do (SHARD-v2 typed reads, R34)",
             "if defined.def.valid_time() { order_slices(&mut decoded_rows, |(_, row)| row.valid.from); }",
             ("decoded_rows.sort_by_key(|(_, row)| row.valid.from);",
              "let _ = std::collections::BinaryHeap::<u8>::new();")),
            ("a total never finishes an owner's partial itself: only the combination meets the overflow policy (SHARD-v2 typed reads, R35)",
             'let summed = rtdb_index::total::finish(total, *overflow)?;',
             ('let summed = rtdb_index::total::answer(&reads[0].with_admitted_versions(admitted.as_ref()), &ranges, predicate.valid, cut.system_time.0, sums.len(), *overflow)?;',)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_a_shard_decides_a_typed_write_at_its_granted_time_and_refuses_an_expired_one_everywhere(self):
        shell = "shard-expiry"
        judged = ("a typed submission is judged at the time its grant assigned, so an expired row is absent at the granted time "
                  "and never at a caller's clock (SHARD-v2 §6)")
        answered = ("a judge refusal, an Expired among them, is an answer that writes nothing, so a cross-shard decision "
                    "refuses it (SHARD-v2 X3)")
        for law, original, replacement in (
            (judged, "assignment.map(AssignedTime::time).map_err(Refusal::from)", "Ok(now)"),
            (judged, "SubmitJudge::judge_at_with_fences(&predecessor, visibility, admitted, now, fingerprint, assign,\n            Some(Version(position)), adapter.work.as_ref(), adapter.generation_lease.as_ref().and_then(|lease| lease.at(census_moment?)),\n            || fence_gate.judge(view.meta(), &adapter.fences.claims)) {",
             "SubmitJudge::judge_at_with_fences(&predecessor, visibility, admitted, now, fingerprint, |_| Ok(now),\n            Some(Version(position)), adapter.work.as_ref(), adapter.generation_lease.as_ref().and_then(|lease| lease.at(census_moment?)),\n            || fence_gate.judge(view.meta(), &adapter.fences.claims)) {"),
            (answered,
             "return Ok(Decision::Answer(Receipt { reservation_guard, ..receipt }));",
             "return Err(invalid_record());"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_embedded_apply_and_backfill_index_the_original_commit_version(self):
        for law, original, mutants in (
            ("memory index images include the commit version during apply (SHARD-v2 R60)",
             "let mut row = self.backfilled_row(def)?.into_owned();\n        if let Ok(written) = i64::try_from(self.at) {",
             ("let mut row = self.backfilled_row(def)?.into_owned();\n        if def.def.reads_written() && let Ok(written) = i64::try_from(self.at) {",)),
            ("memory index images include the commit version during apply (SHARD-v2 R60)",
             "let image = event.image(&self.def);", ("let image = event.stored_row(&self.def).map(|row| Image { row, version: event.version });",)),
            ("memory staged backfill derives index entries from commit-version images (SHARD-v2 R60)",
             "event.image(&table.def)).flatten();", ("event.stored_row(&table.def).map(|row| Image { row, version: event.version })).flatten();",)),
            ("memory staged backfill derives index entries from commit-version images (SHARD-v2 R60)",
             "let image = (!event.erased(erased)).then(|| event.image(&table.def)).flatten();",
             ("let image = event.image(&table.def);",)),
            ("memory staged backfill derives index entries from commit-version images (SHARD-v2 R60)",
             "Some((event.at, event.version.system_from)), &missing, delta",
             ("Some((at, time)), &missing, delta",)),
        ):
            self.check_rejected_replacements("version-ordinal-index", law, original, mutants)

    def test_an_ordered_index_may_order_by_the_version_filled_at_commit(self):
        shell = "version-ordinal-index"
        for law, original, mutants in (
            ("an ordered index may order by the version filled at commit as well as by declared columns, and no other kind may (SHARD-v2 R60)",
             "column == WRITTEN_COLUMN || fits(column, &ColumnType::ordered))", ("fits(column, &ColumnType::ordered))", "column == WRITTEN_COLUMN)")),
            ("a row names no column it does not declare, but the version filled at commit is read back, never written (SHARD-v2 R60)",
             "name.as_str() != WRITTEN_COLUMN && def.column(name).is_none()", ("def.column(name).is_none()", "true")),
            ("the version filled at commit reads as an Int64 only where an index of the table orders by it (SHARD-v2 R60)",
             "None if name == WRITTEN_COLUMN && self.reads_written() => Some(&WRITTEN_TYPE),", ("None if name == WRITTEN_COLUMN => Some(&WRITTEN_TYPE),", "None => None,")),
            ("a table reads its version when an active index orders by it (SHARD-v2 R60)",
             "self.indexes.iter().any(IndexDef::reads_written)", ("false", "true")),
            ("index images are projected for active and live staged indexes (SHARD-v2 R60)",
             "active.chain(staged).filter(move |(.., key)| seen.insert(key.identity))",
             ("active.filter(move |(.., key)| seen.insert(key.identity))",)),
            ("an order or a filter may name the version filled at commit where the table reads it (SHARD-v2 R60)",
             "Self::Field(name) => def.readable_type(name).map(Some)", ("Self::Field(name) => def.column(name).map(|column| Some(&column.ty))",)),
            ("a stored row reads the version filled at commit from its written basis, the commit's place on the one version line (SHARD-v2 R60)",
             "if def.reads_written() && let Some(written)", ("if false && let Some(written)", "if let Some(written)")),
            ("hosted index images include the commit version during apply and staged backfill (SHARD-v2 R60)",
             "if let Some(written) = cells::written_position(cells).and_then(|position| i64::try_from(position).ok()) {",
             ("if defined.def.reads_written() && let Some(written) = cells::written_position(cells).and_then(|position| i64::try_from(position).ok()) {",
              "if let Ok(written) = i64::try_from(event.commit_position) {")),
            ("the version filled at commit is never stored as a column (SHARD-v2 R60)",
             "if !value.is_null() && name != rtdb_typed::model::WRITTEN_COLUMN {", ("if !value.is_null() {",)),
            ("the memory store reads the version of an event as the commit it was written at (SHARD-v2 R60)",
             "if def.def.reads_written() && let Ok(written) = i64::try_from(self.at) {", ("if false && let Ok(written) = i64::try_from(self.at) {",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_hosted_submit_binds_write_visibility_and_the_authenticated_principal(self):
        law = "a typed submit places the admitted principal scope on the writer decision"
        self.check_rejected_replacements(
            "decisions-refuse", law,
            "authority_step::submission_epochs(self.writer_epoch, writer.epoch.0, basis_generation.is_some())",
            ("authority_step::submission_epochs(None, writer.epoch.0, basis_generation.is_some())",),
        )
        self.check_rejected_replacements(
            "decisions-refuse", law, "serving_scope: serving.map(|current| rtdb_tx::adapter::SubmitScope {",
            ("serving_scope: Some(epoch).map(|current| rtdb_tx::adapter::SubmitScope {",),
        )
        self.check_rejected_replacements(
            "decisions-refuse", law,
            "if !submits(writes, rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref())) {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "decisions-refuse", law, "let principal = self.receipt_principal();",
            ("let principal = [0; 32];",),
        )

    def test_anchored_receipt_recovery_rejects_substitution(self):
        for law, original, mutants in (
            ("recovery compares the exact unexpired adapter receipt at the requested anchor",
             "&& !stored.receipt.sources_retired()", ("",)),
            ("retained decoding borrows the body at the checked slot",
             "!same_slot(key.as_bytes(), namespace, stored.receipt.key.as_bytes(), stored.receipt_namespace)",
             ("false", "!same_slot(key.as_bytes(), namespace, key.as_bytes(), stored.receipt_namespace)")),
            ("retained decoding borrows the body at the checked slot",
             "!meta.contains_origin(stored.receipt.basis)", ("false",)),
            ("adapter body position and time must match the selected event",
             "(stored.receipt.basis.position(), stored.receipt.system_time), (position, system_time),",
             ("(position, system_time), (position, system_time),",)),
            ("the decision holds the receipt read at the anchor it reads",
             "let fetched = self.set.receipt(anchor, namespace.as_ref(), key.as_bytes());",
             ("let fetched = self.set.receipt(Place::Home, namespace.as_ref(), key.as_bytes());",)),
            ("a receipt lookup is by its anchor",
             "slot::probe(&self.receipts, anchor, namespace.copied(), key)",
             ("slot::probe(&self.receipts, anchor, None, key)",)),
            ("a receipt prefetch reserves the slot even when empty",
             "charge.hold(slot::retained_bytes::<rtdb_value::id::Place, ReceiptRead>(key))?;",
             ("",)),
            ("a retry extends the selected read set at its own cut",
             "reads = prefetch(head, buffers, &more, reads, admission).await?",
             ("reads = prefetch(head, buffers, &more, cut, admission).await?",)),
            ("a receipt read is at its anchor's iid of its anchored id and stored under its anchor",
             "slot::store(&mut set.receipts, *anchor, *namespace, key,",
             ("slot::store(&mut set.receipts, Place::Home, *namespace, key,",)),
            ("a receipt an in-place restore undid answers as a redacted row at its recorded position, never its body (N-T)",
             "meta.receipt_undone(position)", ("false",)),
            ("recovery compares the exact unexpired adapter receipt at the requested anchor",
             "if !stored.compare(fingerprint) { return Err(conflicting_key()); }", ("if !stored.compare(stored.fingerprint) { return Err(conflicting_key()); }",)),
            ("a retained native body compares its own fingerprint with the requested commitment",
             "same_commitment(Some(self.fingerprint), wanted)", ("same_commitment(Some(wanted), wanted)",)),
            ("a request is asked for by the fingerprint that its own retry compares",
             "Ok(self.retry_fingerprint(&self.canonical_request_at(anchor)?))",
             ("Ok(self.retry_fingerprint(&self.canonical_request()?))",)),
            ("recovery compares the exact unexpired adapter receipt at the requested anchor",
             "retained.at_floor(key, retention, meta.witnessed_lower()).body()?", ("retained.body()?",)),
            ("expiry retains the deadline of the original or redacted row",
             "|stored| stored.receipt.system_time,", ("|stored| Timestamp(0),",)),
            ("expiry retains the deadline of the original or redacted row",
             "|time| super::adapter_resolve::expired_deadline(time, retention, witnessed),",
             ("|time| super::adapter_resolve::expired_deadline(time, retention, None),",)),
            ("expiry retains the deadline of the original or redacted row",
             "key.expired_horizon(meta.effective_retry_floor())", ("key.expired_horizon(None)", "key.horizon()")),
            ("a recorded answer carries the frame of its whole receipt",
             "self.writes.reopen_adapter_frame(receipt.clone(), requirement).await?",
             ("self.writes.reopen_adapter_frame(receipt.clone(), Default::default()).await?",
              "self.writes.reopen_adapter_frame(Receipt { admission: None, ..receipt.clone() }, requirement).await?",
              "self.writes.reopen_adapter_frame(Receipt { reservation_guard: None, ..receipt.clone() }, requirement).await?")),
        ):
            self.check_rejected_replacements("anchored-receipts", law, original, mutants)

    def test_exact_settlement_lapses_all_native_blocks(self):
        for law, original, mutants in (
            ("Exact settlement lapses only the complete set of native blocks",
             "block.lapse(i64::MIN);\n        }\n        self.mode = Mode::Exact;",
             ("block.lapse(i64::MAX);\n        }\n        self.mode = Mode::Exact;",)),
        ):
            self.check_rejected_replacements("bound-judge", law, original, mutants)

    def test_bound_denials_bind_ordered_attribution_and_replay(self):
        for law, original, mutants in (
            ('submitted ordinals precede skips and exclude maintenance',
             'writes: writes.get(..arm_end).ok_or(Refusal::EvidenceUnavailable)?', ('writes: &writes',)),
            ('condition and chosen edits partition the materialized writes',
             'self.mutation_starts.get(i + 1)', ('self.mutation_starts.get(i)',)),
            ('condition and chosen edits partition the materialized writes',
             'initial.len() != self.condition.len()', ('initial.len() < self.condition.len()',)),
            ('each group records its first refusable crossing using the signed prefix (P11)',
             'Held::new(self.opening_max, self.fresh)', ('Held::new(self.opening_max, true)',)),
            ('an above-bound reply records the chosen arm at its decided cut',
             'return Ok(Some(BatchOutcome::Refused(cause.at(branch.into()))))', ('return Err(cause)',)),
            ('only actual positive operation changes contribute at their submitted site (P11)',
             'if contributes {', ('if true {',)),
            ('a bound settles the net change its crossings were judged on, under its final maximum',
             'self.active.find(&group.key) == Some(group.history)', ('true',)),
            ('a bound settles the net change its crossings were judged on, under its final maximum',
             'Held { spend, ..Held::new(max, group.fresh) }', ('Held::new(max, group.fresh)',)),
            ('each group records its first refusable crossing using the signed prefix (P11)',
             'histories.first(self.history, exposure)', ('histories.first(self.history, 0)',)),
            ("the parent's account and signed exposure use the verified sums (P11)",
             'exposure::net(spent, &self.credits)', ('Some(i128::from(spent))',)),
            ("initial exposure includes every listed owner's committed spend (P11)",
             'exposure::spent(listed, contradicts(&bound::bound_blocks_table().table))?', ('0',)),
            ("initial exposure includes every listed owner's committed spend (P11)",
             'let listed = parent.owners().map', ('let listed = parent.owners().take(1).map',)),
            ("initial exposure includes every listed owner's committed spend (P11)",
             'credited: parent.credits.contains_key(&owner)', ('credited: false',)),
            ('the earliest crossing across groups wins before net settlement with canonical tie breaking (P11)',
             '(denial.order, &group.key) < (other.order, &previous.key)',
             ('denial.order > other.order', 'denial.order < other.order', 'false')),
            ('intermediate groups contribute judged steps independently of final net effects (P11)',
             '[removed.first(), put].into_iter().zip(&mut shares)', ('[None, put].into_iter().zip(&mut shares)',)),
            ('intermediate groups contribute judged steps independently of final net effects (P11)',
             'Touch::Put { now: row.valid.contains(view.time) }', ('Touch::Put { now: true }',)),
            ('intermediate groups contribute judged steps independently of final net effects (P11)',
             'moves.flat.replace(max, lost, gained)', ('moves.flat.replace(max, gained, lost)',)),
            ('retained crossing evidence binds its site and ordinal to the submitted refusable group (P11)',
             'site if site == SubmitSite::from(branch) => (', ('_ => (',)),
            ('retained crossing evidence binds its site and ordinal to the submitted refusable group (P11)',
             'debit.group == group && debit.disposition == BoundDisposition::Refuse',
             ('debit.group == group', 'debit.disposition == BoundDisposition::Refuse')),
            ('capacity denials round trip through the ordered submit frame',
             'Outcome::CapacityRefused(crate::family::refusal::adapter_refusal(cause)?)', ('return Err(invalid_frame())',)),
            ('a denied Publish retry preserves the exact recorded terminal outcome',
             'ReceiptStep::Replay(original) => return Ok(Some(original.into_replay())),',
             ('ReceiptStep::Replay(original) => return Ok(None),',)),
            ('the public refusal renders both source lists and the qualified crossing only within a disclosure',
             'contributing_condition_add_indices: disclosure.contributors.condition_adds.iter().copied().collect(),',
             ('contributing_condition_add_indices: Vec::new(),',)),
            ('the public refusal renders both source lists and the qualified crossing only within a disclosure',
             'first_crossing: disclosure.first_crossing.map(|crossing| refusal::capacity_exceeded::Crossing {',
             ('first_crossing: None, /*',)),
        ):
            self.check_rejected_replacements("bound-attribution", law, original, mutants)

    def test_fit_requires_authority_complete_named_evidence_and_selected_arm(self):
        for law, original, mutants in (
            ('fit admission requires a write grant and exact preserved groups (P11)',
             'if authority != BoundAuthority::Write {', ('if false {',)),
            ('fit admission requires a write grant and exact preserved groups (P11)',
             'if !valid_group(def, group) { return Err(invalid()); }', ('',)),
            ('fit admission requires a write grant and exact preserved groups (P11)',
             'name == group.index && next_bound == bound', ('name == group.index',)),
            ('fresh fit checks request authority before guards and the definitions before either arm (P11)',
             'crate::bound::require_fit_authority(submit, visibility.bound_authority())?;', ('',)),
            ('fresh fit checks request authority before guards and the definitions before either arm (P11)',
             'crate::bound::require_admitted_fit(submit, view)?;', ('',)),
            ('a fit without admitted authority performs no fresh definition, guard or capacity reads (P11)',
             'require_fit_authority(submit, request.visibility.bound_authority()).is_err()',
             ('require_fit_authority(submit, request.visibility.bound_authority()).is_ok()',)),
            ('only the primary tests fit and a false fit restarts the alternative at the same predecessor (R59)',
             'let fit = submit.fit_condition().filter(|_| branch == Branch::Primary);', ('let fit = submit.fit_condition();',)),
            ('only named groups can select the false arm and any unread target delays its selection (P11)',
             'plan.iter().filter(|group| named.contains_key(&group.key))', ('plan.iter()',)),
            ('only named groups can select the false arm and any unread target delays its selection (P11)',
             'let failed = gathered(plan.iter().filter(|group| named.contains_key(&group.key)).map(denied).collect()).map_err(refusal)?;',
             ('let failed = gathered(plan.iter().filter(|group| named.contains_key(&group.key)).map(denied).collect()).unwrap_or_default();',)),
            ('the plan binds each named group to its request position',
             'Some(fit) => fit.positions().ok_or(Refusal::EvidenceUnavailable)?,', ('Some(_) => BTreeMap::new(),',)),
            ('failed crossings select only the original requested groups',
             'fit::denied(&self.0, positions, crossed)', ('fit::denied(&self.0, positions, &crossed[..1])',)),
            ('admission and the plan index the same requested keys',
             '&& fit.positions().is_some()', ('',)),
            ('admission and the plan index the same requested keys',
             'fit::index(self.0.iter().map(BoundGroup::bound_key).collect::<Option<_>>()?)',
             ('fit::index(self.0.iter().rev().map(BoundGroup::bound_key).collect::<Option<_>>()?)',)),
            ("a group's key keeps its table, index and the verified bytes of its typed scope (P11)",
             'value.0.to_bits())', ('value.0.to_bits() & !1)',)),
            ("a group's key keeps its table, index and the verified bytes of its typed scope (P11)",
             'scope::bytes(values, ', ('scope::bytes(&values[..1], ',)),
            ('only named groups can select the false arm and any unread target delays its selection (P11)',
             'let denials = fit.denials(&named, &crossed).ok_or(Refusal::EvidenceUnavailable)?;', ('let denials = Vec::new();',)),
            ('an effect-free fit denial still appends its audit receipt (R59)',
             '&& fit_denials.is_empty()', ('',)),
            ("the alternative's ordered frame records its fit audit and rejects primary fit denials (R59)",
             'fit_denials: fit_denials.iter().map(typed::bound_group).collect(),', ('fit_denials: Vec::new(),',)),
            ('replay accepts only a nonempty distinct subset of named denials in request order for a fit false arm (P11)',
             'if !fit.admits_denials(fit_denials)', ('if fit_denials.is_empty()', 'if false')),
            ('replay compares each decoded denial with an occurrence in the admitted request',
             'fit::admits_denials(&self.0, denials, |group, denied| group == denied)',
             ('fit::admits_denials(denials, denials, |group, denied| group == denied)',
              'fit::admits_denials(&self.0, denials, |_, _| true)')),
        ):
            self.check_rejected_replacements("bound-fit-condition", law, original, mutants)

    def test_the_commit_judge_spends_a_bounded_total_and_refuses_capacity_only_after_a_reclaim(self):
        shell = "bound-judge"
        for law, original, mutants in (
            ("a write that changes a bounded total is judged against its bound at the commit, in the same batch (SHARD-v2 R59, R45)",
             "let bounded = match bounds::spend(judged, &ordered, fit, reclaims) {",
             ("let bounded = match Ok::<_, Refusal>(bounds::Spend::Writes(Vec::new())) {",)),
            ("only the commit judge writes the tables a bound is held in (SHARD-v2 R59)",
             "bound: sys.as_ref().is_some_and(crate::bound::is_bound_table),", ("bound: false,",)),
            ("a listed owner's absent block contradicts the parent (SHARD-v2 R59)",
             "Read::Row(None) if !listed => BlockRow::default(),", ("Read::Row(None) => BlockRow::default(),",)),
            ("a selected bound refuses CapacityExceeded on its earliest refusable signed-prefix crossing (P11)",
             "(denial.order, &group.key) < (other.order, &previous.key)",
             ("(denial.order, &group.key) > (other.order, &previous.key)",)),
            ("a selected bound refuses CapacityExceeded on its earliest refusable signed-prefix crossing (P11)",
             "let exact = reclaims.close(view, group).map_err(refusal)?;",
             ("let exact = false;",)),
            ("a Period bound tests every range where a refusing operation raises the stored quantity, on what the earlier operations left (P11)",
             "for (from, to, rise) in rises(&step.changes)", ("for (from, to, rise) in rises(&step.changes).map(|rises| rises.into_iter().take(1))",)),
            ("a Period bound tests every range where a refusing operation raises the stored quantity, on what the earlier operations left (P11)",
             "let level = timeline.highest(from, to).map_err(fault)?;", ("let level = timeline.highest(from, Some(from)).map_err(fault)?;",)),
            ("a Period write removes each slice's quantity over exactly the part it cuts and adds its own over its interval (P11)",
             "row.valid.intersection(valid).map(|valid| Row { valid, ..row.clone() })", ("row.valid.intersection(valid).map(|_| row.clone())",)),
            ("a timeline node not read yet asks for another round and refuses nothing (P11)",
             "Fault::Unread(places) => Unread::Keys(", ("Fault::Unread(places) => Unread::Refused(Refusal::EvidenceUnavailable), /*",)),
            ("a batch's refunds and spends of one bound settle as one net change, so a refund in the batch funds them (SHARD-v2 R59)",
             "self.histories.settled(group.history).ok_or(Refusal::EvidenceUnavailable)?", ("0",)),
            ("a bound row the judge has not read re-plans the batch at the same view and refuses nothing (SHARD-v2 R59)",
             "predecessor.read_bound_rows(view, keys)?;", ("return Err(invalid_record());",)),
            ('a capacity refusal is recorded and answered as the one fit/full bit (SHARD-v2 R59, R45)',
             'Refusal::CapacityExceeded(ref capacity) => Kind::CapacityExceeded(\n            capacity.disclosure.as_ref().map_or_else(CapacityExceeded::default, |disclosure| CapacityExceeded {\n                table: Some(table(&disclosure.table)),\n                index: Some(disclosure.index.clone()),\n                scope: disclosure.scope.iter().map(typed::value).collect(),\n                full: Some(disclosure.full),',
             ('Refusal::CapacityExceeded(ref capacity) => Kind::EvidenceUnavailable(\n            capacity.disclosure.as_ref().map_or_else(CapacityExceeded::default, |disclosure| CapacityExceeded {\n                table: Some(table(&disclosure.table)),\n                index: Some(disclosure.index.clone()),\n                scope: disclosure.scope.iter().map(typed::value).collect(),\n                full: Some(disclosure.full),', 'Refusal::CapacityExceeded(ref capacity) => Kind::CapacityExceeded(\n            capacity.disclosure.as_ref().map_or_else(CapacityExceeded::default, |disclosure| CapacityExceeded {\n                table: Some(table(&disclosure.table)),\n                index: Some(disclosure.index.clone()),\n                scope: disclosure.scope.iter().map(typed::value).collect(),\n                full: Some(true),')),
            ('a capacity refusal reaches data.v1 as Refusal.capacity_exceeded (SHARD-v2 R59, R45)',
             'tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(\n            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {\n                table: Some(typed_wire::table_to_wire(&disclosure.table)),\n                index: disclosure.index.clone(),\n                scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),\n                full: Some(disclosure.full),',
             ('tx::Refusal::CapacityExceeded(ref capacity) => Reason::IncompleteHistory(\n            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {\n                table: Some(typed_wire::table_to_wire(&disclosure.table)),\n                index: disclosure.index.clone(),\n                scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),\n                full: Some(disclosure.full),', 'tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(\n            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {\n                table: Some(typed_wire::table_to_wire(&disclosure.table)),\n                index: disclosure.index.clone(),\n                scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),\n                full: Some(true),', 'tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(\n            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {\n                table: Some(typed_wire::table_to_wire(&disclosure.table)),\n                index: disclosure.index.clone(),\n                scope: Vec::new(),\n                full: Some(disclosure.full),')),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_bound_disposition_and_debt_settlement_preserve_exact_arithmetic(self):
        shell = "bound-judge"
        disposition = "the exact positive operation debit carries its explicit disposition and only Write may owe debt (P11)"
        commits = "a spend owed as debt commits: its rows move as a reclaim's do (SHARD-v2 R59, R45)"
        no_bit = "no fit bit to an uncleared caller: a capacity refusal carries the fit/full bit only for a writer cleared for the bound (SHARD-v2 R59, R45)"
        debt = "the debt-permitted ledger branch settles and lapses headroom after the reclaim (P11, R59)"
        lapse = "a debt lapses every block's lease at its cut, so no refund's headroom is spent locally while the debt stands (SHARD-v2 R59, R45)"
        owed = "an owed spend takes what is free and owes the rest as debt, all spent at its block, so the account stays conserved (SHARD-v2 R59, R45)"
        bit = "the fit/full bit says whether the bound has room for any spend, nothing of the total (SHARD-v2 R59, R45)"
        for law, original, mutants in (
            (disposition, "self.authority != BoundAuthority::Write && entries.iter().any(|debit| debit.disposition == BoundDisposition::OweDebt)",
             ("false",)),
            (disposition, "seeding, delta, *client, supplied, tested,",
             ("seeding, delta, *client, Some(BoundDisposition::OweDebt), tested,",
              "seeding, delta, *client, supplied, false,", "true, delta, *client, supplied, tested,")),
            (commits, "| Judged::Owed { bound: lent, block, others: folded } => {", (" => {",)),
            (no_bit, "disclosure: cleared.then_some(CapacityDisclosure { table, index, scope, full, contributors, first_crossing, exact_bound }),", ("disclosure: Some(CapacityDisclosure { table, index, scope, full, contributors, first_crossing, exact_bound }),", "disclosure: (!cleared).then_some(CapacityDisclosure { table, index, scope, full, contributors, first_crossing, exact_bound }),")),
            (debt, "if !parent.owe(owner, &mut block, add) {",
             ("if false {",)),
            (lapse, "others.values_mut().for_each(|other| other.lapse(i64::MIN));",
             ("let _ = &mut others;", "others.values_mut().for_each(|other| other.lapse(i64::MAX));")),
            (owed, "let (free, debt) = pool::taken(candidate.free, before, add)?;",
             ("let (free, debt) = pool::taken(candidate.free, 0, add)?;",)),
            (owed, "if !candidate.accounts()?.conserved() { return None; }",
             ("",)),
            (bit, "pub const fn full(&self) -> bool { self.spent >= self.max }",
             ("pub const fn full(&self) -> bool { true }", "pub const fn full(&self) -> bool { self.spent + self.delta > self.max }")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_retired_shard_movement_leaves_reserved_wire_numbers_and_bound_authority(self):
        for shell, law, original, mutants in (
            ("system-xact", "only the commit judge can write a bound table",
             "bound: sys.as_ref().is_some_and(crate::bound::is_bound_table),", ("bound: false,",)),
            ("system-xact", "the retired system movement keeps its number and name reserved",
             'reserved 11;\n  reserved "move_bounds";', ("reserved 11;", 'reserved "move_bounds";')),
            ("system-xact", "a decoded mutation without an admitted kind is refused",
             '''let kind = required(mutation.kind, "a mutation's kind")?;''',
             ("let kind = mutation.kind.unwrap();",)),
            ("system-xact", "the retired Data movement refusal keeps its number and name reserved",
             'reserved "slice_coordinate_malformed", "iid_collision", "shard_moved",',
             ('reserved "slice_coordinate_malformed", "iid_collision",',)),
            ("system-xact", "the retired error kind keeps its number and name reserved",
             'reserved 101;\n  reserved "ERROR_KIND_CONFLICT_SHARD_MOVED";', ('ERROR_KIND_CONFLICT_SHARD_MOVED = 101;',)),
            ("owner-single-log", "MB5 Home owns every window on the single-log line",
             "hint.is_some_and(|hint| hint != HOME_OWNER)", ("false",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_bound_lives_as_long_as_the_definition_that_declares_it(self):
        shell = "bound-judge"
        end = "ends.push(bound::end_row(table, index, generation).ok_or(Refusal::EvidenceUnavailable)?.into());"
        for before in (
            "let generation = *committed.bounds.get(index).ok_or(Refusal::EvidenceUnavailable)?;\n            ",
            "for (index, generation) in abandoned(&committed.staged, &evolved) {\n            ",
        ):
            self.check_rejected_replacements(
                shell,
                "an ended bound leaves one row naming its generation, and none of its ledger rows is read or deleted (SHARD-v2 R59)",
                before + end, (before,),
            )
        for law, original, mutants in (
            ("a definition records every bound generation it ends in its own commit (SHARD-v2 R59)",
             "let ended = bounds::ended(judged, &overlay, &writes)?;", ("let ended: Vec<Write> = Vec::new();",)),
            ("a reclamation deletes a ledger row only under the stored end of its generation (SHARD-v2 R59)",
             "view.view.versions(&ends, &end)?.is_empty() || ", ("",)),
            ("a define begins a bound on stored rows only under a seed that counts them all (P11)",
             "generation)?.whole => generation,", ("generation).is_ok() => generation,",)),
            ("only the writer's own page seeds a bound, alone in its submission (P11)",
             "if !may_maintain(principal == SWEEP_PRINCIPAL, page)", ("if !may_maintain(true, page)",)),
            ("a seeding page is judged only at the decision it was read at and where the seed stands (P11)",
             "if head.cut.through.0 != page.basis { return Ok(Vec::new()); }", ("",)),
            ("a seeding page is judged only at the decision it was read at and where the seed stands (P11)",
             "held.whole, held.reached == page.after", ("held.whole, true", "false, held.reached == page.after")),
            ("a write charges a seeding ledger exactly for the rows the seed counts (P11)",
             "generation)?.counts(key)", ("generation).is_ok()",)),
            ("only the writer's own page reclaims bound rows, alone in its submission (SHARD-v2 R59)",
             "if !may_maintain(principal == SWEEP_PRINCIPAL, page)", ("if !may_maintain(true, page)", "if !may_maintain(principal == SWEEP_PRINCIPAL, true)")),
            ("a drop, or a define anew, ends every bound of the table's committed definition (SHARD-v2 R59)",
             "let next = if overlay.fresh.contains(table) { None } else { overlay.definition(table)? };",
             ("let next = overlay.definition(table)?;",)),
            ("a table the batch drops or defines anew spends against every bound unlent, reading no row of its earlier generation (SHARD-v2 R59)",
             "let opening = if self.overlay.fresh.contains(changed) {", ("let opening = if false {",)),
            ("a table the batch drops or defines anew spends against every bound unlent, reading no row of its earlier generation (SHARD-v2 R59)",
             "let fresh = self.overlay.fresh.contains(changed);", ("let fresh = false;",)),
            ("a fresh bound's parent is never lent and its blocks hold nothing (SHARD-v2 R59)",
             "self.rows.read_parent(BoundRow::new(self.max));\n            return Ok(BoundRow::new(self.max));",
             ("\n            return Ok(BoundRow::new(self.max));",)),
            ("an emptied block is deleted, never written empty, so a parent lists every block row there is (SHARD-v2 R59)",
             "if !parent.stores(owner, block).ok_or(Refusal::EvidenceUnavailable)? {", ("if false {",)),
            ("a redefine ends each bound it no longer declares under the same sum and scope, and moving the maximum ends none (SHARD-v2 R59)",
             "kept == *index && bound.evolves_to(now)", ("kept == *index", "bound.evolves_to(now)")),
            ("a bound's identity starts with its table's prefix and its generation's, so no declaration reads another's rows (SHARD-v2 R59)",
             "generation_prefix(table, index, *generation)", ("generation_prefix(table, index, 0)",)),
            ("a bound row's delete ends no index entry, as its put writes none (SHARD-v2 R59)",
             "rtdb_typed::bound::is_bound_table(table).then(||",
             ("false.then(||",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_total_declares_an_optional_escrowed_bound_that_a_redefine_moves_but_never_re_keys(self):
        shell = "total-bound"
        valid = "a total's bound is validated against the total it is declared on (SHARD-v2 R59, R45)"
        maximum = "a declared total bound admits an Int64 sum or the count, a distinct scope within the group and any nonnegative Int64 maximum (R59)"
        redefine = "a redefine moves a bound's maximum and never its sum or its scope, which its parents are keyed by (SHARD-v2 R59)"
        fixed = "a bound's sum and scope are the whole of what a redefine keeps fixed: the maximum is free, so lowering it reclaims (SHARD-v2 R59)"
        additive = "a total without a bound encodes as it did before (SHARD-v2 R59, additive)"
        data = "data.v1 carries a total's bound both ways, and an unbounded total says so (SHARD-v2 R59)"
        recorded = "a recorded definition carries a total's bound both ways (SHARD-v2 R59)"
        for law, original, mutants in (
            (valid, "bound.as_ref().is_none_or(|bound| bound.fits(group_by, sums,", ("bound.as_ref().is_none_or(|bound| true || bound.fits(group_by, sums,",)),
            (maximum, "&& i64::try_from(self.max).is_ok()",
             ("&& self.max > 0\n            && i64::try_from(self.max).is_ok()", "&& true")),
            (maximum, "&& self.scope.iter().all(|scoped| group_by.contains(scoped))", ("&& true",)),
            (redefine, "if !was.evolves_to(now) {", ("if false {",)),
            (fixed, "self.sum == next.sum && self.scope == next.scope", ("self.sum == next.sum", "true")),
            ("a redefine cannot begin a bound whose total counts erased rows (P11)",
             "matches!(index.kind, IndexKind::Total { keeps_erased: true, .. })", ("false",)),
            (additive, "#[serde(default, skip_serializing_if = \"Option::is_none\")]\n        bound: Option<TotalBound>", ("#[serde(default)]\n        bound: Option<TotalBound>",)),
            (data, 'bound: limit_of("total.limit", bound).map_err(field_refused)?.map(|bound| {', ("bound: None, /* .map(|bound| {",)),
            (data, "Some(bound) => Limit::Bound(proto::index_def::total::Bound {", ("Some(_) => Limit::Unbounded(proto::Empty {}), /* {",)),
            (recorded, "Some(bound) => Limit::Bound(proto::typed_index_def::total::Bound {", ("Some(_) => Limit::Unbounded(proto::Empty {}), /* {",)),
            (recorded, "let max = required(bound.max, \"the most of a total's bound\")?;", ("let max = 0;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_recorded_receipt_keeps_the_wire_and_runtime_route(self):
        for law, original, mutant in (
            ("a transaction record is the encoded record and nothing before it",
             "receipt_writer(&tx.receipt, false)?", "receipt_writer(&tx.receipt, true)?"),
            ("both durable writers append the answer at its canonical origin",
             "let length = answer.receipt_len(origin)", "let length = origin.len(0)"),
            ("both durable writers append the answer at its canonical origin",
             "answer.write(origin, bytes)", "answer.write(origin, Vec::new())"),
            ("both durable writers append the answer at its canonical origin",
             "if include_adapter { receipt.adapter.as_ref().map(adapter_message)", "if false { receipt.adapter.as_ref().map(adapter_message)"),
            ("the generated adapter bytes retain their decision arm",
             "answer::Adapter::Applied(body.encode_to_vec())", "answer::Adapter::Applied(Vec::new())"),
            ("the generated adapter bytes retain their decision arm",
             "answer::Adapter::Refused(body.encode_to_vec())", "answer::Adapter::Refused(Vec::new())"),
            ("replay refuses a placed database and settles the counter at Home",
             "if meta.placed() { return Err(rtdb_format::log_record::extension_unsupported()); }", ""),
            ("replay refuses a placed database and settles the counter at Home",
             "!adapter.has_alternative())\n                .map_or(HOME_OWNER,", "true)\n                .map_or(HOME_OWNER,"),
            ("a record opens at its first byte and states its fingerprint and receipt once",
             "recorded::split_record(bytes)", "recorded::split_record(&bytes[1..])"),
            ("both callers open one receipt at the origin that its bytes state",
             "Basis::new(origin.database, origin.position)", "Basis::new(origin.database, 0)"),
            ("both callers open one receipt at the origin that its bytes state",
             "let receipt = answer::split(answer)", "let receipt = answer::split(bytes)"),
            ("both callers open one receipt at the origin that its bytes state",
             "outcome: outcome_of(receipt.outcome)?,", "outcome: Outcome::Then,"),
            ("both callers open one receipt at the origin that its bytes state",
             "replayed: false,\n        erasure: receipt.erasure.map(Timestamp),", "replayed: true,\n        erasure: receipt.erasure.map(Timestamp),"),
            ("replaying an original derives the response flag and preserves its fields",
             "self.replayed = true;", "self.replayed = false;"),
            ("the original receipt schema reserves field five and the replay name",
             'reserved 5;\n  reserved "replayed";', 'optional bool replayed = 5;'),
            ("both callers open one receipt at the origin that its bytes state",
             "check_adapter_receipt(&decoded)?;", "let _ = &decoded;"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "error.code.name == error.kind.name()", "true"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "error.code.kind == error.kind, error.prior_use_unknown()", "true, error.prior_use_unknown()"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "error.prior_use_unknown(), received,", "false, received,"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "refusal_code(error, None)", "Some(proto::RecordedRefusalCode::Kind as i32)"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "refusal_label::lookup(REFUSAL_CODES, code)", "None"),
            ("both refusal paths use the same declaration and the complete kind with prior-use certainty",
             "refusal_code(&error, Some(code))", "refusal_code(&error, None)"),
            ("the resolved failed guard list is checked on write and retained on read",
             "failed_guards::declare(failed)", "failed_guards::declare(&[0])"),
            ("the resolved failed guard list is checked on write and retained on read",
             "outcome.try_map(Ok,", "outcome.try_map(|_| Ok(Vec::new()),"),
            ("the ordered decision pairs evidence before checking the applied head or the refused cause",
             "match receipt.outcome.paired(evidence)", "match None"),
            ("the ordered decision pairs evidence before checking the applied head or the refused cause",
             "if receipt.is_request_local() { return Err(invalid_record().with_prior_use_unknown()); }", ""),
            ("recording excludes every indication of a request-only reply",
             "request_only(self.replayed, &self.reservation_guard, transient)", "request_only(false, &self.reservation_guard, transient)"),
            ("recording excludes every indication of a request-only reply",
             "Evidence::Validated { .. } | Evidence::Unrecorded(_)", "Evidence::Validated { .. }"),
            ("the ordered decision pairs evidence before checking the applied head or the refused cause",
             "applied.matches_recorded_head(evidence_head(receipt.timed_cut()))", "true"),
            ("the ordered decision pairs evidence before checking the applied head or the refused cause",
             "error.code.kind == error.kind && error.code == adapter_resolve::recorded_refusal(cause).code", "true"),
            ("a record opens at its first byte and states its fingerprint and receipt once",
             "message.fingerprint.is_some() || message.receipt.is_some()", "false"),
            ("stored rows use the same receipt writer and decoder as transaction records",
             "super::outcome::receipt_of(payload)",
             "super::outcome::receipt_of(bytes)"),
        ):
            self.check_rejected_replacements("receipt-extension", law, original, (mutant,))

    def test_the_mark_fold_inputs_incarnation_tables_pruning_and_n1(self):
        """R79 §3.1, §6, CR6, CR8: the fold's incarnation, placed tables and pruning, and N = 1 header bytes."""
        for law, original, mutants in (
            ("the incarnation is the Restored marker's header control fields: its log position, its cap and its version (R79 §6)",
             "cap_position: restored.position,", ("cap_position: coordinates.version(marker_position)?,",)),
            ("the N = 1 structural law refuses a PLACED or HEADER_CONTROL header written through today's writer (R79 CR8)",
             "        if header.requires_extension() {\n            broken.push(", ("        if false {\n            broken.push(",)),
        ):
            self.check_rejected_replacements("mark-fold-inputs", law, original, mutants)

    def test_live_keyed_receipts_preserve_effect_and_namespace(self):
        for shell, law, original, mutants in (
            ("reservation-order", "only the keyed order conversion makes an undone reservation indeterminate (F1)",
             "        error.with_prior_use_unknown()\n    } else {",
             ("        error\n    } else {",)),
            ("reservation-order", "the retained Submit compares at the witnessed cutoff with the canonical request fingerprint (F1)",
             "|| crate::adapter::ordered_fingerprint(adapter, submit, request.client_admission_digest()))", ("|| Ok([0; 32]))",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_typed_decisions_refuse_unreadable_versions(self):
        for law, original, replacement in (
            ("typed guards and read-modify-write require the same effective visibility",
             "self.require_visible(&predicate.table, row)?;", "if !predicate.matches(row) { return Ok(false); } self.require_visible(&predicate.table, row)?;"),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.require_label(self.view.label_column(table), row)", "Ok(())"),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.require_label(self.view.label_column(table), row)", "self.require_label(None, row)"),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.visibility.get(table).map(String::as_str).or_else(|| self.view.view.label_column(table))",
             "self.visibility.get(table).map(String::as_str)"),
            ("a typed submit places the admitted principal scope on the writer decision",
             "visibility, turn, work, options, fences, order.custody_edep, write_admission, self.descendant_reader.clone(), &self.cancellation",
             "ReaderScope::Unrestricted.for_decision(), turn, work, options, fences, order.custody_edep, write_admission, self.descendant_reader.clone(), &self.cancellation"),
        ):
            self.check_rejected_replacements("decisions-refuse", law, original, (replacement,))

    def test_sql_writes_use_the_principal_decision_projection(self):
        for dispatch in (
            "crate::connection::submit_placed_write(&database, operations, options, open, visibility,",
            "crate::connection::open_placed_write(&database, options, visibility,",
        ):
            self.check_rejected_replacements(
                "decisions-refuse", "SQL write admission uses the same decision visibility for open and submit",
                dispatch, (dispatch.replace("visibility,", "rtdb_value::labels::DecisionVisibility::unrestricted(),"),),
            )

    def test_native_decisions_refuse_unreadable_versions(self):
        for law, original, replacement in (
            ("a native point guard checks version visibility before deciding",
             "require_version(visibility, rows.meta(), table, version)?;\n                }",
             "let _ = version;\n                }"),
            ("an OCC conflict checks visibility before judging changes in the history",
             "require_version(visibility, rows.meta(), table, version)?;\n        }",
             "let _ = version;\n        }"),
            ("native transactions carry the admitted principal scope",
             "ports.principal.decision_visibility(ports.database.name())",
             "rtdb_value::labels::DecisionVisibility::unrestricted()"),
        ):
            self.check_rejected_replacements("decisions-refuse", law, original, (replacement,))

    def test_a_terminal_head_cannot_keep_live_slots_or_discard_the_frozen_fired_index(self):
        self.check_rejected_replacements(
            "row-deadline-head",
            "terminal and split heads expose the frozen fired index",
            "Self::Frozen { through: Lsn(end), fired: roots.fired }",
            ("Self::Open(roots)", "Self::Frozen { through: Lsn(end), fired: None }"),
        )

    def test_a_row_deadline_fire_cannot_remove_the_pending_slot_at_publication(self):
        self.check_rejected_replacements(
            "row-deadline-head",
            "firing replaces the armed slot with the same event still pending",
            "*slot = Slot::FiredPending(fired);",
            ("self.0.remove(role);", ""),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the fired slot is included in the prepared index roots",
            "self.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await?",
            ("self.stage_rows(roots, BTreeMap::from([(row.clone(), Slots::default())])).await?",),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the row due notice shares the fired roots' head CAS",
            "self.publish_head_roots(staged).await",
            ("Ok(observed)",),
        )
        self.check_rejected_replacements(
            "row-deadline-head", "an annex is sent at the version of the head that it was opened from",
            "self.heads().set_annex(&self.db, head.version, bytes).await",
            ("self.heads().set_annex(&self.db, self.head().await?.version, bytes).await",),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the pool feed derives row due changes from the committed fired root in the head annex",
            "return Ok(FeedChangeKind::RowDue { fired_root });",
            ("",),
        )

    def test_a_reaction_slot_coalesces_changes_and_rearms_when_the_cursor_is_behind(self):
        coalescing = "a matching commit coalesces into one reaction slot at its custody address (R73)"
        rearm = "consuming the exact firing re-arms immediately if the cursor is behind (R73)"
        for law, original, mutants in (
            (coalescing, "match self.0.entry(REACTION_PURPOSE.to_owned())",
             ("match self.0.entry(changed_at.to_string())",)),
            (coalescing, "*observed_through = (*observed_through).max(changed_at);",
             ("*observed_through = changed_at;", "")),
            (rearm, "if !slot_step::wakes_again(slot.shown(), event_id.as_u128(), consumed_through, observed_through)? {",
             ("if true {", "if false {")),
            (rearm, "let armed = Armed { at_micros: 0, event_id };",
             ("let armed = Armed { at_micros: i64::MAX, event_id };",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_an_owner_cannot_defer_the_reaction_slot_outside_its_commit(self):
        law = "the owner frame stages one reaction per custody key before the same append binds its roots (R73)"
        for original, mutants in (
            ("roots = edits.stage(&index, roots, &mut timers, &mut refired, &mut ended).await.map_err(before_append)?;",
             ("roots = before;",)),
            ("let append = bind(roots)", ("let append = bind(before)",)),
            ("let armed = edit.apply(reactions.version(), slots)?;", ("let armed = None;",)),
            ("index.stage_rows_ending(roots, rows, self.transition)",
             ("index.stage_rows_ending(roots, BTreeMap::new(), self.transition)",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)
        transition = "both decisions observe their own rows before consuming the exact reaction firing (R73)"
        for original, mutants in (
            ("slots.observe_reaction(version.0, || self.next_event)",
             ("Ok(None)", "slots.observe_reaction(0, || self.next_event)")),
            ("slots.consume_reaction(event, through.0, || self.next_event)", ("Ok(None)",)),
        ):
            self.check_rejected_replacements("row-deadline-head", transition, original, mutants)

    def test_a_reaction_is_decided_with_its_source_append(self):
        law = "the unsharded owner projects its resolved transaction into the prepared deadline append (R73)"
        for original, mutants in (
            ("let decision = owner.decide(tx, write.reaction_edits, &write.erased_series)?;", ("let decision = ReactionDecision::new(write.version);",)),
            ("reactions::observe(interests, tx, self.head.snapshot().lineage_keys(), decision)", ("Ok(())",)),
            ("application = Self::with_reactions(application, decision);", ("let _ = decision;",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_a_retired_put_attachment_is_refused_before_any_write_loses_it(self):
        for law, original, mutants in (
            ("Put reserves the singular attachment and carries generations only in the repeated field",
             'reserved 4;\n  reserved "generation_unit";',
             ('GenerationUnit generation_unit = 4;', 'reserved 4;')),
            ("write frames reject retired fields before Prost discards them",
             "check_request_fields::<M>(&frame).map_err(refused_frame)?;",
             ("",)),
            ("a field that the table of its message does not have is refused",
             "Err(Outside::NoField) => return Err(Fault::NoField { message: &schema.name, number: tag }),",
             ("Err(Outside::NoField) => continue,",)),
            ("the refusal of an unread field names it and never says of an answer that nothing was applied",
             "    }), data::RefusalEffect::MayHaveApplied);\n    Status::with_details_and_metadata(",
             ("    }), data::RefusalEffect::NotApplied);\n    Status::with_details_and_metadata(",)),
            ("the refusal of an unread field names it and never says of an answer that nothing was applied",
             "if !unread_effect_unknown(mode) {", ("if unread_effect_unknown(mode) {",)),
            ("the refusal of an unread field names it and never says of an answer that nothing was applied",
             "SCHEMAS.walk(schema, bytes, admit_evidence(mode))", ("SCHEMAS.walk(schema, bytes, false)",)),
            ("the retired attachment check descends through all declared message fields",
             "field_route(wire == WireType::LengthDelimited, field.child, depth)",
             ("field_route(wire == WireType::LengthDelimited, None, depth)",)),
            ("the retired attachment check descends through all declared message fields",
             "self.check(body, &self.messages[index], admits, remaining)?;",
             ("",)),
            ("submit ingress uses the write frame codec",
             "streaming, request, move |request: Request<Streaming<SubmitRequest>>| async move { service.submit(request).await.map_err(WriteStatus::into_status) },\n                CheckedRequestCodec::default()",
             ("streaming, request, move |request: Request<Streaming<SubmitRequest>>| async move { service.submit(request).await.map_err(WriteStatus::into_status) },\n                ProstCodec::default()",)),
            ("publication ingress uses the write frame codec for stage and both publish forms",
             "proto::AdmitPublicationPartReply, CheckedRequestCodec::default())",
             ("proto::AdmitPublicationPartReply, ProstCodec::default())",)),
            ("publication ingress uses the write frame codec for stage and both publish forms",
             "proto::SubmitReply, KeyedRequestCodec::default())",
             ("proto::SubmitReply, ProstCodec::default())",)),
            ("publication ingress uses the write frame codec for stage and both publish forms",
             "server_streaming, request, move |request: Request<proto::PublishRequest>| async move { service.publish_pages(request).await.map_err(WriteStatus::into_status) },\n                KeyedRequestCodec::default()",
             ("server_streaming, request, move |request: Request<proto::PublishRequest>| async move { service.publish_pages(request).await.map_err(WriteStatus::into_status) },\n                ProstCodec::default()",)),
            ("the relay surfaces the rejected input after the preceding admitted replies",
             "if let Ok(error) = failed_input.try_recv() {\n                Err(WriteStatus::unsettled(error))?;",
             ("if let Ok(error) = failed_input.try_recv() {\n                let _ = error;",)),
        ):
            self.check_rejected_replacements("generation-floor", law, original, mutants)

    def test_erase_orders_cannot_replay_foreign_or_unreleased_work(self):
        for shell, law, original, mutant in (
            ("staged-publication", "family erase replay admits only its usual metadata and the committed erase release",
             "tx.staging_settlement().map(|_| tx.has_erasure_staging_release())", "None"),
            ("held-copy-subject-erase", "held retries preserve the member, scoped key, body refusal and fingerprint",
             "resolve_step::replay_receipt(stored.compare(fingerprint),", "resolve_step::replay_receipt(true,"),
            ("held-copy-subject-erase", "the held-copy namespace and admission must both agree",
             "crate::request::held_copies_namespace()", "crate::request::resolution_namespace()"),
            ("erasure-removal", "a resolution is checked against one effect and its canonical scoped retry",
             "units.is_sorted_by(|left, right| left < right)", "true"),
            ("erasure-removal", "only the first part takes the models of the named units at this cut",
             "resolve_step::takes_models(resolution.part)", "true"),
            ("erasure-removal", "resolution retries check the local member before reading a scoped key",
             "resolve_step::names_member(&resolution.member, &view.cut.basis.database_id())", "true"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_prepared_copies_are_counted_after_checking_every_held_attachment(self):
        for law, original, mutant in (
            ("a written step is checked against its own copy count",
             "count_puts(effects, unit)?, copies", "copies, copies"),
            ("each held put is counted under the preparation digest and every other effect is checked",
             "UnitDigest::of(carried).0 == unit", "true"),
            ("each held put is counted under the preparation digest and every other effect is checked",
             "stored: stored.contains(table)", "stored: true"),
            ("the copy count is checked both before and after the holds are read",
             "record.part, writes.len() as u64", "record.part, 0"),
            ("a missing hold answer reaches the caller and a closed attachment drops the copy",
             "admission::keep_copy(candidate.is_erased(unit))?", "true"),
            ("one preparation names the unit, key and canonical order",
             "admission::single_step(steps.next(), steps.next().is_some())", "steps.next()"),
        ):
            self.check_rejected_replacements("held-copy-subject-erase", law, original, (mutant,))

    def test_every_held_put_requires_its_hold_and_accepts_only_image_generations(self):
        shell = "held-copy-subject-erase"
        self.check_rejected_replacements(
            shell, "every judged held put checks attachment membership before its unit closures",
            "if table.is_legal_hold() { valid_held_attachments(row) } else { !row.units.iter().any(|unit| is_held_unit(unit) || is_held_preparation(unit) || is_held_source(unit)) }",
            ("true", "valid_held_attachments(row)", "if table.is_legal_hold() { valid_held_attachments(row) } else { true }",
             "if table.is_legal_hold() { valid_held_attachments(row) } else { !row.units.iter().any(|unit| is_held_unit(unit)) }",
             "if table.is_legal_hold() { valid_held_attachments(row) } else { !row.units.iter().any(|unit| is_held_unit(unit) || is_held_preparation(unit)) }"),
        )
        law = "a held put carries the units of its hold and of its record and the held unit of every plain unit of its image, and nothing but the image's generations beside them"
        self.check_rejected_replacements(shell, law, "None => held_unit(unit),", ("None => unit.clone(),",))
        self.check_rejected_replacements(shell, law, "units.insert(hold_unit(hold));", ("",))
        self.check_rejected_replacements(shell, law, "units.insert(held_source(&image.id));", ("", "units.insert(held_source(&image.place));"))
        self.check_rejected_replacements(
            shell, law, "if !hold_cover::copy_identity(hold.len(), same_source) { return false; }", ("",))
        self.check_rejected_replacements(shell, law, "Some(Value::Id(id)) if id == &image.id", ("Some(Value::Id(_))",))
        self.check_rejected_replacements(shell, law, "row.units.is_subset(&expected)", ("true",))
        self.check_rejected_replacements(
            shell, law, "expected.difference(&row.units).all(|unit| GenerationUnit::from_unit(unit).is_some())", ("true",))
        law = "the image binds the key bound to every unit, both coordinates and the exact encoded row"
        self.check_rejected_replacements(shell, law, "hold_cover::image_key(bytes.len(), MAX_KEY_BYTES)", ("true",))
        self.check_rejected_replacements(shell, law, " || !row.units.iter().all(|unit| key(unit))", ("",))
        self.check_rejected_replacements(shell, law, " || held_image(&row) != image", ("",))

    def test_index_preparation_honors_the_selected_stage_and_every_ordered_fate(self):
        holder = "index preparation prefers the live holder and reads the seed for that bound"
        request = "renewal sees lease ownership and liveness at this preparation and the actual committed definition"
        apply = "held index stages keep their order and new stages follow with their own seeds"
        for law, original, mutant in (
            (holder, "named(true).or_else(|| named(false))", "named(false)"),
            (holder, "seeded: committed.seeded(&index.name, bound)", "seeded: None"),
            (request, "own: held.owner == lease.owner", "own: true"),
            (request, "live: stage_live_at(time, held.expires_at_micros)", "live: false"),
            (request, "staging::renewal(target == &committed.def,", "staging::renewal(true,"),
            (apply, "staging::Fate::Stays => staged.push(held.clone()),", "staging::Fate::Stays => {}"),
            (apply, "for at in &plan.added", "for at in plan.added.iter().rev()"),
        ):
            self.check_rejected_replacements("stage-leases", law, original, (mutant,))

    def test_the_sweep_keeps_every_entry_of_each_table_and_key_run(self):
        law = "each table and key run selects its complete original range for the sweep"
        for original, mutant in (
            ("(&entry.table, entry.key.as_slice())", "(&entry.table, &entry.key[..0])"),
            ("sweep_page::runs(&rows)", "sweep_page::runs(&rows).into_iter().skip(1)"),
            ("entries.get(start..end)", "entries.get(start..start + 1)"),
            ("sweep_expired_group(view, table, key, group, &mut writes)?;", ""),
        ):
            self.check_rejected_replacements("expiry-sweep", law, original, (mutant,))

    def test_held_puts_take_the_accounted_places_and_check_the_entire_destination_set(self):
        self.check_rejected_replacements(
            "held-copy-subject-erase", "a standing unit missing from all versions has a place in the refusal",
            "pub const MAX_UNFOUND: usize = 256;", ("pub const MAX_UNFOUND: usize = 0;",))
        law = "the judge takes each owed copy once by its accounted place and checks every destination before emitting the puts"
        for original, mutants in (
            ("account.puts.iter().map(|at|", ("account.puts.iter().skip(1).map(|at|",)),
            ("found.get_mut(*at).and_then(Option::take)", ("found.get_mut(0).and_then(Option::take)", "found.get(*at).cloned().flatten()")),
            ("view.require_hold_destinations(copies.iter().map(Row::key).collect())?;",
             ("", "view.require_hold_destinations(copies.iter().take(1).map(Row::key).collect())?;")),
            ("emitted.extend(copies.into_iter().map(|row|", ("emitted.extend(copies.into_iter().skip(1).map(|row|",)),
        ):
            self.check_rejected_replacements("held-copy-subject-erase", law, original, mutants)

    def test_an_erase_that_named_a_held_unit_leaves_no_copy_whichever_comes_first(self):
        shell = "held-copy-subject-erase"
        law = "no copy is made of a version whose held unit an erase named, in its own batch or before it, and the erase goes on"
        self.check_rejected_replacements(
            shell, law, "if closing.contains(*unit) { Ok(true) } else { view.is_erased(unit) }",
            ("Ok(closing.contains(*unit))", "view.is_erased(unit)"))
        self.check_rejected_replacements(shell, law, "Err(Barred::Closed(_)) => true,", ("Err(Barred::Closed(_)) => false,",))
        self.check_rejected_replacements(
            shell, "both copying paths of an erase take their copy from the one function",
            "let copy = kept_copy(view, hold, source, image, &closing, database)?;",
            ("let copy = Some(held_copy(hold, source, image, &closing, database));",))
        self.check_rejected_replacements(
            shell, "both copying paths of an erase take their copy from the one function",
            "for _ in 0..account.lost { losses.add(LossKind::NotCopied, &hold.id); }", ("",))
        self.check_rejected_replacements(
            shell, "the judge refuses an erase whose held units do not stand beside their own units",
            "|| !crate::erase::names_its_held_units(erase)", ("",))
        self.check_rejected_replacements(
            shell, "an erase names each held unit beside its own unit, none under a hold, and no mark of a preparation and no record",
            "erase.hold.is_some(), paired",
            ("false, paired", "erase.hold.is_some(), None"))
        self.check_rejected_replacements(
            shell, "an erase names each held unit beside its own unit, none under a hold, and no mark of a preparation and no record",
            "is_held_preparation(unit), is_held_source(unit)", ("false, is_held_source(unit)", "is_held_preparation(unit), false"))
        self.check_rejected_replacements(
            shell, "an erase names each held unit beside its own unit, none under a hold, and no mark of a preparation and no record",
            "is_held_unit(unit).then(|| companions.contains(unit))", ("None", "is_held_unit(unit).then_some(true)"))
        self.check_rejected_replacements(
            shell, "the evidence of a held erase covers every unit its copies would carry",
            ".flat_map(rtdb_typed::erase::source_attachments);", (".flat_map(|image| image.units.clone());",))

    def test_an_older_cut_shows_no_copy_of_an_erase_that_closed_later(self):
        for law, original, mutants in (
            ("a fork takes the original span at its own cut and installs the returned end",
             "fork_span(preparation.first, preparation.state, preparation.ended, cut.0)?",
             ("fork_span(preparation.first, preparation.state, preparation.ended, u64::MAX)?",)),
            ("each snapshot span advances from the last accepted end",
             "through = ended;", ("through = Some(first);", "through = Some(0);")),
            ("the first closing position after the feed cut is reported",
             ".map(Version).min()", (".map(Version).max()",)),
            ("the copies hidden at a cut are those of the erases that closed after it",
             "final_later(preparation.state, preparation.first, preparation.ended, cut.0)", ("false", "preparation.ended.is_some()",)),
            ("a head at an older cut hides the copies of the erases that closed after it",
             "        masks.close_units(hidden, rtdb_value::timestamp::Timestamp::MAX);\n", ("",)),
            ("an admitted cut keeps the head as a read there sees it",
             "        let head = masked.unwrap_or(head);\n", ("",)),
            ("every read of a log's rows is made over the head at its cut",
             "    let shown = root.read_at(cut.basis.version());\n    let root: &HeadState = &shown;\n", ("",)),
            ("an analytical reader keeps the head as a read at its cut sees it",
             "        let head = head.read_at(cut).head.into_owned();\n", ("",)),
            ("only the head of a read at one cut hides later copies, and one function makes it",
             "match self.0.read_at(cut.basis.version()) {", ("match std::borrow::Cow::Borrowed(&self.0) {",)),
            ("the files answer a seek at a cut only for the head of a read there",
             "&self, head: &HeadAt<'_>, table: &TableRef, seeks:", ("&self, head: &HeadState, table: &TableRef, seeks:",)),
            ("an ordered reader holds the head of a read at its cut",
             "let head = head.read_at(cut).resident(tables).await?;", ("let head = head.read_at(head.cut()).resident(tables).await?;",)),
            ("the typed sections take their cut from the head of the read",
             "    let cut = head.selected();\n", ("    let cut = head.cut();\n",)),
        ):
            self.check_rejected_replacements("held-copy-subject-erase", law, original, mutants)
        for original, mutant in (
            ("persisted::seek_ranges(head.fold(), &self.0, table, head.selected(), seeks,", "persisted::seek_ranges(head.fold(), &self.0, table, cut, seeks,"),
            ("persisted::seek_row_window(head.fold(), &self.0, table, head.selected(), range,", "persisted::seek_row_window(head, &self.0, table, head.cut(), range,"),
        ):
            self.check_forbidden_replacements("held-copy-subject-erase", "rows of an older cut read past the head of a read", original, (mutant,))
        for law, original, mutant in (
            ("an ordered reader seeks over another head or at another cut than its own",
             "persisted::seek_iid_window(\n            self.head.fold(), self.storage.engine_files(), table, self.cut,",
             "persisted::seek_iid_window(\n            self.head.fold(), self.storage.engine_files(), table, self.head.cut(),"),
            ("a seek is given a head and a cut apart from each other",
             "let found = source.range.seek_projected(\n",
             "let found = rtdb_fold_persisted::persisted::seek_projected_with_zone_map(\n            source.head.fold(), source.storage.engine_files(),\n"),
        ):
            self.check_forbidden_replacements("held-copy-subject-erase", law, original, (mutant,))

    def test_a_hold_copies_what_it_is_on_and_nothing_else(self):
        shell = "held-copy-subject-erase"
        for law, original, mutants in (
            ("both copying paths of an erase take their copy from the one function",
             "covered(&closed, |version| hold.covers(&version.source.table, version.image));", ("covered(&closed, |_| true);", "covered(&closed, |_| false);")),
            ("the copies written ahead of an erase are of the versions that its decision counts",
             "            .filter(|hold| hold.covers(&source.table, image)).map(|hold| {", ("            .map(|hold| {",)),
            ("a hold covers a version by the units of its image, or because it names the record in that table",
             "image.units.iter().any(|unit| self.on.contains_key(unit))", ("true", "image.units.iter().all(|unit| self.on.contains_key(unit))")),
            ("a hold covers a version by the units of its image, or because it names the record in that table",
             " || self.rows.iter().any(|(named, id)| named == table && *id == image.id)", ("",)),
            ("a hold covers a version by the units of its image, or because it names the record in that table",
             "named == table && *id == image.id", ("*id == image.id", "named == table")),
            ("the records that a hold names are of tables that an erase copies", "table.is_legal_hold(), binding::is_system_table(table)", ("false, false",)),
            ("a hold is on ordinary units alone and on at least one", "MAX_KEY_BYTES, hold.on.len()", ("MAX_KEY_BYTES, 1",)),
            ("a hold is on ordinary units alone and on at least one", "is_shown_on_a_copy(unit), GenerationUnit::from_unit(unit).is_some()", ("is_shown_on_a_copy(unit), false",)),
            ("the copy membership rule sees the record tag and the exact hold suffix", 'unit.strip_prefix(b"hold:").map(<[u8]>::len)', ("Some(32)", "None")),
            ("the judge refuses a hold that names no unit or a unit of another kind",
             "!crate::erase::names_what_it_is_on(hold)", ("hold.id.is_empty()",)),
            ("an erase whose hold names a standing unit that no closed version carries is refused before anything is counted or written, and any other such unit is told by its place",
             ".map_err(|places| Refusal::HoldUnfound { mutation, places })?;", (".unwrap_or_default();",)),
            ("an erase whose hold names a standing unit that no closed version carries is refused before anything is counted or written, and any other such unit is told by its place",
             "losses.unfound(unfound);", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_erase_tells_what_it_took_from_the_holds_and_its_commit_does_not(self):
        shell = "held-copy-subject-erase"
        law = "an erase counts each standing copy it ends once under its hold, and a lift counts none"
        self.check_rejected_replacements(shell, law, "&& !closing.contains(&hold_unit(hold))", ("",))
        self.check_rejected_replacements(shell, law, ".is_some_and(|standing| !standing.units.is_disjoint(&erase.units))", (".is_some()",))
        self.check_rejected_replacements(shell, law, "if overlay.stored(table, key)?.is_none() && let Some(losses)", ("if let Some(losses)",))
        self.check_rejected_replacements(shell, law, "losses.add(LossKind::Removed, hold);", ("",))
        self.check_rejected_replacements(shell, law, "tallies.insert(ordinal, losses);", ("let _ = losses;",))
        law = "a list of held losses that its bound cuts tells how many lines it left out, and no debug output prints a hold"
        self.check_rejected_replacements(shell, law, "omitted: total - lines.len() as u64, lines,", ("omitted: 0, lines,",))
        self.check_rejected_replacements(shell, law, "unfound.len().saturating_sub(MAX_UNFOUND) as u64", ("0",))
        self.check_rejected_replacements(shell, law, 'f.write_str("HoldName(..)")', ('write!(f, "{:?}", self.0)',))
        for law, name in (("the wire reply of an erase prints no hold", "Loss"), ("the stored record of an erase prints no hold", "Line")):
            shown = f'f.debug_struct("{name}").field("kind", &self.kind)'
            self.check_rejected_replacements(shell, law, shown, (f'f.debug_struct("{name}").field("hold", &self.hold).field("kind", &self.kind)',))
        self.check_rejected_replacements(
            shell, "the wire generator derives no Debug for a held loss",
            'config.skip_debug([".rtdb.data.v1.HeldLosses.Loss"]);', ("",))
        self.check_rejected_replacements(
            shell, "the record generator derives no Debug for a held loss",
            'config.skip_debug([".rtdb.tx.HeldErasureLosses.Line"]);', ("",))
        law = "a replayed record names the held losses of each of its erases and of nothing else, and a missing copy only under that erase's hold"
        self.check_rejected_replacements(shell, law, "let (at, lost) = losses.next().ok_or_else(invalid_record)?;",
            ("let Some((at, lost)) = losses.next() else { continue };",))
        self.check_rejected_replacements(shell, law, "|| !lost.fits(erase.hold.as_ref())", ("",))
        self.check_rejected_replacements(shell, law, "|| losses.next().is_some() ||", ("||",))
        self.check_rejected_replacements(shell, law, "|| !tx.metadata.is_empty() || !tx.held_losses.is_empty()", ("|| !tx.metadata.is_empty()",))
        self.check_rejected_replacements(shell, "the ledger notice of an erase repeats its record's held losses",
            ".with_held_losses(tx.held_losses.clone())", ("",))
        self.check_rejected_replacements(shell, "the stored receipt repeats the held losses of its ledger entry",
            "&& self.held_losses == entry.held_losses &&", ("&&",))

    def test_no_subject_erase_masks_purges_or_refuses_a_held_copy(self):
        shell, law = "held-copy-subject-erase", "no subject erase masks, purges or refuses a held copy"
        judged = "// No write lands a row carrying a unit an erase ordered at or before this decision closed.\n                    "
        put = judged + "let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));"
        filtered_put = judged + (
            "let units: Vec<Vec<u8>> = erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()"
            ".filter(|unit| !self.closing.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)).collect();"
        )
        for suffix, original, mutants in (
                        (": K9 refuses a held copy's append only by a unit the shared selector lands for it (SHARD-v2 §5.1 K9)",
             "Effect::Put { table, cells, .. } if *table != receipts => crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()",
             ("Effect::Put { table,  .. } if *table != receipts => Vec::new().into_iter()",)),
        ):
            self.check_rejected_replacements(shell, law + suffix, original, mutants)
        self.check_rejected_replacements(
            shell, "an ordinary write checks every unit it lands, including the units of a held row",
            put, (filtered_put, judged + "let units = Vec::new();"))
        self.check_forbidden_replacements(
            shell, law + ": no decision exempts a held copy's units by its own erase (R75)", put, (filtered_put,))

    def test_native_row_and_catalog_effects_cannot_bypass_the_hold_judge(self):
        self.check_rejected_replacements(
            "held-image-erasure", "native row and catalog effects cannot bypass the typed hold judge",
            "clear_untyped(effects.tables())",
            ("clear_untyped(effects.rows.iter().map(RowEffect::table))",
             "clear_untyped(effects.catalog.iter().map(CatalogEffect::table))",
             "clear_untyped([])"),
        )
        self.check_rejected_replacements(
            "held-image-erasure", "an untyped write is refused every schema of the engine and of the typed tables",
            "may_touch(Caller::Untyped, owner(&table.schema, &table.table), Act::Put)",
            ("true", "may_touch(Caller::Typed, owner(&table.schema, &table.table), Act::Put)"),
        )
        self.check_rejected_replacements(
            "held-image-erasure", "an untyped write is applied only from an arm that was cleared whole",
            "self.author = arm.author();", ("",),
        )
        self.check_rejected_replacements(
            "held-image-erasure", "a decision stages effects only under the author that made them",
            "author.stages(&tx.effects)?;", ("", "let _ = author.stages(&tx.effects);"),
        )
        self.check_rejected_replacements(
            "held-image-erasure", "only the decisions of the database make the engine's author",
            "pub(super) fn writes() -> Author", ("pub(crate) fn writes() -> Author",),
        )
        self.check_rejected_replacements(
            "held-image-erasure", "a statement is refused the schemas a native transact is refused",
            "if !untyped_may_write(table) {", ("if false {",),
        )

    def test_a_reaction_matches_after_applying_its_enrollment_edits(self):
        law = "the owner matches the selected branch's row effects against its edited enrollment registry (R73)"
        for original, mutants in (
            ("self.select_edits(principal, ops, &mut decision)?;", ("",)),
            ("self.after(&decision.enrollments, at)", ("self.after(&[], at)",)),
            ("observe(&registry.as_ref().unwrap_or(self).interests, &mut decision)?;", ("observe(&self.interests, &mut decision)?;",)),
            ("entries.insert(interest.id, AdmittedInterest::new(*principal, interest.clone(), at));", ("",)),
            ("entries.remove(id);", ("",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_a_reaction_cursor_guard_binds_the_enroller_and_selected_frame(self):
        law = "the cursor must name its own enrollment and consume its firing in the selected append (R73)"
        self.check_rejected_replacements("row-deadline-head", law,
            "let ops = submission.applied_ops(*branch).ok_or_else(invalid_frame)?;\n                Some((*submission.principal(), ops))",
            ("let ops = submission.applied_ops(rtdb_typed::submit::Branch::Primary).ok_or_else(invalid_frame)?;\n                Some((*submission.principal(), ops))",))
        guard = "the reaction advance uses the same enroller and slot guard in both decisions (R73)"
        for original, mutants in (
            ("entry.require_principal(principal)?;", ("",)),
            ("decision.consume(address, *event, *through)?;", ("",)),
        ):
            self.check_rejected_replacements("row-deadline-head", guard, original, mutants)
        self.check_rejected_replacements("row-deadline-head", "the owner principal must match the charged reaction enrollment (R73)",
            "if enroller != principal {", ("if false {",))

    def test_a_reaction_restore_and_its_checkpoint_use_the_deciding_slot_root(self):
        law = "the reaction checkpoint is reserved with its decided frame and the restore reuses the slot tree (R73)"
        for original, mutants in (
            ("index.stage_rewind(roots, rewind.clone()).await?",
             ("(roots, BTreeMap::new())",)),
            ("index.record_reaction_cut(next, reactions.version()).await?", ("next",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_a_fork_inherits_slots_through_its_create_only_head_put(self):
        law = "a birth installs its prospective slots against the exact child root before the create-only put (R73)"
        self.check_rejected_replacements(
            "row-deadline-head", law,
            "let birth = Birth { image: ColdImage { root, cut, basis }, feed_key, annex };",
            ("let birth = Birth { image: ColdImage { root: Bytes::new(), cut, basis }, feed_key, annex };",
             "let birth = Birth { image: ColdImage { root, cut, basis }, feed_key, annex: Bytes::new() };"),
        )

    def test_a_reaction_has_one_public_submit_path(self):
        self.check_rejected_replacements(
            "row-deadline-head", "public reaction edits lower into the selected Submit mutation (R73)",
            "Some(Op::Reaction(edit)) => Ok(tx::Mutation::Reaction(typed_wire::reaction_from_wire(edit)?)),",
            ("Some(Op::Reaction(_)) => Err(DataSubmitError::RequiresOrderedControl),",),
        )

    def test_a_reaction_interest_matches_a_group_of_changes_once(self):
        law = "a reaction interest is considered once per changed table and member after grouping its rows (R73)"
        for original, mutants in (
            ("groups.entry((table, place))", ("groups.entry((table, key))",)),
            ("if interests.enrolled.precedes(&interest.id.into(), at) { continue; }", ("",)),
            ("if interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }", ("",)),
            ("first_within(&hashes, next, range.start(), range.end())", ("first_within(&hashes, 0, range.start(), range.end())",)),
            ("if !met { continue; }", ("",)),
            (".ok_or_else(invalid_key)?;\n                decision.observe(address);", (".ok_or_else(invalid_key)?;",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_an_embedded_reaction_settles_with_its_rows_and_receipt(self):
        shell = "row-deadline-head"
        self.check_rejected_replacements(shell,
            "the embedded decision validates the reaction before publishing its rows and receipt (R73)",
            "state.apply_reactions(position, selected, &decided.writes, self, &mut effects.feed, erased, super::Taken::Own(&decided.writes),\n                &ErasedAddresses::default(), &lost)", ("Ok(())",))
        law = "the embedded owner selects and applies through the shared reaction decision (R73)"
        for original, mutant in (
            ("self.reactions.decide(at, selected, |interests, decision|", "self.reactions.decide(at, None, |interests, decision|"),
            ("edit.apply(observed.version(), &mut slots)?;", ""),
            ("self.deadlines.replace(row.clone(), slots);", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_custody_duty_keeps_its_wake_separate_from_erasable_payload(self):
        shell = "row-deadline-head"
        placement = "a custody duty's rows use its placed key and have no lifetime (R63)"
        separation = "only the duty wake owns the deadline and only the payload carries units and bytes (R63)"
        completion = "a duty completion guards the observed wake at its read cut (R63)"
        for law, original, mutants in (
            (placement, "place_by: Some(PlaceBy::place()),", ("place_by: None,",)),
            (placement, "id, place: self.place.clone(), units, valid: ValidTime::ALWAYS, expires: None, columns,",
             ("id, place: vec![0], units, valid: ValidTime::ALWAYS, expires: None, columns,",
              "id, place: self.place.clone(), units, valid: ValidTime::ALWAYS, expires: Some(0), columns,")),
            (separation, "row_key(&self.place, &wake)", ("row_key(&self.place, &body)",)),
            (separation, "row(wake, BTreeSet::new(), BTreeMap::new()),", ("row(wake, units.clone(), BTreeMap::new()),",)),
            (separation, "row(body, units, BTreeMap::from", ("row(body, BTreeSet::new(), BTreeMap::from",)),
            (completion, "Guard::Unchanged { predicate: self.predicate([id]), since }",
             ("Guard::Absent { predicate: self.predicate([id]) }",)),
            ("a duty enrollment arms in the same submission arm as both puts (R63)",
             "[put(0), put(1), deadline]", ("[put(0), put(1)]", "[put(0), deadline]")),
            ("a duty completion deletes both rows under the observed wake guard (R63)",
             "let mutations = address.row_ids().map(", ("let mutations = [id].map(",)),
            ("a duty completion deletes both rows under the observed wake guard (R63)",
             "units: Vec::new(),", ("units: wake.units.iter().cloned().map(Bytes::from).collect(),",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_adapter_submission_commits_only_inside_its_window_on_its_assigned_time(self):
        judged = "a history window refuses an assigned time below not_before as Early and at or past before as Late"
        appended = "a submission's window is judged on its assigned time, and a time outside it is an appended refusal"
        recorded = "an appended submission is recorded at its judged time and a refusal writes only its ordered escrow maintenance"
        for law, original, replacement in (
            (judged, "            if assigned < not_before {\n                Err(WindowSide::Early)\n            } else {\n                Ok(())\n            }",
             "            if false {\n                Err(WindowSide::Early)\n            } else {\n                Ok(())\n            }"),
            (judged, "            if assigned >= before {\n                Err(WindowSide::Late)\n            } else {\n                Ok(())\n            }",
             "            if assigned > before {\n                Err(WindowSide::Late)\n            } else {\n                Ok(())\n            }"),
            (judged, "} else if assigned >= before {", "} else if false {"),
            (appended, "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            time.0,\n        ) {",
             "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            observed.0,\n        ) {"),
            (appended, "            time.0,\n        ) {\n            return Ok(Resolution::Append(PreparedBatch {",
             "            time.0,\n        ) {\n            return Err(Refusal::OutsideWindow(side));\n            #[allow(unreachable_code)]\n            return Ok(Resolution::Append(PreparedBatch {"),
            ("a selected arm attributes its materialization refusal",
             "_ if submit.alternative.is_some() => cause.at(branch.into()),", "_ if submit.alternative.is_some() => cause,"),
            ("a selected arm attributes its materialization refusal",
             "        Refusal::BindingUnread { .. } | Refusal::BindingParked | Refusal::AssertFailed { .. }\n        | Refusal::BasisAfterPredecessor { .. } | Refusal::BasisRetired { .. } => cause,\n        _ if submit.alternative.is_some() => cause.at(branch.into()),",
             "        _ if submit.alternative.is_some() => cause.at(branch.into()),"),
            ("a selected arm attributes its materialization refusal",
             "Refusal::DescendantBindingUnread { bindings, .. } => Refusal::DescendantBindingUnread { bindings, branch },",
             "Refusal::DescendantBindingUnread { bindings, branch } => Refusal::DescendantBindingUnread { bindings, branch },"),
            (recorded, "position), system_time: batch.time() };", "position), system_time: now };"),
            (recorded, "let effects = reclaim_effects(batch.reclaimed_bounds(), cut)?;",
             "let effects = Vec::new();"),
        ):
            self.check_rejected_replacements("adapter-window", law, original, (replacement,))

    def test_commit_relative_deadlines_depend_on_the_ordered_commit_time(self):
        for law, original, mutants in (
            ("a selected deadline edit receives its commit time only after the ordered time is assigned",
             "let time = assign_time(previous)?;",
             ("let time = observed;",)),
            ("a relative row deadline and a row commit term use the same commit instant resolver",
             "let relative_instant = |plus_micros| Instant::CommitTime { plus_micros }.at_commit(time);",
             ("let relative_instant = |plus_micros| plus_micros;",
              "let relative_instant = |plus_micros| Instant::CommitTime { plus_micros }.at_commit(Timestamp(0));")),
            ("deadline materialization reads the ordered batch identity",
             "row_deadline_receipt(edit, mutation, identity.fingerprint, identity.time, identity.position)",
             ("row_deadline_receipt(edit, mutation, identity.fingerprint, Timestamp(0), identity.position)",)),
            ("a granted write supplies the grant's time to the same Submit judge",
             "assignment.map(AssignedTime::time).map_err(Refusal::from)",
             ("Ok(now)",)),
        ):
            self.check_rejected_replacements("adapter-window", law, original, mutants)

    def test_mixed_deadline_minimum_uses_the_ordered_commit_and_records_the_winning_arm(self):
        for law, original, mutants in (
            ("a mixed deadline minimum resolves both terms at the assigned commit time and settles the smaller instant",
             "at_micros.min(relative_instant(plus_micros))",
             ("at_micros.max(relative_instant(plus_micros))", "at_micros.min(plus_micros)",
              "at_micros.min(Instant::CommitTime { plus_micros }.at_commit(Timestamp(0)))")),
            ("a mixed deadline receipt records its selected arm with absolute winning a tie",
             "if armed.at_micros == at_micros {",
             ("if armed.at_micros != at_micros {",)),
        ):
            self.check_rejected_replacements("adapter-window", law, original, mutants)

    def test_the_submission_judge_uses_the_ordered_grant_for_writes(self):
        self.check_rejected_replacements(
            "adapter-judge-step",
            "the submission judge uses the ordered grant and assigns an observed time only for a validation",
            "assignment.map(AssignedTime::time).map_err(Refusal::from)",
            ("Ok(now)",),
        )

    def test_adapter_callers_bind_the_pure_judge_step_functions(self):
        for law, original, replacement in (
            (
                "HistoryWindow::between delegates bound ordering to judge_step::valid_between",
                "valid_between(not_before.0, before.0)",
                "true",
            ),
            (
                "HistoryWindow::judge delegates window checking to judge_step::judge_window",
                "judge_window(self.bounds(), assigned.0)",
                "Ok(())",
            ),
            (
                "SubmitJudge::judge_at delegates receipt replay and conflict judgement to judge_step::decide_receipt",
                "match judge_step::decide_receipt(receipt_state) {",
                "match judge_step::ReceiptStep::Proceed {",
            ),
            (
                "SubmitJudge::judge_at delegates next position and Timestamp::MAX refusal to judge_step::next_position",
                "judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))",
                "Some(head.cut.through.0 + 1)",
            ),
            (
                "SubmitJudge::judge_at delegates window short-circuit before guards to judge_step::judge_within",
                "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            time.0,\n        ) {",
                "        if let judge_step::WindowDecision::Outside(side) = judge_step::WindowDecision::Admitted {",
            ),
            (
                "guard_conflict delegates Unchanged basis ordering to judge_step::check_unchanged_basis",
                "if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {",
                "if let Err(predecessor) = Ok::<(), u64>(()) {",
            ),
            (
                "selected delegates primary guard folding to judge_step::fold_guards",
                "judge_step::fold_guards(&checks)",
                "Ok(())",
            ),
            (
                "table_changes delegates readable-window basis retirement to judge_step::retired_basis",
                "if judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {",
                "if false {",
            ),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (replacement,))

    def test_embedded_indexed_guard_uses_the_retained_registry_dependency(self):
        law = "embedded indexed guards capture the same retained registry basis and judge its ordered dependency"
        for original, mutant in (
            ("let at = since.map_or(db.head, |version| version.0);", "let at = db.head;"),
            ("if at < db.retention.floor {", "if false {"),
            ("table.rows.range::<Vec<u8>, _>(lo..hi).flat_map(|(_, events)| table.visible(events, |event| event.erased(erased)))",
             "table.rows.range::<Vec<u8>, _>(lo..hi).flat_map(|(_, events)| table.visible(events, |_| false))"),
            ("db.match_witness(&basis.registry, Use::Unchanged, scope, cut.system_time, false, erased)",
             "Ok(None)"),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (mutant,))

    def test_indexed_guards_use_one_retained_selection(self):
        shell = "adapter-judge-step"
        for law, original, replacement in (
            ("indexed absence checks only the resolved data destinations",
             "Places::Registry(indexed(predicate, registry_at(claim).map(Version))?.data.as_ref())", "Places::Own(predicate)"),
            ("indexed absence checks only the resolved data destinations",
             "if predicate.valid.before_present(view.time) { return Ok(Some(head.cut.through)); }", ""),
            ("indexed Unchanged combines the registry dependency and the selected data predicate at the requested basis",
             "else { return Ok(Some(predecessor)); };\n            let Some(asked)", "else { return Ok(None); };\n            let Some(asked)"),
            ("indexed Unchanged combines the registry dependency and the selected data predicate at the requested basis",
             "let selection = indexed(predicate, registry_at(claim).map(Version))?;", "let selection = indexed(predicate, None)?;"),
            ("indexed Unchanged combines the registry dependency and the selected data predicate at the requested basis",
             "registry: registry_changed.map(|at| at.0),", "registry: None,"),
            ("indexed guards replay scoped registry histories at their retained basis and require the owning topology",
             "rows_since(view, &table, &range, cut.basis.version())?", "rows_since(view, &table, &range, view.cut.basis.version())?"),
            ("indexed guards replay scoped registry histories at their retained basis and require the owning topology",
             "        return Ok(Err(History(ChangeError::Unavailable)));\n    }",
             "        return Ok(Ok(IndexedGuardSelection { data: None, registry_changed: None }));\n    }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_ordered_membership_replay_uses_the_admitted_registry_selection(self):
        law = "membership replay uses its ordered interval, fixed valid window and registry scope"
        for original, replacement in (
            (".filter_map(|key| membership.member(&key))", ""),
            ("columns.len() == membership.arity", "columns.len() == 1"),
            ("&& membership.valid.is_none_or(|window| row.valid.from < window.to && row.valid.to.is_none_or(|end| end > window.from))", ""),
            ("&& access.admits(visibility.and_then(|column| row.visibility_label(column))))",
             "&& true)"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_submit_refusal_work_follows_the_admitted_attempt(self):
        for law, original, replacement in (
            ("submit work counts only reached guards and mutations",
             "if let Some(work) = view.work { work.guard_checked(); }", ""),
            ("submit work counts only reached guards and mutations",
             " && !matches!(op, Mutation::Observe(_))", ""),
            ("submit work counts only reached guards and mutations",
             "if let Some(work) = judged.work && !matches!(op, Mutation::Observe(_)) { work.mutation_checked(); }", ""),
            ("ordered failure recovery precedes a definitive epoch refusal and receipt disclosure cannot settle a key",
             "authority_step::submit_failure(rtdb_database::errors::erase_acknowledged_late(&error), error.prior_use_unknown())",
             "authority_step::submit_failure(false, error.prior_use_unknown())"),
            ("ordered failure recovery precedes a definitive epoch refusal and receipt disclosure cannot settle a key",
             "SubmitFailure::Unsettled => return Ok(indeterminate_submit(unsettled_write_reason(writer.database, &error))),",
             "SubmitFailure::Unsettled => return Err(write_refused(&error)),"),
            ("ordered failure recovery precedes a definitive epoch refusal and receipt disclosure cannot settle a key",
             "self.submit_receipt(writer.database, &receipt, exact, order.commit_requirement)",
             "self.submit_receipt(writer.database, &receipt, None, order.commit_requirement)"),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "attachment.check_erased_since(&basis, &self.cancellation).await.is_ok()", "true"),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "&& attachment.adapter_scope(writer.epoch.0, pool).await.is_ok()", ""),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "Reason::ProtectedRowUnreadable(_) => authority_step::WorkRefusal::Protected,", ""),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "Reason::Unauthorized(_) => authority_step::WorkRefusal::Unauthorized,", ""),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "authority_step::refusal_work(basis, work, refusal)", "basis.zip(work)"),
            ("submit refusal work is bound to the admitted erasure snapshot and released under live authority",
             "&& self.check_reader_authority().await.is_ok()", ""),
            ("submit work is attached only to a refusal",
             "mutation_checks: work.mutation_checks,", "mutation_checks: 0,"),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (replacement,))

    def test_recorded_answer_selection_and_custody(self):
        for law, original, replacement in (
            ("the held address authenticates the captured erasure dependencies",
             ("erasure: &self.erasure,\n"
              "        };"), ("erasure: &AnswerErasure::default(),\n"
                                                "        };")),
            ("both custody routes bind the live evidence to the authenticated recipe or the indexed membership",
             "Self::open_recorded(handle, body, recipe)?.into_live_witness(check_erasure)", "Ok((decode_recorded_body(body)?.0.witness, None))"),
            ("the held interest dependency matches the presented cut and scoped erase premise and carries indexed membership",
             "check_erasure(&held.erasure, held.witness.cut().basis.version())?;", ""),
            ("the held interest dependency matches the presented cut and scoped erase premise and carries indexed membership",
             "|| held.witness.footprint().memberships().next().is_none()", ""),
            ("answer guards seal and open only replayable selections",
             "if !Self::can_record(query) { return false; }", ""),
            ("answer guards seal and open only replayable selections",
             "reads_what_is_named(&sought, &noted)", "true"),
            ("answer guards seal and open only replayable selections",
             "let indexed = held.witness.footprint().memberships().next().is_some();", "let indexed = true;"),
            ("answer guards seal and open only replayable selections",
             "if held.recipe != recipe_digest(recipe)", "if false"),
            ("the recorded body authenticates both its original address and its recorded position",
             "if AnswerHandle::from_body(handle.position, body) != handle", "if false"),
            ("answer guards seal and open only replayable selections",
             "staged: !query.staged.is_empty(),", "staged: false,"),
            ("answer guards seal and open only replayable selections",
             "stamped: matches!(query.shape, Shape::PrimaryRows { include_system_from: true, .. }),", "stamped: false,"),
            ("the held address authenticates the captured erasure dependencies",
             "AnswerHandle::from_body(self.witness.cut().basis.position(), &bytes)",
             "AnswerHandle::from_body(self.witness.cut().basis.position(), &recipe)"),
            ("both custody routes bind the live evidence to the authenticated recipe or the indexed membership",
             "Self::open_held_membership_witness(handle, body, check_erasure)?",
             "decode_recorded_body(body)?.0.witness"),
            ("the recorded body authenticates both its original address and its recorded position",
             "if held.witness.cut().basis.position() != handle.position", "if false"),
            ("hosted count redemption authenticates both tokens charges custody and checks their binding",
             "RecordedAnswer::open_recorded(handle, &retained, &recipe)",
             "RecordedAnswer::open_recorded(AnswerHandle::from_body(handle.position, &retained), &retained, &recipe)"),
            ("the recorder authenticates the answer-purpose seal before decoding evidence",
             "RecordedAnswer::open_recorded(handle, &held, &recipe)",
             "RecordedAnswer::open_recorded(AnswerHandle::from_body(handle.position, &held), &held, &recipe)"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_held_answer_erase_premise_uses_admitted_dependencies(self):
        for law, original, replacement in (
            ("hosted answers gather erase dependencies while the answering cut and scope are held",
             "&source, &mut admission, &definitions, cut, incarnation, scope, queries, record_answers && redemption.is_none(), Ok,", "None;"),
            ("the same held erasure premise applies to staged-free recipe registration",
             "check_erasure(&self.erasure, self.witness.cut().basis.version())?;", ""),
            ("the family purge retires held ranges before recording settlement",
             "|unit| erased.closed_units.contains(&unit.0)", "|_| true"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_answer_ranges_omit_live_summary_values(self):
        for law, original, replacement in (
            ("answer guards retain candidate ranges without the live summary values",
             "footprint.into_answer_ranges()", "footprint"),
            ("answer range projection drops summary values and retains original keys and clocks",
             "projection.sections = Arc::new(Sections::OrderedRanges(section.clone()));", ""),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_embedded_held_answers_follow_the_answer_units(self):
        for law, original, replacement in (
            ("journaled answers cannot be recorded by a volatile read",
             "matches!(&target, AnswerTarget::Memory) && self.publication.is_journaled()", "false"),
            ("the staged page and answer bytes belong to one journal evaluation",
             "AnswerTarget::Journal(&mut batch)", "AnswerTarget::Memory"),
            ("embedded held custody binds its address to its own unit dependencies",
             "*record = self.encode_answer_batch(pending)?;", "*record = None;"),
            ("embedded held answers refuse a closure intersecting the admitted digests",
             "held.erasure.check(|unit| erased.contains(unit), |_, _| false)?;", ""),
            ("embedded held custody binds its address to its own unit dependencies",
             "let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();\n        pending.push((handle, HeldAnswer { body, erasure: answer.erasure().clone() }));", "let recipe = sealer.seal::<AnswerRecipeToken>(0, &self.key, &recipe)?.into_bytes();\n        pending.push((handle, HeldAnswer { body, erasure: AnswerErasure::default() }));"),
            ("embedded held custody binds its address to its own unit dependencies",
             "|record| self.stage_read_answer(record, &mut pending),", "|_| Ok(None),"),
            ("embedded held custody binds its address to its own unit dependencies",
             "memory_step::publication_check(empty_range, !pending.is_empty())",
             "memory_step::publication_check(false, !pending.is_empty())"),
            ("embedded held custody binds its address to its own unit dependencies",
             "matches!(check, PublicationCheck::MaskAndRecords) && closed != erased", "false"),
            ("Embedded publication checks the mask on every empty range and all pending records",
             "PublicationCheck::MaskAndRecords", "PublicationCheck::Records"),
            ("Embedded publication checks the mask on every empty range and all pending records",
             "PublicationCheck::Records", "PublicationCheck::NoCheck"),
            ("shared page recording retains each answer and each fused component with its own dependencies",
             "scope, &component, input).await?;", "scope, query, answer).await?;"),
            ("shared page recording retains each answer and each fused component with its own dependencies",
             "components.push(record.map(&mut retain).transpose()?);", "components.push(None);"),
            ("embedded purge retires exactly the intersecting held answers",
             ".retain(|_, held| !held.erasure.intersects(|unit| units.contains(unit), |_, _| false));", ".clear();"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_held_answer_changes_uses_authenticated_and_charged_membership_evidence(self):
        for law, original, replacement in (
            ("a held membership interest authenticates and charges the redeemed dependency before decoding under its scope",
             "charge.extend(body.len().saturating_mul(4))?;", ""),
            ("a held membership interest authenticates and charges the redeemed dependency before decoding under its scope",
             "let body = self.answers.redeem(handle).await?;", "let body = address;"),
            ("a recipe-backed interest authenticates the recipe and opens the retained answer",
             "Some(tokens::open_read_token::<AnswerRecipeToken>(self.database_id, self.keys.as_ref(), recipe).await?)", "Some(recipe)"),
            ("a recipe-backed interest authenticates the recipe and opens the retained answer",
             "charge.extend(recipe.len().saturating_mul(4))?;", ""),
            ("embedded registration authenticates both tokens and admits the scoped held cut through the shared live opener",
             "interest.evidence.check_context(self.id, self.state.incarnation, scope)?;", ""),
            ("embedded registration authenticates both tokens and admits the scoped held cut through the shared live opener",
             "erasure.check(|unit| erased.contains(unit), |_, _| false);", "Ok(());"),
            ("the recipe-backed wire arm carries both tokens to the same charged interest admission",
             "admission, &answer.handle, Some(&answer.answer_recipe), positioned, reservation, report,", "admission, &answer.handle, None, positioned, reservation, report,"),
            ("a held answer enters the same positioned Changes witness index under its own authority",
             "port.admit_held_witness(admission, sealed, None, positioned, reservation, report).await?", "port.admit_witness(admission, sealed, positioned, report).await?"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_held_count_contributor_admission_and_page_boundaries(self):
        for law, original, mutants in (
            ("count redemption binds its exact cut scope selection and replay",
             "witness.check_context(cut.database_id(), incarnation, scope)", ("Ok(())",)),
            ("count redemption binds its exact cut scope selection and replay",
             "if !observation.same_count_selection(&replay)", ("if false",)),
            ("count redemption binds its exact cut scope selection and replay",
             "request.staged != recipe.staged || request.section_after != recipe.section_after", ("false",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "cursor::in_fragment(&key, lower, upper)", ("true", "cursor::in_fragment(&key, lower, None)")),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "observation.erasure().contains_version(table, &version)", ("true",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "selected.extend(staged.into_iter().map(|row| (row, None)));", ("",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "if !past(row) || !in_fragment(row, order, lower, upper)? { continue; }", ("",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "|| committed(observation, &table_ref, version, origin),", ("|| Ok(staged_occurrence),",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "cursor::collect(selected, row, readable,", ("cursor::collect(selected, row, true,",)),
            ("count contributor projection checks both fragment bounds and the admitted occurrence",
             "row.live_at(cut.system_time.0) && access.admits(visibility.and_then(|column| row.visibility_label(column)))",
             ("true",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "request.columns.contains(name)", ("true",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "selected.into_iter().take(taken)", ("selected.into_iter()",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "cursor::initial(count, after.map(|at| at.delivered))", ("Some(0)",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "cursor::finish(count, delivered, prior, &contributors, more,", ("cursor::finish(count, delivered, None, &contributors, more,",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "(rtdb_value::place::row_key(&item.place, &item.id), item.valid.from)", ("(item.id.clone(), 0)",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "cursor::End::Invalid => return Err(AnswerReadToken::invalid()),", ("cursor::End::Invalid => None,",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "measure(selected, visibility, &request.columns)", ("Ok(selected.0.held_bytes() as u64)",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "names: Some(columns),", ("names: None,",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "next, charge: bytes })", ("next, charge: 0 })",)),
            ("count contributor pages bound projected columns occurrences and bytes",
             "if framed(&frames) != Some(page.charge) { return Err(AnswerReadToken::invalid()); }", ("",)),
            ("hosted count redemption authenticates both tokens charges custody and checks their binding",
             "&request.answer_recipe).await?;", ("&request.handle).await?;",)),
            ("hosted count redemption checks erasure before the shared scoped page",
             "head.fold().check_answer_erasure(observation.erasure(), observation.witness().cut().basis.version())?;", ("",)),
            ("embedded count redemption uses the same page and checks the family before delivery",
             "observation.erasure().check(|unit| current.contains(unit), |_, _| false)?;", ("",)),
        ):
            self.check_rejected_replacements("answer-guard", law, original, mutants)

    def test_answer_guard_replays_signed_aggregate_page_boundaries(self):
        for law, original, replacement in (
            ("aggregate capture and replay evaluate the same bounded signed prefix page",
             "read.first_counted_key(&remaining)", "read.entries(&remaining, ScanDirection::Forward).next().map(|entry| entry.key.as_slice())"),
            ("aggregate capture and replay evaluate the same bounded signed prefix page",
             "let (selected, rest) = group_part(&remaining, prefix.key);", "let (selected, rest) = (remaining.clone(), None::<Vec<u8>>);"),
            ("a region page that spent its work notes the cell of the entry that it left",
             "Met::Left(cut) => return Ok(Some((cut, order.0))),", "Met::Left(_) => return Ok(None),"),
            ("only an observation flagged by its matcher requests a signed comparison",
             "let agrees = replays.request(key,", "let agrees = agree_without_read(key,"),
            ("an aggregate page matches prefix changes independently of valid time",
             "let valid = (!answer.is_some_and(RecordedAnswer::is_aggregate_page)).then_some(predicate.valid);", "let valid = Some(predicate.valid);"),
            ("aggregate replay reads predecessor signed sections and uses the assigned expiry clock",
             "system_time: time, ..predecessor", "system_time: predecessor.system_time, ..predecessor"),
            ("single-head signed sections are read at the head's own predecessor position",
             "repaired_sections_at(snapshot, buffers, key, range, head.cut().basis.position(), Repair { memory, derivation }).await",
             "repaired_sections_at(snapshot, buffers, key, range, 0, Repair { memory, derivation }).await"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_answer_guard_replays_text_from_the_signed_predecessor(self):
        for law, original, replacement in (
            ("live and recorded text pages share the signed scoring path and use the recorded logical boundary",
             "RankBoundary::Recorded(cut) => query.text_replay_window(cut.basis)?,", "RankBoundary::Recorded(_) => window_without_cursor(),"),
            ("live and recorded text pages share the signed scoring path and use the recorded logical boundary",
             "text.score(source, &corpus, &query.staged, partition)?;", "Vec::new();"),
            ("text replay uses signed predecessor sections and admits the published corpus at the assigned clock",
             "cut.basis.version(), cut.system_time, live_at, limit)", "cut.basis.version(), cut.system_time, cut.system_time, limit)"),
            ("text replay uses signed predecessor sections and admits the published corpus at the assigned clock",
             "head: head.make_resident(std::slice::from_ref(&table)).await?,",
             "head: head.clone(),"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_signed_answer_guard_replays_vector_and_fused_rank_evidence(self):
        for law, original, replacement in (
            ("vector and fused replay use the signed serving scorers and the original logical cursor",
             "Self::Recorded(cut) => query.vector_replay_rank(def, cut),", "Self::Recorded(cut) => query.vector_rank(def, cut, generation),"),
            ("vector and fused replay use the signed serving scorers and the original logical cursor",
             "query.fuse_rank_bounded(cut, None, |table: &TableName, index: &str|",
             "query.fuse_rank_bounded(cut, Some([0; 32]), |table: &TableName, index: &str|"),
            ("vector and fused replay use the signed serving scorers and the original logical cursor",
             "for component in query.fuse_queries().ok_or_else(crate::query::other_shape)? {",
             "for component in query.fuse_queries().ok_or_else(crate::query::other_shape)?.take(1) {"),
            ("a fused guard resumes at its original logical cursor",
             "None => RankedWindow::replay(RankOrder::Fused, cut.basis, after.as_ref(),",
             "None => RankedWindow::replay(RankOrder::Fused, cut.basis, None,"),
            ("a router model or calibration change can reach a scoped ranked observation without changing rows",
             "transition.into_iter().chain(calibration).min()", "transition"),
            ("a router model or calibration change can reach a scoped ranked observation without changing rows",
             "witness.footprint().router_sections()",
             "witness.footprint().sections()"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_a_witness_reads_changed_rows_since_its_cut(self):
        for law, original, replacement in (
            ("a witness reads each changed row since its own cut",
             "changed_points(view, &table, keys, at.basis.version())?", "points(view, &table, keys)?"),
            ("a witness reads each changed row since its own cut",
             "changed_points(view, &table, keys, at.basis.version())?", "changed_points(view, &table, keys, Version(latest))?"),
            ("a membership reads each changed registry row since the cut of its witness",
             "changed_points(view, table, keys, at.basis.version())?", "points(view, table, keys)?"),
            ("a guard that no row matches judges the rows an index names as they stand",
             "walks::each(&mut rows, standing(view, table, keys)?.into_iter(),", "walks::each(&mut rows, points(view, table, keys)?.into_iter(),"),
            ("a moving total replays its rows as they stood at the cut of the witness",
             "rows_since(view, &table, &index::place_rows(place), at.basis.version())",
             "rows_since(view, &table, &index::place_rows(place), view.cut.basis.version())"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_temporal_signed_rank_replays_effective_slices_and_logical_boundaries(self):
        for law, original, replacement in (
            ("temporal ranked replay loads all admitted predecessor slices",
             "iid: *iid, from: Timestamp::MIN }", "iid: *iid, from: self.clock }"),
            ("signed ranked continuations compare the valid start ahead of physical origin",
             ".then_with(|| row.valid.from.cmp(&position.valid_from))", ""),
            ("signed ranked continuations compare the valid start ahead of physical origin",
             "(valid_from, version, ordinal)", "(version, ordinal, valid_from)"),
            ("signed ranked continuations compare the valid start ahead of physical origin",
             "(valid_from, version, ordinal)", "(valid_from, ordinal, version)"),
            ("text orders its first chunk before consulting the pivot",
             "led && beyond(&self.hits[from])", "beyond(&self.hits[from])"),
            ("exact vector scans every surviving masked source before finalizing",
             "let candidates = sources.iter().flat_map(|source| plan.score(source));",
             "let candidates = sources.iter().take(1).flat_map(|source| plan.score(source));"),
            ("the signed candidate hydrates only its own valid slice in vector and text scoring",
             "versions.remove(&(version, visible_rank_slice(defined, &row)))",
             "versions.contains(&(version, visible_rank_slice(defined, &row)))"),
            ("text scores each effective slice of a posting once",
             "scores.entry((id, place, entry.version, slice))", "scores.entry((id, place, entry.version))"),
            ("the signed candidate hydrates only its own valid slice in vector and text scoring",
             "defined.def.valid_time().then_some(candidate.slice)", "None"),
            ("the signed candidate hydrates only its own valid slice in vector and text scoring",
             "passing.remove(&(partition, version, defined.def.valid_time().then_some(slice)))", "passing.remove(&(partition, version, None))"),
            ("signed ranked replay enumerates current unindexed family members only after the matcher flags the observation",
             "selection.with_members(members)", "selection.with_members([])"),
            ("signed replay enumerates current family members through the selected place index ranges",
             "seeks(view, &Index::Places.of(table), selection.family_ranges())?", "Vec::new()"),
            ("a denied or deleted version still covers earlier valid slices during rank hydration",
             "shows: stored.is_some(), erases:", "shows: true, erases:"),
            ("a denied or deleted version still covers earlier valid slices during rank hydration",
             "Some(stored).filter(|stored| admits(stored))", "Some(stored)"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_typed_page_comparator_and_cut_intents(self):
        for law, original, replacement in (
            ("ranked window order and position exclusion share the full comparator",
             "may_enter(&self.page, |last| compare(last).is_lt())", "may_enter(&self.page, |last| compare(last).is_le())"),
            ("duplicate full positions refuse through the first excluded key before cursor selection",
             "Ended::Repeated => return Err(", "Ended::Repeated => drop("),
            ("duplicate full positions refuse through the first excluded key before cursor selection",
             "ranking: position.binding(generation, ranking)", "ranking: ranking"),
            ("captured ranking binds the read scope mask and incarnation even without hits",
             "before_request(&generation, incarnation.to_be_bytes(), *scope, *erasures)", "generation"),
            ("only fusion inputs bypass the output ceiling",
             "component_slots.push(false);", "component_slots.push(true);"),
            ("only a settled exclusion changes the charged work cursor",
             "room.map(|left| left.unwrap_or(0))", "None"),
            ("heap exclusion retains the earliest full position",
             "self.exclude(position, budget);", "drop(position);"),
            ("ordered and ranked point batches validate every slot before hydration",
             "keys.len() != groups.len()", "false"),
            ("scoring validates router bounds before trimming and text before cursor pruning",
             "!hit.score.0.is_finite() || hit.score.0 < 0.0", "false"),
            ("only the erase sentinel ends a page for a busy database",
             "busy.code.as_bytes(), ERASED_SINCE_BASIS.name.as_bytes()", "busy.code.as_bytes(), busy.code.as_bytes()"),
            ("the classified event selects the corresponding page loss",
             "page_event(reason), PageLoss::Erased,", "page_event(reason), PageLoss::Restored,"),
            ("the busy event carries exact code equality",
             "Event::Busy(same_code(code, erase_code))", "Event::Busy(true)"),
            ("only an erase or a matching busy code selects erase loss",
             "matches!(event, Event::Erase | Event::Busy(true))", "matches!(event, Event::Erase | Event::Busy(_))"),
            ("restart text is independent of the refusal",
             "\n    \"This page cannot be continued. Begin the read again.\"", "\n    \"This page was erased.\""),
            ("the restarted reason drops the work before leaving",
             "work.discard();", ""),
            ("only the custody fields survive the rebuilt refusal",
             "Refusal { edep_evidence, registry_owners, ..Refusal::for_verb",
             "Refusal { edep_evidence, registry_owners: Vec::new(), ..Refusal::for_verb"),
            ("only the custody fields survive the rebuilt refusal",
             "Refusal { edep_evidence, registry_owners, ..Refusal::for_verb",
             "Refusal { edep_evidence: None, registry_owners, ..Refusal::for_verb"),
            ("a status restarts through the same refusal and reveals no other message",
             "status_from_refusal(told(verb, continues, refusal),", "status_from_refusal(refusal,"),
            ("a status restarts through the same refusal and reveals no other message",
             "continuation_step::restart_message()", "status.message()"),
            ("final charge measures the completed ReadPage",
             "prost::Message::encoded_len(&page)).map_or(true, |bytes| bytes > limit)", "0).map_or(true, |bytes| bytes > limit)"),
            ("live delivery stops on encoded page overflow",
             "bounded_read_page(page, MAX_MESSAGE_BYTES as u64)", "bounded_read_page(page, u64::MAX)"),
            ("sealed delivery charges the clock evidence",
             "bounded_read_page(page, crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES as u64)", "bounded_read_page(page, u64::MAX)"),
            ("ranked window order and position exclusion share the full comparator",
             "After::Version(position) => compare(position),",
             "After::Version(position) => self.order.compare_prefix(score, table, &row.id, &row.place, position),"),
            ("typed continuation batches keep agreement and ranked staleness as distinct decisions",
             "let Some(held) = joined(self.0, next, requested_database)", "let Some(held) = joined(None, next, requested_database)"),
            ("typed continuation batches keep agreement and ranked staleness as distinct decisions",
             "let Some(held) = joined(self.0, next, requested_database)", "let Some(held) = joined(self.0, next, None)"),
            ("typed continuation batches keep agreement and ranked staleness as distinct decisions",
             "Stands::PageEnded => Err(crate::query::page_ended()),", "Stands::PageEnded => Err(disagrees()),"),
            ("adapter reduces every decoded cut before checking the exact selector",
             "cuts.include(intent, request.named_database()).map_err(|_| invalid(CUT_AGREEMENT))?;",
             "cuts.include(intent, None).map_err(|_| invalid(CUT_AGREEMENT))?;"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_unit_reads_never_fall_back_to_table_rows(self):
        for law, original, replacement in (
            ("typed Contains Units is answered by index postings and row points outside the general row seek (R75)",
             "keys.map(|key| index::row_point(&key)).collect()", "vec![index::whole_range()]"),
            ("typed Contains Units is answered by index postings and row points outside the general row seek (R75)",
             "matches!(operators[*number], PageOperator::Scalar)\n                && !query.predicate.has_membership()",
             "matches!(operators[*number], PageOperator::Scalar | PageOperator::Units(_))\n                && !query.predicate.has_membership()"),
            ("typed Contains Units is answered by index postings and row points outside the general row seek (R75)",
             "let selected = selected.into_iter().filter(|(number, _)| {\n            matches!(operators[*number], PageOperator::Scalar)",
             "let selected = selected.into_iter().filter(|(number, _)| {\n            matches!(operators[*number], PageOperator::Scalar | PageOperator::Units(_))"),
            ("unit pages resume past the row key with a bounded index seek and point hydration (R75)",
             "*range = key_walk::after(false, std::mem::take(range), &cursor, false);", "*range = (cursor.clone(), std::mem::take(range).1);"),
            ("unit pages resume past the row key with a bounded index seek and point hydration (R75)",
             "vec![unread.clone()], Some(wanted), budget", "vec![unread.clone()], None, budget"),
            ("hosted typed binary seeks nominate live keys from bounded ranges without walking live rows (R75)",
             "if !ordered_live {", "if true {"),
            ("hosted typed binary seeks nominate live keys from bounded ranges without walking live rows (R75)",
             "let mut keys = segment.binary_ids(lo, hi);", "let mut keys = segment.binary_ids(&[], &[]);"),
            ("unlimited typed seeks resolve a bounded live prefix at a time (R75)",
             "let mut ahead = ReadAhead::new(self.prefetch.max_in_flight_bytes);\n                while seek.wanted.is_none_or(|wanted| counted < wanted) {\n                    let room = seek.wanted.map_or(SEEK_HISTORY_BATCH, |wanted| (wanted - counted).min(SEEK_HISTORY_BATCH))",
             "let mut ahead = ReadAhead::new(self.prefetch.max_in_flight_bytes);\n                while seek.wanted.is_none_or(|wanted| counted < wanted) {\n                    let room = seek.wanted.map_or(usize::MAX, |wanted| wanted - counted)"),
            ("unlimited typed seeks resolve a bounded live prefix at a time (R75)",
             "let mut room = seek.wanted.map_or(SEEK_HISTORY_BATCH, |wanted| (wanted - counted).min(SEEK_HISTORY_BATCH));",
             "let mut room = seek.wanted.map_or(usize::MAX, |wanted| wanted - counted);"),
            ("embedded unit postings seek the retained unit index without enumerating rows (R75)",
             "entries.extend(table.unit_keys.range(range.0.clone()..)", "entries.extend(table.rows.keys()"),
            ("recorded unit answers gather their erasure dependencies by the same unit seek (R75)",
             "if let Some(unit) = crate::read::query_unit(&self.query)", "if let Some(unit) = None"),
            ("recorded unit answers gather their erasure dependencies by the same unit seek (R75)",
             "let Some(unit) = crate::read::query_unit(&self.query) else {", "let Some(unit) = None::<Vec<u8>> else {"),
        ):
            self.check_rejected_replacements("placed-typed-reads", law, original, (replacement,))

    def test_a_placed_summary_is_certified_across_owners_and_held_past_the_inline_cap(self):
        law = "a placed Count of named places is certified across its owners and, past the inline cap, is held or refused (ix-placeset)"
        for original, replacement in (
            ("read.local_sections, speculative.is_some(), counted, aggregate,", "true, speculative.is_some(), counted, aggregate,"),
            ("read.local_sections, speculative.is_some(), counted, aggregate,", "false, speculative.is_some(), counted, aggregate,"),
            ("|(selection, _)| !selection.every_place()", "|_| true"),
            ("|(selection, _)| !selection.every_place()", "|(selection, _)| !selection.places.is_empty()"),
            ("indexed_members, exact_destinations, placed_summary,", "indexed_members, exact_destinations, false,"),
            ("adapter_step::missing_carrier(indexed_members, placed_summary, complete, witness.is_some(), recordable)",
             "adapter_step::missing_carrier(indexed_members, false, false, witness.is_some(), recordable)"),
        ):
            self.check_rejected_replacements("placed-typed-reads", law, original, (replacement,))

    def test_read_records_and_cut_evidence_follow_the_checked_observation(self):
        records = "A local answer seals the combined observation at the captured cut"
        cut = "read evidence names the answered cut and failure work requires the delivery grant"
        for law, original, mutant in (
            (records, "read.recorded_answers.len(), page.answers.len()", "0, page.answers.len()"),
            (records, "queries.len(), shared, components.as_ref().map(|records| records.len())",
             "queries.len(), false, components.as_ref().map(|records| records.len())"),
            (records, "queries.iter().any(|query| query.predicate.has_membership()),", "false,"),
            (records, "read.confirm_answers(&tokens).await.map_err(|error| refusal_of(&error))?;", ""),
            (cut, "read.birth.is_some(), answered)", "read.birth.is_some(), 0)"),
            (cut, "sealed_exactly(read.exact_seal.clone(), &cut)?", "Default::default()"),
            (cut, "if page.is_err() && request.work.enabled()", "if false"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_primary_row_page_cannot_decode_or_retain_without_allowance(self):
        window = "a Rows window cannot materialize beyond the limit plus one block"
        reader = "a Rows window's reader charges every row, retained version and history header to its allowance"
        asked = "a walk asks every row of a page, and charges each live key that it takes"
        spent = ("a spent window reads another page only while it gave no key out, and ends at the first key that says "
                 "where to go on")
        for law, original, replacement in (
            (spent, "if allowance.as_deref().is_some_and(RowWindowAllowance::ended) { break; }\n                        if spent", "if spent"),
            (spent, "let mut batch = if spent { walk.ready(room) }", "let mut batch = if false { walk.ready(room) }"),
            (spent, "hold.remove(walk.shed(SPENT_WINDOW_KEYS));", ""),
            (asked, "work: &mut work, allowance: allowance.as_deref_mut() }", "work: &mut work, allowance: None }"),
            (asked, "walk.read_page(events.len(), &mut (&mut gone, &mut hold)", "walk.read_page(0, &mut (&mut gone, &mut hold)"),
            (asked, "walk.read_page(events.len(), &mut hold,", "walk.read_page(0, &mut hold,"),
            (asked, "if let Some(bytes) = waits { self.hold.add(bytes)?; }", ""),
            ("a walk takes its charges from the reader and makes none itself",
             "let charged = match took(state, if new { Some(key.len()) } else { None }) {",
             "let charged = match Ok::<_, E>(Charged::of(if new { Some(key.len()) } else { None })) {"),
            (window, "live_rows: Budget::new(rows as u64),", "live_rows: Budget::new(u64::MAX),"),
            (window, "persisted_rows: Budget::new(persisted_rows as u64),", "persisted_rows: Budget::new(u64::MAX),"),
            (window, "history: Budget::new(rows as u64),", "history: Budget::new(u64::MAX),"),
            (window, "self.over |= !self.live_rows.spend(rows as u64);", "self.live_rows.spend(rows as u64);"),
            (asked, "{ allowance.read(1); }", "{ let _ = allowance; }"),
            (reader, "                                    allowance.read_persisted(events.len());\n", ""),
            (reader, "{\n                allowance.read_persisted(events.len());\n", "{\n"),
            (reader, "{ allowance.read_persisted(events.len()); }", "{}"),
            (reader, "if allowance.ended() && counted > 0 { break; }", ""),
            (reader, "if let Some(allowance) = allowance.as_deref_mut() { allowance.retain(); }\n            charge(event)",
             "if let Some(allowance) = allowance.as_deref_mut() { let _ = allowance; }\n            charge(event)"),
            (reader, "{ allowance.examine_history_header(); }", "{ let _ = allowance; }"),
        ):
            self.check_rejected_replacements("primary-row-page", law, original, (replacement,))

    def test_a_condition_add_has_no_binding_for_stage_to_miss(self):
        self.check_rejected_replacements(
            "staged-publication", "a condition's adds carry no unit binding for Stage to miss",
            "add.overflow == Overflow::Refuse && add.bindings.is_empty()", ("add.overflow == Overflow::Refuse",),
        )

    def test_primary_row_page_stops_after_the_window_in_both_sources(self):
        for law, original, replacement in (
            ("primary Rows seek a bounded window after the storage key",
             "key, valid_start.is_some());", "key, true);"),
            ("primary Rows seek a bounded window after the storage key",
             "ranges(query, source.reads_point_cells(&defined.def.table.table_ref()), destinations, physical_after, reverse)",
             "ranges(query, source.reads_point_cells(&defined.def.table.table_ref()), destinations, None, reverse)"),
            ("primary Rows seek a bounded window after the storage key",
             "Some(version) => erasure.add_version(&table, version, &row.units, budget)?,",
             "Some(_) => erasure.add_units(&row, budget)?,"),
            ("primary Rows seek a bounded window after the storage key",
             "Self::Partial(cursor) => (Some(cursor), true),",
             "Self::Partial(cursor) => (Some(cursor), false),"),
            ("primary Rows seek a bounded window after the storage key",
             "match after_window(more_keys, restricted) {", "match after_window(more_keys, false) {"),
            ("primary Rows seek a bounded window after the storage key",
             "takes = owed_ranges(&takes, &frontier, false);", "let _ = &frontier;"),
            ("embedded primary Rows hydrate only the bounded ordered prefix",
             "if !restricted { return Err(error); }", "return Err(error);"),
            ("primary Rows seek a bounded window after the storage key",
             "window_end(more_keys, last.is_some())",
             "window_end(false, last.is_some())"),
            ("a primary walk ends one candidate past its limit and refuses an unfinished window",
             "NonZeroUsize::new(self.count.wants())?", "NonZeroUsize::new(self.limit.get() + 1)?"),
            ("a primary walk ends one candidate past its limit and refuses an unfinished window",
             "if !self.count.hold(counts) {", "if false {"),
            ("hosted primary Rows share one allowance across ranges and stop after one lookahead",
             "wanted: Some(remaining.get()) };\n            let found", "wanted: None };\n            let found"),
            ("hosted primary Rows share one allowance across ranges and stop after one lookahead",
             "if !found.exhausted {\n                walk.end();\n                break;\n            }\n            walk.drained(range)?;", ""),
            ("embedded primary Rows hydrate only the bounded ordered prefix",
             "if walk.current().is_none() { return Ok(window); }", ""),
            ("ordinary Rows selects a bounded row plan before the scalar read ranges",
             "if matches!(operators[number], PageOperator::PrimaryRows) {", "if false {"),
            ("ordinary Rows selects a bounded row plan before the scalar read ranges",
             "let selected = selected.into_iter().filter(|(number, _)| {\n            matches!(operators[*number], PageOperator::Scalar)",
             "let selected = selected.into_iter().filter(|(number, _)| {\n            matches!(operators[*number], PageOperator::Scalar | PageOperator::PrimaryRows)"),
            ("recorded Rows carry their bounded erasure evidence without a second data seek",
             "if access != RowAccess::Hidden && !matches!(self.query.shape, Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. }) {", "if access != RowAccess::Hidden {"),
            ("recorded Rows carry their bounded erasure evidence without a second data seek",
             "let Some(evidence) = answer.row_erasure.clone() else { return Ok(None); };",
             "let evidence = answer.row_erasure.clone().unwrap_or_default();"),
        ):
            self.check_rejected_replacements("primary-row-page", law, original, (replacement,))

    def test_embedded_ranked_answer_uses_the_serving_source_after_the_matcher(self):
        for law, original, replacement in (
            ("embedded ranked replay uses admitted sections and the assigned clock only after a possible change",
             "let cut = TimedCut { system_time: time, ..self.db.cut() };", "let cut = self.db.cut();"),
            ("embedded ranked replay uses admitted sections and the assigned clock only after a possible change",
             "MemorySections::new(self.db, cut, self.scope, state, self.reflected, self.erased)",
             "MemorySections::new(self.db, cut, self.scope, state, self.reflected, &no_erases)"),
            ("embedded signed section replay applies the captured version mask",
             "                    self.state.erased_events(self.erased)", "                    self.state.events().filter(|_| false)"),
            ("embedded ranked replay uses admitted sections and the assigned clock only after a possible change",
             "answer.replays(&ranked, cut, defined, &places, &mut budget, access)", "answer_without_replay()"),
            ("embedded ranked replay uses admitted sections and the assigned clock only after a possible change",
             "if !possible { return Ok(None); }", "if false { return Ok(None); }"),
            ("staged custody and expiry share the admitted corpus before residual filtering",
             "Shape::Text { .. } | Shape::Fuse { .. } => predicate.admits_place(&row.place) && predicate.valid.admits(&row.valid),\n", ""),
            ("staged custody and expiry share the admitted corpus before residual filtering",
             "Shape::Fuse { components, .. } => components.first().map(|component| &component.staged),\n",
             ""),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_embedded_total_replay_uses_current_cleared_members(self):
        for law, original, replacement in (
            ("embedded total replay admits carries only from current cleared members",
             "rows.iter(), members.as_ref(), time, access, label, |section", "rows.iter(), None, time, access, label, |section"),
            ("embedded total replay admits carries only from current cleared members",
             " && *at <= through", ""),
            ("embedded total replay admits carries only from current cleared members",
             "registry.visible(events, |event| event.erased(self.erased))",
             "registry.visible(events, |_| false)"),
            ("embedded total replay admits carries only from current cleared members",
             "key == section && admitted(place)", "key == section"),
            ("embedded total replay admits carries only from current cleared members",
             "places.into_iter().filter(|place| admitted(place))",
             "places.into_iter()"),
            ("embedded total replay admits carries only from current cleared members",
             "self.reflected.grouped_carries_at(section, &prefix, through, until, width)?",
             "self.reflected.grouped_carries_at(section, &prefix, Timestamp::MAX, until, width)?"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_signed_answer_guard_reads_every_sealed_place_set_before_replaying(self):
        law = "signed comparison uses the current members from every sealed registry dependency"
        for original, replacement in (
            ("members.extend(places);", "let _ = places;"),
            ("Some(places) => places,\n            None => {", "Some(_) => query.predicate.places.clone(),\n            None => {"),
            ("membership, rows.iter(), scope.for_table(label.is_some()), label,", "membership, rows.iter(), RowAccess::All, label,"),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (replacement,))

    def test_answer_guard_rejects_unsealed_evidence_and_unconditional_conflicts(self):
        shell = "answer-guard"
        for law, original, replacement in (
            ("spatial replay scores admitted rows after applying the staged overlay",
             "probe.competitive_score(row, &window)", "Some(F64(0.0))"),
            ("spatial replay scores admitted rows after applying the staged overlay",
             "Met::Left(left) => { cut = Some(left); break; }", "Met::Left(_) => {}"),
            ("spatial observations compare logical positions and scores",
             "(*score, *cell, id, place)",
             "(*score, *cell, id, &[])"),
            ("vector replay follows signed ranking from the authenticated shape",
             "self.aggregate_page || matches!(self.query.shape, Shape::Vector { .. } | Shape::Text", "self.aggregate_page || matches!(self.query.shape, Shape::Text"),
            ("standalone and fused vectors compare every logical report field",
             "(mode, exact, bound, examined, beyond)", "(mode, exact, bound, examined, 0)"),
            ("standalone and fused vectors compare every logical report field",
             "served.map(vector_report)", "None"),
            ("a spatial answer replay excludes the same logical cursor row",
             "After::Row(position) => self.order.compare_prefix(score, table, &row.id, &row.place, position),",
             "After::Row(position) => compare(position),"),
            ("the recorder authenticates the answer-purpose seal before decoding evidence",
             "tokens::open_read_token::<AnswerReadToken>(database, keys, sealed).await",
             "Ok(sealed)"),
            ("the recorder authenticates the answer-purpose seal before decoding evidence",
             "tokens::open_read_token::<AnswerRecipeToken>(database, keys, recipe).await",
             "Ok(recipe)"),
            ("a stable signed dependency skips re-evaluation",
             "if first.is_none() && expiry.is_none_or(|expiry| answer.clock_at_ordering(time) < expiry) && !answer.staged_expired_at(time, access, label) {",
             "if false {"),
            ("a stable signed dependency skips re-evaluation",
             " && !answer.staged_expired_at(time, access, label)", ""),
            ("a total guard preserves the valid-time offset of a moving frame",
             "=> frame.live_at,", "=> assigned,"),
            ("a total and its replay take their valid instant from one basis",
             "total_rule::moved(start, frame.live_at.0, live_at.0)", "start"),
            ("a total and its replay take their valid instant from one basis",
             " && self.valid.admits(&row.valid)", ""),
            ("a total and its replay take their carries from one basis",
             " && self.members.is_none_or(|members| members.contains(place))", ""),
            ("a total and its replay take their carries from one basis",
             " && self.admits_carry(place)", ""),
            ("a total guard compares both the signed contribution and admitted carries at the correct clocks",
             "let live_at = self.clock_at_ordering(time);", "let live_at = time;"),
            ("a total guard compares both the signed contribution and admitted carries at the correct clocks",
             "carries(&key, &carried, Timestamp(window.to))?", "carries(&key, &carried, Timestamp::MAX)?"),
            ("a total guard compares both the signed contribution and admitted carries at the correct clocks",
             "let count = total::add_kept(total.count, kept)?;", "let count = total.count;"),
            ("a total guard compares both the signed contribution and admitted carries at the correct clocks",
             "Ok(digest(&answer)? == Some(self.digest)),", "Ok(true),"),
            ("ordered replay reads only places in the current membership",
             "Some(places) => match selection.at(places.clone()) {",
             "Some(_) => match Some(selection.clone()) {"),
            ("ordered replay reads only places in the current membership",
             "for membership in memberships {",
             "for membership in memberships.take(1) {"),
            ("section replay hydrates candidates before the residual filter",
             "if answer.reads_ordered_candidates(&defined.def, access, label) {\n        selection.filter = None;\n    }", ""),
            ("a partial row page witnesses the candidates remaining after its work bound",
             "let footprint = observed(None);\n                let resume",
             "let footprint = observed(examined_here.as_ref());\n                let resume"),
            ("a partial row page witnesses the candidates remaining after its work bound",
             "if ordered.stops_short(row_work.examined, row_work.limit)",
             "if row_work.examined == row_work.limit"),
            ("a partial row page witnesses the candidates remaining after its work bound",
             "cut: cut.basis, context,\n                    position: SectionPosition::Rows { suffix, place },",
             "cut: cut.basis, context,\n                    position: SectionPosition::Rows { suffix, place: Vec::new() },"),
            ("a partial row page witnesses the candidates remaining after its work bound",
             ".or(last_examined)\n", "\n"),
            ("section replay and serving share the exclusive ordered cursor plan",
             "plan.after_candidate(suffix.clone(), place.clone());", ""),
            ("an ordered page is compared by reading its index sections again",
             " || self.is_ordered_page(def, access, visibility)", ""),
            ("an ordered page is compared by reading its index sections again",
             "&self.query, self.spans_places, places", "&self.query, self.query.predicate.spans_places(), places"),
            ("ordered total replay admits carries only from current cleared members",
             "rows.iter(), members.as_ref(), time, access, label, |section", "rows.iter(), None, time, access, label, |section"),
            ("ordered total replay admits carries only from current cleared members",
             ".filter(|place| admitted(place)).collect()", ".collect()"),
            ("only a different logical answer conflicts after re-evaluation",
             "Ok(conflict(!answer.agrees(&defined.def, rows.iter(), time, access, label)?))",
             "Ok(conflict(true))"),
            ("the recorded answer applies the same staged overlay at ordering",
             "row_answer_with_staged(&self.query, def, rows.map(|row| (row, &())), additions, &(), self.spans_places, &mut Workspace::unlimited()",
             "row_answer_with_staged(&self.query, def, rows.map(|row| (row, &())), std::iter::empty(), &(), self.spans_places, &mut Workspace::unlimited()"),
            ("staged custody and expiry share the admitted corpus before residual filtering",
             "admitted_staged_rows(staged, self.witness.cut().system_time, access, visibility)", "admitted_staged_rows(staged, time, access, visibility)"),
            ("a staged edit suppresses the committed timeline at that key",
             "let committed = committed.filter(move |(row, _)| query.staged.is_empty() || !query.staged.edits(&row.key()));",
             "let committed = committed;"),
            ("staged additions obey the time and the reader's visibility",
             "staged.additions(time.0).filter(move |row| access.admits(visibility.and_then(|column| row.visibility_label(column)))",
             "staged.additions(time.0).filter(move |_row| true"),
            ("the typed answer codec round trips the opaque recorded answer",
             "answer.recorded_answer.clone().unwrap_or_default(),", "Bytes::new(),"),
            ("the typed answer codec round trips the opaque recorded answer",
             "recorded_answer: (!wire.recorded_answer.is_empty()).then(|| wire.recorded_answer.clone()),", "recorded_answer: None,"),
            ("an answer without sections rechecks writes only in admitted places and visibility",
             "if access.admits_cell(label.and_then(|column| stored.get(column))));",
             "if true);"),
            ("an answer without sections rechecks an admitted row that expires",
             "held(footprint.rows_live_at())", "held(None)"),
            ("an answer without sections rechecks an admitted row that expires",
             "expiry_by_row(footprint.is_place_selection(), footprint.row_scope().is_some())",
             "expiry_by_row(footprint.is_place_selection(), false)"),
            ("each section filters its own withdrawal before the matcher folds the row",
             "held(footprint.live_at(section))", "held(footprint.rows_live_at())"),
            ("each section filters its own withdrawal before the matcher folds the row",
             "(matched == Effect::Recheck).then_some(Timestamp(expiry))", "Some(Timestamp(expiry))"),
            ("the whole withdrawal subtracts exactly the row span at the expiry stamp",
             "Sign::Minus, &[slice], true,", "Sign::Plus, &[slice], true,"),
            ("the whole withdrawal subtracts exactly the row span at the expiry stamp",
             "Sign::Minus, &[slice], true,", "Sign::Minus, &[slice], false,"),
            ("a witness asks the admitted rows of the judged head for their expiries",
             "expiring_rows(view, defined, admitted_places, None, at.system_time)?",
             "expiring_rows(view, defined, admitted_places, Some(at), at.system_time)?"),
            ("a witness asks the admitted rows of the judged head for their expiries",
             "&& access.admits(label.and_then(|column| row.visibility_label(column))));", ");"),
            ("a witness asks the admitted rows of the judged head for their expiries",
             "rows.sort_by_key(|(_, row)| row.expires);", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_expiry_fold_moves_an_ended_count_in_the_same_record(self):
        shell = "expiry-folded-total"
        for law, original, replacement in (
            ("a folded total keeps its live signed count across elapsed expiry",
             "let expiry = if folded { i64::MAX } else { image.expires().unwrap_or(i64::MAX) };",
             "let expiry = image.expires().unwrap_or(i64::MAX);"),
            ("a fold carries only the original event expired at ordering",
             "removals::expired_at(row.expires, view.time)",
             "row.expires"),
            ("a fold carries only the original event expired at ordering",
             "expiry_fold_projections(defined, view.time)", "expiry_fold_projections(defined, i64::MIN)"),
            ("a record publishes the folded event once under its original logical place",
             "table: table.clone(), generation, projection: *projection, place: place.clone(),",
             "table: table.clone(), generation, projection: *projection, place: Vec::new(),"),
            ("a record publishes the folded event once under its original logical place",
             "None => meta.settle_kept_event(&identity, floor)?,",
             "None => meta.keep_total_count(&identity.table, &identity.place, identity.projection, 1, floor)?,"),
            ("an expiry fold authenticates the exact predecessor event before authoring an effect",
             "if !super::adapter_resolve::verify_expiry_transfers(self.view, &table, projection, &events, cut.system_time)?",
             "if false"),
            ("expiry evidence contains the predecessor version ordinal and its elapsed deadline",
             "iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),",
             "iid: event.iid.0, system_from: event.system_from.0, ordinal: 0,"),
            ("a logged folded count exactly matches its submit frame",
             "if folded != applied_folds\n                || ",
             "if "),
            ("a family resolution transfers only its current expired event into the same lowered effects",
             ".filter(|event| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))",
             ".filter(|_| true)"),
            ("a family resolution transfers only its current expired event into the same lowered effects",
             "expired_put(&key, ended, at)?", "expired_put(&key, ended, Timestamp::MAX)?"),
            ("expiry evidence contains the predecessor version ordinal and its elapsed deadline",
             "cells::expiry(stored)?.filter(|expiry| !rtdb_typed::model::expiry_live_at(Some(*expiry), at.0))",
             "cells::expiry(stored)?"),
            ("a family resolution transfers only its current expired event into the same lowered effects",
             "expiry_fold_projections(defined, at.0)", "expiry_fold_projections(&definitions[&table], i64::MIN)"),
            ("the family resolution applies the carry at the assigned erase cut",
             "resolution_ops(view, &resolution.erase.units, cut, resolution.budget)?",
             "resolution_ops(view, &resolution.erase.units, view.cut, resolution.budget)?"),
            ("the family resolution applies the carry at the assigned erase cut",
             "candidate.execute_adapter(ops, Engine::writes())?;",
             "let _ = ops;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_signed_answers_retain_the_judges_head(self):
        for law, original, mutant in (
            ("the catalog selects the owner and resident inventory before reading signs",
             "!head.unresident([table]).is_empty()", "false"),
            ("indexed interest requires ownership before selection",
             "require_read_owner(head.fold(), cut.basis)?;\n    let head = &head.read_at(cut);\n    let mut admission = storage.read_budget()?;\n    let names = selection_tables",
             "let head = &head.read_at(cut);\n    let mut admission = storage.read_budget()?;\n    let names = selection_tables"),
            ("every comparison consumes the original head and assigned time",
             "Arc::ptr_eq(pinned.catalog(), head.catalog())", "true"),
            ("every comparison consumes the original head and assigned time",
             "Arc::ptr_eq(&pinned.meta, &head.meta)", "true"),
            ("every comparison consumes the original head and assigned time",
             "assigned.0, time.0,", "time.0, time.0,"),
            ("every comparison consumes the original head and assigned time",
             "comparison::finish(result)?", "comparison::finish(Ok(true))?"),
            ("every comparison consumes the original head and assigned time",
             "pinned.applied_version().0, head.applied_version().0", "head.applied_version().0, head.applied_version().0"),
            ("every comparison consumes the original head and assigned time",
             "pinned.snapshot().lineage_erasures() == head.snapshot().lineage_erasures()", "true"),
            ("every comparison consumes the original head and assigned time",
             "observation.compare(head, *time, buffers, &self.memory, admission)", "observation.compare(head, head.cut().system_time, buffers, &self.memory, admission)"),
            ("all selected total windows require an owner answer",
             "let owned = captured.owner_sections(key, &window, budget).await?;", "let Some(owned) = captured.owner_sections(key, &window, budget).await.ok() else { continue; };"),
            ("typed issuance refuses retired placement before redemption and records only admitted answers",
             "require_read_owner(head.fold(), cut.basis)?;\n    let head = &head.read_at(cut);\n    let TypedReadOptions",
             "let head = &head.read_at(cut);\n    let TypedReadOptions"),
            ("typed issuance refuses retired placement before redemption and records only admitted answers",
             "let recorded_answers = records.answers;", "let recorded_answers = Vec::new();"),
        ):
            self.check_rejected_replacements("answer-owners", law, original, (mutant,))

    def test_unique_conditions_are_decided_from_signed_holders_and_the_selected_overlay(self):
        shell = "bound-judge"
        for law, original, replacement in (
            ("unique prefix counts require signed coverage from every owner at their decision basis",
             "if !coverage?.complete() {\n                        return Err(rtdb_fold_persisted::index::section_missing(&table));", "if false { unreachable!();"),
            ("unique conditions run on the selected arm after materializing its overlay",
             "check_unique(changed, condition, mutation)", "Ok::<(), Refusal>(())"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "require_observed_arm(judged, head, submit, Branch::Alternative)?;", ""),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "Next::Moved => return Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)),", "Next::Moved => {}"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "match arm::chosen(&unique.checks) {", "match arm::chosen(&[]) {"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "arm::after_scope(materialization.pass, fits)", "arm::after_scope(materialization.pass, !fits)"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "Together::Duplicate => return judge_arm(judged, submit, Candidate::Alternative, identity, reclaims).map(Some),",
             "Together::Duplicate => return judge_arm(judged, submit, Candidate::Primary, identity, reclaims).map(Some),"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "unique.cause.unwrap_or(Refusal::EvidenceUnavailable).at(SubmitSite::Condition)", "unique.cause.unwrap_or(Refusal::EvidenceUnavailable)"),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "condition.unique_conditions().iter().map(", "condition.unique_conditions().iter().take(1).map("),
            ("only a duplicate of the primary overlay selects the alternative before either arm spends",
             "Together::Unread => return Err(Refusal::UniqueUnread(unique.unread)),\n            Together::Duplicate =>",
             "Together::Unread | Together::Duplicate =>"),
            ("unique conditions clear the whole tuple domain before reading its signed count",
             "overlay.view.visibility.require(label_column.is_some(), label).map_err(|_| Refusal::ConstraintAboveWriter)?;", ""),
            ("a unique verdict subtracts ended holders and adds matching rows of the final overlay",
             "let before = if fresh {", "let before = if !fresh {"),
            ("a unique verdict subtracts ended holders and adds matching rows of the final overlay",
             "held(&overlay.view.view.versions(table, key)?)", "held(after)"),
            ("a unique verdict subtracts ended holders and adds matching rows of the final overlay",
             "evidence::holds_once(count, changed.of_tuple(table, columns, &prefix)?)", "evidence::holds_once(count, &[])"),
            ("a unique verdict subtracts ended holders and adds matching rows of the final overlay",
             "if !once { return Err(Refusal::Duplicate", "if once { return Err(Refusal::Duplicate"),
            ("a unique condition counts the exact signed ordered prefix at its predecessor and assigned instant",
             "ordered_keys(&sections.read(), &range, ScanDirection::Forward, temporal)",
             "ordered_keys(&sections.read(), &range, ScanDirection::Forward, None)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_grouped_expiry_transfers_are_derived_from_the_authorized_predecessor(self):
        for law, original, replacement in (
            ("uncovered fields are fixed at the birth of their table generation",
             "if uncovered_fields != &current.uncovered_fields => return Err(incompatible()),", "if false => return Err(incompatible()),"),
            ("uncovered fields are fixed at the birth of their table generation",
             "(_, Some(current)) => current.uncovered_fields.clone(),", "(_, Some(_)) => BTreeSet::new(),"),
            ("the replayed definition row carries the coverage named by the ordered write",
             "&stored.uncovered_fields != uncovered_fields", "false"),
            ("an expiry transfer authenticates its group as well as its source version and deadline",
             "event.group = expiry_group(&defined, projection, at, ended, &event)?;", "event.group = claim.group.clone();"),
            ("an expiry prefix merges admitted grouped residue before narrowing its sums",
             "grouped = grouped.add_expiry(&carry)?;", "let _ = carry;"),
            ("live matching cancels an expiry retraction only at its authenticated transfer cut",
             "meta.kept_event_admitted_at(&identity) == Some((Timestamp(entry.time), entry.at))", "meta.kept_event_admitted_at(&identity).is_some()"),
            ("live matching cancels an expiry retraction only at its authenticated transfer cut",
             "meta.kept_event_admitted_at(&identity) == Some((Timestamp(entry.time), entry.at))",
             "meta.kept_event_admitted_at(&identity).is_some_and(|(time, _)| time == Timestamp(entry.time))"),
            ("live matching cancels an expiry retraction only at its authenticated transfer cut",
             "if !carries_at(&place) { return None; }", ""),
        ):
            self.check_rejected_replacements("expiry-folded-total", law, original, (replacement,))

    def test_grouped_expiry_carries_preserve_admission_scope_and_wide_summaries(self):
        shell = "expiry-folded-total"
        for law, original, replacement in (
            ("a grouped residue checks original expiry and its admitted projection and place before it settles once",
             "event.ending(ended_at.0)", "event.ending(at.0)"),
            ("a grouped residue checks original expiry and its admitted projection and place before it settles once",
             "carry.projection() != event.projection", "false"),
            ("a grouped residue checks original expiry and its admitted projection and place before it settles once",
             "is_some_and(|(place, _)| place == event.place)", "is_some_and(|_| true)"),
            ("a grouped residue checks original expiry and its admitted projection and place before it settles once",
             "self.settle_kept(event, at, floor, |section|", "self.admit_without_settlement(event, at, floor, |section|"),
            ("a grouped history compacts a whole ordered group strictly below the floor",
             "checkpoint::folds(*live_erase, at.0.0, floor.0)",
             "!live_erase && at.0 <= floor"),
            ("a grouped history compacts a whole ordered group strictly below the floor",
             "key.1.clone(), key.4", "key.1.clone(), None"),
            ("a grouped history compacts a whole ordered group strictly below the floor",
             "checkpoint::fold_run(keys)", "checkpoint::fold_run(&keys[1..])"),
            ("a grouped history compacts a whole ordered group strictly below the floor",
             "total.add_expiry(next?).ok()", "Some(total)"),
            ("a grouped history compacts a whole ordered group strictly below the floor",
             "for key in older { self.0.remove(key); }", ""),
            ("grouped expiry checkpoints preserve signed wide coefficients",
             "summary.sums.iter().map(|sum| checkpoint::write_coefficient(sum.to_be_bytes()))", "summary.sums.iter().map(|_| vec![0; 32])"),
            ("grouped expiry checkpoints preserve signed wide coefficients",
             "let coefficient = i256::from_be_bytes(bytes);", "let coefficient = i256::from_le_bytes(bytes);"),
            ("grouped expiry checkpoints preserve signed wide coefficients",
             "coefficient < sum_min, coefficient > sum_max", "coefficient < sum_min, false"),
            ("grouped expiry checkpoints preserve signed wide coefficients",
             "i256::from_i128(i128::MIN) * i256::from_i128(i128::from(rows))", "i256::from_i128(i128::MIN)"),
            ("a grouped checkpoint restores the exact slot once at its section width",
             "split_retained_field(group)", "split_retained_field(&[])"),
            ("a grouped checkpoint restores the exact slot once at its section width",
             "(section, ordered_group, admitted, live_erase), previous", "(section, ordered_group, admitted, live_erase), None"),
            ("a grouped checkpoint restores the exact slot once at its section width",
             "previous, sums.len(), absorbed_shard, absorbed_place,", "previous, sums.len(), None, None,"),
            ("a grouped checkpoint restores the exact slot once at its section width",
             "length: 0, sums }).is_some()", "length: 0, sums }).is_none()"),
            ("a grouped prefix reads admissions only through its pinned cut",
             ".filter(|((_, _, (time, version), _, _), _)| checkpoint::included((time.0, version.0), through))\n            .try_fold", ".try_fold"),
            ("a grouped prefix reads admissions only through its pinned cut",
             "if checkpoint::contributes(at.0.0, valid_until.0) {", "if at.0 <= valid_until {"),
            ("a grouped prefix reads admissions only through its pinned cut",
             ".filter(|((_, _, (time, version), _, _), _)| checkpoint::included((time.0, version.0), through))\n            .try_fold",
             ".filter(|((_, _, (time, _), _, _), _)| time.0 <= through.0)\n            .try_fold"),
            ("a grouped prefix reads admissions only through its pinned cut",
             "checkpoint::boundary(boundary.map(|time: Timestamp| time.0), at.0.0)", "at.0.0"),
            ("a fork inherits the grouped residues only through its parent's selected cut",
             "grouped_expiry_carries: grouped_expiry_carries.through(selected),", "grouped_expiry_carries: grouped_expiry_carries.clone(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_keyed_placed_erasure_mutants(self):
        shell = "keyed-placed-erasure"
        self.check_rejected_replacements(shell, "ordinary Changes seeks only the bounded writer phase of a routed commit",
            "let (writers, _) = after_ledger.split_at(after_ledger.partition_point(rtdb_format::event::is_writer_change_key));",
            ("let writers = after_ledger;",))

    def test_generation_floor_mutants(self):
        shell = "generation-floor"
        for law, original, mutant in (
            ("a generation publication expires at its exclusive cutoff",
             "rtdb_value::lapse::before(self.before, rtdb_value::lapse::WitnessedUpper::from_decided(decided))", "decided <= self.before"),
            ("series masks derive from exact effects after folding edits",
             "let closed = crate::record_effect::closed_by(effects);",
             "let closed = Vec::new();"),
            ("shares reserve the former generation map",
             'reserved "generation_floors";', 'optional OwnerSection generation_floors = 5;'),
            ("both record carriers derive raises from the applied branch",
             "let ops = request()?.submission().and_then(|submission| submission.applied_ops(*branch)).ok_or_else(invalid_record)?;",
             "let ops = request()?.submission().ok_or_else(invalid_record)?.kept_ops();"),
            ("replay checks even an empty derived map after checking fences",
             "tx.metadata.check_generation_floors(ops)?;",
             "if tx.metadata.generation_floors().is_some() { tx.metadata.check_generation_floors(ops)?; }"),
            ("the selected arm determines both presence and the entire floor map",
             "if self.generation_floors() != (!expected.is_empty()).then_some(&expected) {",
             "if self.generation_floors().is_some() && self.generation_floors() != Some(&expected) {"),
            ("the family notice projects only the checked arm",
             "tx.metadata.generation_floors().map(|arm| arm.purged()).unwrap_or_default()",
             "after.generation_floors().purged()"),
            ("a write below its current generation floor never commits",
             "publication.map(|live| live.0), units", "None, units"),
            ("embedded adjudication checks the same generation evidence at its ordered time",
             "lease.and_then(|lease| lease.at(time))", "None"),
            ("embedded adjudication checks the same generation evidence at its ordered time",
             "&view, visibility, admitted, at.lower, |request|", "&view, visibility, admitted, time, |request|"),
            ("the ordered generation decision uses a live clock observation",
             "} else if request.has_generation_lease() {", "} else if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            shell, "a fork starts with the birth root's generation floors",
            ".map(|child| child.with_generation_floors(&generation_floors.0))",
            (".map(|child| child)",),
        )
        self.check_rejected_replacements(
            shell, "a write below its current generation floor never commits",
            "held::admit(&self.0, predecessor,",
            ("held::admit(&BTreeMap::new(), predecessor,", "held::admit(&self.0, |_| GenerationFloor::INITIAL,"),
        )
        self.check_rejected_replacements(
            shell, "a write below its current generation floor never commits",
            "Denied::Unproved => Refusal::EvidenceUnavailable,\n            Denied::Below(floor)",
            ("Denied::Unproved => return Ok(()),\n            Denied::Below(floor)",),
        )
        self.check_rejected_replacements(
            shell, "the selected arm checks new wrapping units before staging a put",
            "raised.require(predecessor_floor, judged.generations, &row.units, mutation)?;\n            }\n            unerased(view, &closing, &write, mutation)?;",
            ("Ok(())?;\n            }\n            unerased(view, &closing, &write, mutation)?;",),
        )
        for before in (
            "for (mutation, write) in initial.into_iter().enumerate() {\n        ",
            "// Held images carry the original generations as exact purge attachments.\n            ",
        ):
            self.check_rejected_replacements(
                shell, "the selected arm checks new wrapping units before staging a put",
                before + "if let Write::Put { table, row } = &write && !table.is_legal_hold() {",
                (before + "if let Write::Put { table, row } = &write {", before + "if let Write::Put { table, row } = &write && false {"),
            )
        append = "an accepted selected reaction appends even without row writes or results"
        sorted_as = "every operation has the sort that tells whether a record must hold it"
        for sort in ("Self::Reaction(_) => Sort::Reaction,", "Self::AddOwnerCounter(_) => Sort::AddCounter,",
                     "Self::SettleOwnerCounter(_) => Sort::SettleCounter,"):
            self.check_rejected_replacements(shell, sorted_as, sort, (sort.split(" => ")[0] + " => Sort::Plain,",))
        self.check_rejected_replacements(
            shell, append,
            "&& cancelled.is_empty() && erasures.is_empty() && fit_denials.is_empty()\n            && submit.selected_ops(*branch).ok_or(Refusal::EvidenceUnavailable)?.iter().all(|op| !op.answers(Ask::Append))",
            ("&& ! cancelled.is_empty() && erasures.is_empty() && fit_denials.is_empty()\n            && submit.selected_ops(*branch).ok_or(Refusal::EvidenceUnavailable)?.iter().any(|op| matches!(op, Mutation::Reaction(_)))",
             "&& cancelled.is_empty() && erasures.is_empty() && fit_denials.is_empty()\n            && submit.selected_ops(*branch).ok_or(Refusal::EvidenceUnavailable)?.iter().all(|_| true)"),
        )
        self.check_rejected_replacements(
            shell, append,
            ("\n"
             "            && submit.selected_ops(*branch).ok_or(Refusal::EvidenceUnavailable)?.iter().all(|op| !op.answers(Ask::Append))"),
            ("", ("\n"
              "            && true"),),
        )
        self.check_rejected_replacements(
            shell, "commit admission joins the local floor with the captured family purge",
            ".including_purge(self.family_erasures.purged_generation(protection))",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "merging family purges keeps the highest generation closed for each protection",
            "*closed = (*closed).max(generation);",
            ("*closed = generation;", "*closed = (*closed).min(generation);"),
        )
        self.check_rejected_replacements(
            shell, "the committed erase ledger restores the purged generations",
            "erased.close_generations(&self.purged_generations);",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "an arm closes the generation of every unit that it erases",
            "held::close_named(&mut raised, &erase.units);", ("",),
        )
        self.check_rejected_replacements(
            shell, "an owner's generation floor never decreases",
            "if held::rises(&self.0, &protection, minimum) {",
            ("if false {", "if !held::rises(&self.0, &protection, minimum) {"),
        )
        self.check_rejected_replacements(
            shell, "a join takes the higher floor of both maps",
            "} else if held::any_rises(&self.0, &other.0) {", ("} else if other.is_empty() {",),
        )
        self.check_rejected_replacements(
            shell, "a fork starts with the birth root's generation floors",
            ".with_generation_floors(&generation_floors.0)",
            (".with_generation_floors(&Default::default())",),
        )

    def test_expiry_counts_only_compact_history_outside_retention(self):
        shell = "expiry-folded-total"
        for law, original, replacement in (
            ("only expiry-folded counts are compacted at checkpoint",
             "at.0 < floor && Projection::is_expiry_folded_count(&section.identity)", "at.0 < floor"),
            ("compaction combines an exact count per place strictly below the floor",
             "cut::superseded(&run, |((_, _, at), _)| at.0 < floor)", "run.len()"),
            ("compaction combines an exact count per place strictly below the floor",
             "kept.insert(newest.clone(), total);", "kept.insert(newest.clone(), total - 1);"),
            ("checkpoint compaction uses the catalog's surviving read floor",
             "head.compact_below(next.root.fold.read_floor())", "head.compact_below(head.head().system_time)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_retained_anomaly_projections_preserve_failed_encoding(self):
        law = "the reported and encoded anomaly share the retained outcome and encoding failures propagate"
        self.check_rejected_replacements("anchored-receipts", law,
                                         "self.retained_error().map(std::ops::Deref::deref)", ("None",))
        self.check_rejected_replacements("anchored-receipts", law,
                                         "RetainedAnomaly::encode).transpose()", ("RetainedAnomaly::encode).transpose().or(Ok(None))",))

    def test_family_and_held_copy_request_coordinates(self):
        for law, original, replacement in (
            ("the resolving member precedes the exact issuer position and optional part",
             "payload, &self.member, &self.erase.issuer", "payload, &self.erase.issuer, &self.member"),
            ("the resolving member precedes the exact issuer position and optional part",
             "part.map(u64::to_be_bytes)", "None"),
            ("the canonical resolution binds every unit and omits the attempt budget",
             "position: Some(self.erase.position)", "position: Some(self.budget)"),
            ("held copy retries include the member unit part and exact work variant",
             "self.unit, self.part, self.removes()", "self.unit, self.part, false"),
            ("kernel requests name the write tables or their dedicated maintenance tables",
             "Self::HeldCopies(_) => crate::record_effect::held_tables()", "Self::HeldCopies(_) => BTreeSet::new()"),
            ("admission charges only writes and the two router request families",
             "Self::RouterCalibration(request) => Ok(request.admission_bytes())", "Self::RouterCalibration(_) => Ok(0)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_capacity_conditions_share_the_unadorned_refusal(self):
        shell = "capacity-refusal"
        for law, original, replacement in (
            ("the after image uses every missing-column set and propagates the chosen read",
             "step::needs_tolerant(&before.aside, |lacks| !lacks.is_empty())", "false"),
            ("the grouped fold charges changed unread segments once at the sampled epoch",
             "left.unplaced != stays.unplaced", "left.unplaced.len() != stays.unplaced.len()"),
            ("the grouped fold charges changed unread segments once at the sampled epoch",
             "self.group_count(&any)?.one_more()?", "self.group_count(&any)?"),
            ("the grouped fold charges changed unread segments once at the sampled epoch",
             "[(-1, left), (1, stays)]", "[(1, left), (-1, stays)]"),
            ("only surviving declared epochs rebuild their groups",
             "step::count_declared(declared.len(), definition.dropped)", "step::count_declared(declared.len(), false)"),
            ("the prior index definitions and both drop flags select the exact census action",
             "prior.side_indexes == definition.side_indexes", "true"),
            ("the prior index definitions and both drop flags select the exact census action",
             "step::IndexAction::Measure => self.index_rows(table, definition)?,", "step::IndexAction::Measure => Vec::new(),"),
            ("a visible index segment requires the current generation and measured cells",
             "let Some(cells) = &version.cells else { return Err(crate::errors::invalid_record()) };", "let Some(cells) = &version.cells else { continue; };"),
            ("a visible index segment requires the current generation and measured cells",
             "size.index_bytes", "0"),
            ("a live position comes from the signed transaction version",
             "key.version().map(|version| version.0)", "Some(key.tx_id.0 as u64)"),
            ("a live layout checks both field counts before pairing names and nested types",
             "left_name.as_bytes(), right_name.as_bytes()", "left_name.as_bytes(), left_name.as_bytes()"),
            ("union legs preserve order and equal width",
             "zip(right.iter()).all(|(left, right)| identical_type(left, right))",
             "zip(right.iter()).all(|(left, _)| identical_type(left, left))"),
            ("replacement charges the current and previous type plus the full name",
             "document_charge(current, prior, name.len())", "document_charge(current, 0, name.len())"),
            ("a write that no page can hold is refused by its author, before its record is appended",
             "base.snapshot().require_page_layout(&write, memory)?;", ""),
            ("the layout asked for joins the write with everything its table holds",
             "&merge_column_types(&self.column_types(table), types)", "types"),
            ("an ordered range bound uses the shared fit or full refusal",
             "if !self.count_at_most(range, cut.system_time)? {", "if false {"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "|| count.at(rule.valid_at.unwrap_or(self.cut.system_time)),", "|| u64::MAX,"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "self.raised.contains(counted),", "false,"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "GroupCount::raises(&steps).then(|| self.group_count(&group.unplaced()).map(|_| ()))", "None"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "step::prepare_merge(held, check)", "step::prepare_merge(held, None)"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "step::counted(counted.is_unplaced(), current, counted.epoch)", "step::counted(false, current, counted.epoch)"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "step::counting(rule.valid_at.map(|at| at.0), now.0, Timestamp::MAX.0)", "step::Counting::Sweep"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "|| self.group_count(&counted.unplaced()).map(|unknown| !unknown.is_empty()),", "|| Ok(false),"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "step::Capacity::Exceeded => return Err(Anomaly::capacity_exceeded()),", "step::Capacity::Exceeded => {},"),
            ("the capacity refusal carries only the fit or full bit",
             'Self::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), "Capacity exceeded")',
             'Self::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), format!("Full at {range}"))'),
            ("both placements are judged against every member of the register",
             "        all.push(*pin);", "        if held.is_none() { all.push(*pin); }"),
            ("the operator reads every live member without a placement discount",
             "charges(&pins, Payer::Class(class), None, witnessed)", "pins.len()"),
            ("the ordered pin fold charges only live keys",
             "check_window(pin, witnessed_lo)?;\n        self.expire_pins(witnessed_lo);", "check_window(pin, witnessed_lo)?;"),
            ("only opposite arms of one request receive credit",
             "held.names(&ask.request) && matches!(held.on, SettlesOn::Commit)", "matches!(held.on, SettlesOn::Commit)"),
            ("replacement checks the candidate limits before assigning them",
             "crate::meta::require_limits(&limits, &self.index.definitions, &self.index.retention)?;", ""),
            ("the ordered cursor fold uses the same pin register",
             "fold_cursor_pin(&name, pin, self.pins.iter(), limit, position, witnessed_lo)?",
             "fold_cursor_pin(&name, pin, std::iter::empty(), limit, position, witnessed_lo)?"),
            ("the register backstop bounds both settlement outcomes",
             "held.of_class(*class), limits.pins.of(*class)", "0, limits.pins.of(*class)"),
            ("every affected constraint is cleared before a fit or full result",
             "require_constraint_clearance(visibility, self.meta.visibility(table).is_some(), None)?;", ""),
            ("every affected constraint is cleared before a fit or full result",
             "self.check_grouped_clearance(visibility)?;", ""),
            ("a grouped constraint can narrow its domain only by equality on the governed label",
             "rule.equals.get(&label.column)", "rule.equals.values().next()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_positional_form_changes_its_name_with_its_shape(self):
        check, = (check for check in json.loads((RULES / "embedded-reservation.json").read_text())["checks"] if "positional_form" in check)
        form = check["positional_form"]
        sources = {path: REPOSITORY.read(path) for path in REPOSITORY.paths(check["paths"])}

        def failures(path, original, replacement):
            changed = REPOSITORY.root / path
            self.assertIn(original, sources[changed])
            return list(positional_form_failures(
                REPOSITORY.root, {**sources, changed: sources[changed].replace(original, replacement, 1)}, "form", form))

        writer, submit, model = form["writer"], "rust/crates/typed/src/submit.rs", "rust/crates/typed/src/model.rs"
        table, floor = "rust/crates/value/src/id/table.rs", "rust/crates/typed/src/generation_floor/floor.rs"
        # What decides no byte may change under one name.
        for path, original, replacement in (
            (submit, "/// A whole row version, commit terms filled.", "/// Another comment."),
            (floor, "derive(Debug, Eq, PartialEq, serde", "derive(Debug, Eq, PartialEq, PartialOrd, serde"),
            (table, "    pub schema: String,", "    pub(crate) schema: String,"),
        ):
            with self.subTest(harmless=replacement):
                self.assertEqual(failures(path, original, replacement), [])
        for item, path, original, replacement in (
            ("Write", submit, "    Drop(TableName),\n    /// A whole row version", "    /// A whole row version"),
            ("Write", submit, "expiries: BTreeSet<i64>,\n    },\n    SetGlobal", "expiries: BTreeSet<i64>,\n        at: u64,\n    },\n    SetGlobal"),
            ("Row", model, "    pub place: Vec<u8>,\n    pub units: BTreeSet<Vec<u8>>,", "    pub units: BTreeSet<Vec<u8>>,\n    pub place: Vec<u8>,"),
            ("encode", writer, "self.predecessor.0, self.principal,", "self.principal, self.predecessor.0,"),
            ("DeleteValidTime", submit, "pub enum DeleteValidTime {\n    FromCommit,", "pub enum DeleteValidTime {\n    FromCommit(u64),"),
            ("GenerationFloor", floor, "    AtLeast(u64),\n    Exhausted,", "    Exhausted,\n    AtLeast(u64),"),
            ("GenerationFloor", floor, "AtLeast(u64),", "AtLeast(u32),"),
            ("GenerationFloor", floor, "PartialEq, serde::Serialize, serde::Deserialize))]", "PartialEq, serde::Deserialize))]"),
            ("TableRef", table, "    pub schema: String,", "    #[serde(default)]\n    pub schema: String,"),
            ("TableRef", table, "Hash, serde::Serialize, serde::Deserialize))]", 'Hash, serde::Serialize, serde::Deserialize), serde(into = "String"))]'),
        ):
            with self.subTest(replacement=replacement):
                found, = failures(path, original, replacement)
                self.assertIn(f"{item} is stored as", found)
        self.assertIn("holds Unlisted", failures(submit, "    FromCommit,", "    FromCommit(Unlisted),")[1])
        # The name in the source and the name of the stated shape are one.
        self.assertIn("does not write", failures(writer, form["name"], form["name"][:-1] + "9")[0])

    def test_embedded_reservations_defer_in_one_direction_and_expire_without_publication(self):
        shell = "embedded-reservation"
        for law, original, replacement in (
            ("only a turn whose footprint the decision changes blocks a reserved attempt",
             "rival.footprint.iter().any(|footprint| footprint.changed(changes, delta, occupied))", "true"),
            ("a guard matches its signed dependency",
             "instant.0 < expires", "true"),
            ("a guard matches its signed dependency",
             "registry_replaced || row_changed || dependency.matcher(Use::Unchanged).commit(delta, read) == Effect::Recheck", "true"),
            ("answer footprints come only from an authenticated observation of the conflicting submission",
             "self.reservation_footprint(request, guard, visibility.read_scope()),", "Ok(Vec::new()),"),
            ("answer footprints come only from an authenticated observation of the conflicting submission",
             "let answer = self.open_recorded_answer(sealed, recipe, &erased).map_err(invalid)?;",
             "let answer = self.decode_recorded_answer(sealed, recipe).map_err(invalid)?;"),
            ("answer footprints come only from an authenticated observation of the conflicting submission",
             "self.id, principal, self.state.incarnation,\n                    self.reservation_footprint(request, guard, visibility.read_scope()),",
             "self.id, principal, 0,\n                    self.reservation_footprint(request, guard, visibility.read_scope()),"),
            ("the serving order boundary preserves the lapsed turn's expiry kind",
             'Code::new("rtdb.tx/reservation-expired", Kind::Conflict(ConflictKind::Expired))',
             'Code::new("rtdb.tx/reservation-expired", Kind::Conflict(ConflictKind::Conflict))'),
            ("a deferred attempt publishes neither a receipt nor the candidate state",
             "return Ok(OrderedDecision::Deferred { until });", ""),
            ("a deferred attempt publishes neither a receipt nor the candidate state",
             "        let (state, effects) = self.stage(&decided, &advance, reflected, &erased)?;\n",
             "        let (state, effects) = self.stage(&decided, &advance, reflected, &erased)?;\n        self.commit(&decided, state.clone(), effects.clone(), &mut family, &erased)?;\n"),
            ("a deferred attempt publishes neither a receipt nor the candidate state",
             "let check = self.reservations.check(turn);", "let check = reservation::Check::default();"),
            ("the folded bound dominates absence and occupied slots bypass reservation admission",
             "RetryRoute::Retained => return unrecorded(self.replay_ordered(request, principal, cover)),",
             "RetryRoute::Retained => {}"),
            ("the folded bound dominates absence and occupied slots bypass reservation admission",
             "self.state.epochs.require(expected, family.independent(id))?;", ""),
            ("the folded bound dominates absence and occupied slots bypass reservation admission",
             "self.state.epochs.require(expected, family.independent(id))?;",
             "self.state.epochs.require(expected, true)?;"),
            ("the native replay supplies the refusal head before fresh application",
             "SubmitJudge::compare_receipt(retained, None, || {", "SubmitJudge::compare_receipt(None, None, || {"),
            ("the native replay supplies the refusal head before fresh application",
             "Ok(Some(rtdb_typed::submit::Recorded::Refused { head, cause })) => SubmitOrder::RecordedRefusal { head, cause },",
             "Ok(Some(rtdb_typed::submit::Recorded::Refused { cause, .. })) => SubmitOrder::Refused(cause),"),
            # A record that installs by another way than the live decision, or without its place in this history.
            ("a live decision and its record leave the engine through the same two steps",
             "let (state, effects) = self.stage(decided, &advance, carries, &erased)?;",
             "let (state, effects) = (self.state.as_ref().clone(), Effects::default());"),
            ("an installed record is of this database, of the next position and under a free key",
             "        if self.receipts.contains_key(&decided.receipt_key()) { return Err(Refusal::KeyConflict); }\n", ""),
            ("an installed record is of this database, of the next position and under a free key",
             "if self.head.checked_add(1) != Some(head.cut.through.0)", "if false"),
            ("an installed record continues the log it was decided on",
             "\n            || decided.predecessor != self.state.ancestry\n", "\n"),
            ("each position takes its name from the one before it and from what took it",
             "        state.ancestry = self.state.ancestry.after(&self.key, &self.id, position, state.time, step);\n", ""),
            ("a record opens whole or not at all, and its fingerprint is that of its own parts",
             "        if !input.is_empty() { return Err(invalid()); }\n", ""),
            ("a record opens whole or not at all, and its fingerprint is that of its own parts",
             "self.request.fingerprint(self.cover).is_ok_and(|fingerprint| fingerprint == self.fingerprint)", "true"),
            ("an embedded receipt depends on the units of the arm its bound denied",
             "        units.extend(request.denied_units(prepared.outcome()).iter().map(|unit| UnitDigest::of(unit)));\n", ""),
            ("the embedded commitments are taken under the blinding of their own part",
             "&submit.retry_key, blinding.as_ref())", "&submit.retry_key, None)"),
            ("an embedded receipt slot holds the digest of its key and never the key",
             "receipts: imbl::OrdMap<rtdb_value::retry_identity::RetryIdentity, MemoryReceipt>,",
             "receipts: imbl::OrdMap<(Digest, rtdb_value::retry_identity::RetryIdentity), MemoryReceipt>,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_r94_global_expectations(self):
        shell = "global-expectation"
        for law, original, mutants in (
            ("a mismatched folded generation refuses the guard before staging (R87 R94)",
             "view.view.global_generation(record) != Some(*generation)", ("false",)),
            ("a selected named global emits a write at the decision (R87 R94)",
             "emitted.push(Write::SetGlobal { key: key.clone(), value_digest: *value_digest });", ("drop(key);",)),
            ("an empty named globals map writes no section (R87 R94 N1)",
             "if !global_generations.is_empty() {", ("if true {",)),
            ("the predecessor uses the line position immediately below the decision (R87 R94)",
             "predecessor.global_through = Version(position.saturating_sub(1));", ("predecessor.global_through = head(view).cut.through;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r94_placed_global_guard_ordinal(self):
        self.check_rejected_replacements(
            "global-expectation", "the placed judge preserves the complete request guard ordinal (R94)",
            "Some(index)\n    }\n\n\n    fn generation_floor",
            ("self.view.meta().shard_placement().is_absent().then_some(index)\n    }\n\n\n    fn generation_floor",
             "Some(0)\n    }\n\n\n    fn generation_floor"),
        )

    def test_r94_atomic_publication_globals(self):
        shell = "global-expectation"
        self.check_rejected_replacements(
            shell, "a staged global mutation is restricted to the Home part (R94)",
            "Mutation::Erase(_) | Mutation::SetGlobal { .. }))",
            ("Mutation::Erase(_)))",),
        )
        self.check_rejected_replacements(
            shell, "the selected global shares the publication's transaction metadata and row effects (R94)",
            "decided.metadata.set_globals(writes);", ("let _ = writes;",),
        )

    def test_r94_publication_global_premises(self):
        shell = "global-expectation"
        for law, original, mutants in (
            ("the shared judge refuses the wrong incarnation before the predecessor is judged (R94)",
             "fence_gate.require_incarnation(adapter.fences.expected_incarnation)", ("fence_gate.require_incarnation(None)",)),
            ("only incarnation-bound common global guards join a publication (R94)",
             "for (at, part) in parts.iter().enumerate() {\n        part.require_expected_incarnation()?;",
             ("for (at, part) in parts.iter().enumerate() {",)),
            ("the canonical part authenticates its required incarnation (R94)",
             "expected_incarnation: part.expected_incarnation().map(|incarnation| incarnation.bytes().to_vec()),",
             ("expected_incarnation: None,",)),
            ("publication assembly carries one agreed incarnation to the deciding owner (R94)",
             "adapter.fences.expected_incarnation = Some(expected);", ("let _ = expected;",)),
            ("the shared append envelope preserves publication rows and conditions",
             "expect_global: self.expect_global,", ("expect_global: vec![],",)),
            ("stage and publish send global expectations through the shared append envelope (R94)",
             "part.expect_global.extend(expectations);",
             ("let _ = expectations;",)),
            ("even a conditionless staged fragment lowers all common expectations (R94)",
             "let guards = lower_common_guards(request)?;", ("let guards = Vec::new();",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r94_top_level_publish_preserves_the_terminal_envelope(self):
        self.check_rejected_replacements(
            "staged-publication", "hosted Publish bounds and admits the terminal part before queueing it with the manifest",
            "publication_terminal(request.terminal, request.expect_global, target.expected_incarnation)",
            ("request.terminal",),
        )

    def test_a_label_scoped_change_page_is_judged_at_every_frame(self):
        for law, original, mutant in (
            ("each frame of a label scoped change page is judged against the erases that followed its read",
             "Arc::clone(ports.node.catalog()), database, inflight,", "Arc::clone(ports.node.catalog()), database, later,"),
            ("a read with no partition keeps the delivery guard it was opened with",
             "DeliveryGuard::Judged(delivery_guard)", "DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_r94_held_global_generations(self):
        shell = "global-expectation"
        for law, original, mutants in (
            ("the retained projection uses the generation and incarnation at its cut (R94)",
             "meta.global_generation_at(record, version)", ("meta.global_generation_at(record, meta.head().basis.version())",)),
            ("the retained projection uses the generation and incarnation at its cut (R94)",
             "marker: Version(meta.incarnation_at(version.0)),", ("marker: Version(meta.incarnation_at(meta.head().basis.position())),",)),
            ("only unrestricted readers can project Home generations (R94)",
             "if *scope != ReaderScope::Unrestricted {", ("if false {",)),
            ("the pool seal authenticates the complete answer, its position and the records asked (R94)",
             "let answer = proto::ReadGlobalGenerationsReply { seal: Bytes::new(), ..reply.clone() };",
             ("let answer = proto::ReadGlobalGenerationsReply { cut: reply.cut.clone(), ..Default::default() };",)),
            ("the pool seal authenticates the complete answer, its position and the records asked (R94)",
             "[database, at.as_slice()].into_iter()", ("[database].into_iter()",)),
            ("a global answer is for the position and records asked before its seal is checked (R94)",
             "cut_step::generation_cut(request.at, at_cut.position, incarnation.marker.0)",
             ("true", "cut_step::generation_cut(None, at_cut.position, incarnation.marker.0)")),
            ("a global answer is for the position and records asked before its seal is checked (R94)",
             "cut_step::generation_visible(entry.generation, at_cut.position)",
             ("true",)),
            ("a generation opening checks the signed record digest or requires a genesis at zero",
             "cut_step::genesis_at(position)", ("true",)),
            ("a generation opening checks the signed record digest or requires a genesis at zero",
             "record.frame_digest.as_ref() != opened.header_digest", ("false",)),
            ("the projection is sealed and delivered under the bound scope (R94)",
             "self.bound_scope_after_snapshot(self.monotonic.now()).await?;\n        Ok((cleared, self.answer_release().await?))",
             ("Ok((cleared, self.answer_release().await?))",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r87_escrow_parent_placement(self):
        for shell, law, original, mutants in (
            ("bounds-parents-placed-iid", "the system definition places parent IIDs from creation (R87 §2.7.2)",
             "def.place_by = Some(PlaceBy::place());", ("def.place_by = None;",)),
            ("bounds-parents-placed-iid", "the catalog applies the intrinsic parent placement before reading an ordinary definition (R87 §2.7.2)",
             "return &BOUND_PARENT;", ("return &HOME;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r123_publication_scoped_cover_mutants(self):
        for law, original, mutants in (
            ('R123 the mask opens and stores the authenticated cover',
             'erased.record_custody_edep(*issuer.as_bytes(), position, dependency);', ('',)),
            ('R123 a framed cover must match the admitted request after owner shaping',
             'if self.custody_edep() != expected {', ('if false {',)),
        ):
            self.check_rejected_replacements("edep-publish-scoped-cover", law, original, mutants)

    def test_r123_lifecycle_cover_mutants(self):
        for law, original, mutants in (
            ("R123 a fork or a successor joins the client cover at the new stream's first version",
             'let first = state.stream.version(first_lsn)?;\n                state.transactions.fold_control(|head| head.with_edep_at(first, fork.custody_edep))?;',
             ('let first = state.stream.version(first_lsn)?;',
              'state.transactions.fold_control(|head| head.with_edep_at(Version(1), fork.custody_edep))?;',
              'let first = state.stream.version(first_lsn)?;\n                let first = Version(1);\n                state.transactions.fold_control(|head| head.with_edep_at(first, fork.custody_edep))?;')),
            ('R123 a created database joins the optional cover at genesis',
             'let head = head.with_meta(Arc::new(meta.with_edep_at(Version(1), *custody_edep)?));', ('let head = head.with_meta(Arc::new(meta));',)),
            ('PO-1 the client-cover birth envelope is omitted when unenrolled',
             'if let Some(dependency) = marks.custody_edep {', ('if let dependency = marks.custody_edep.unwrap_or_default() {',)),
        ):
            self.check_rejected_replacements("edep-birth-stamp", law, original, mutants)

    def test_r91_ordered_tuple_key(self):
        for law, original, mutants in (
            ("an ordered tuple encodes the place and indexed values (R87 §5)",
             "let mut key = ordered_place(place);\n    for value in values {",
             ("let mut key = Vec::new();\n    for value in values {",
              "let mut key = ordered_place(place);\n    for value in values.into_iter().skip(1) {")),
            ("equality seeks and row postings use the same tuple before the row identity (R87 §5)",
             "let mut key = ordered_tuple_key(&row.place, values)?;",
             ("let mut key = ordered_place(&row.place);",)),
            ("unique counts seek the same tuple as equality reads (R87 §5)",
             "let prefix = crate::seek::ordered_tuple_key(place, values).ok_or_else(invalid)?;",
             ("let prefix = place.clone();",)),
            ("unique counts seek the same tuple as equality reads (R87 §5)",
             "changed.of_tuple(table, columns, &prefix)?", ("changed.of_tuple(table, columns, place)?",)),
            ("the encoder writes the scalar that values compare by",
             "append_field(ordered_scalar(value), out)",
             ("append_field(scalar(value, |bits| bits), out)",)),
            ("a typed float compares and is stored by one word",
             "self.order_key().cmp(&other.order_key())", ("f64::from(self.0).total_cmp(&f64::from(other.0))",)),
        ):
            self.check_rejected_replacements("ordered-tuple-key", law, original, mutants)

    def test_placed_stage_parks_binding_checks_before_installing(self):
        shell = "placed-stage-binding"
        for law, original, mutant in (
            ("Stage leaves the ordered attempt to use the writer handle's bounded binding park",
             "admission, id: id.clone(), key: key.clone(), expected, body: body.clone(),\n                visibility: visibility.clone(), reply,\n            }).await;\n            match result {\n                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {\n                    self.reorder(&mut reordering, &mut applied, error).await?;",
             "admission, id: id.clone(), key: key.clone(), expected, body: body.clone(),\n                visibility: visibility.clone(), reply,\n            }).await;\n            match result {\n                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {\n                    return Err(error);"),
            ("Stage uses BindingClosed only for the settled ordinal carried by the ordered decision",
             "if let Some(location) = rtdb_tx::errors::staged_binding_location(&error)",
             "if let Some(location) = bindings.keys().next().copied()"),
            ("Stage uses BindingClosed only for the settled ordinal carried by the ordered decision",
             "binding_ref_index: Some(location.binding_ref_index),", "binding_ref_index: None,"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_r87_control_mark_header_time_is_sealed_but_is_not_a_batch(self):
        shell = "control-header-time-cross-stream"
        for law, original, mutants in (
            ("HC3 an aligned fence counts only a committed batch",
             "FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Committed(time), .. }) => FenceTime::Batch(time.0),",
             ("FrameHeader::Continuing(ContinuingHeader { time: ContinuingTime::Idle(time), .. }) => FenceTime::Batch(time.0),",)),
            ("HC3 authenticates physically interleaved streams without a log-wide time order",
             "    let start = first_batch.previous_last;",
             ("    if openings.windows(2).any(|p| p[0].header.system_time() > p[1].header.system_time()) {\n"
              "        return Err(malformed());\n"
              "    }\n"
              "    let start = first_batch.previous_last;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_dated_work_admission_mutants(self):
        for original, mutant in (
            ("left.unit() < right.unit()", "left.unit() <= right.unit()"),
            ("admission.origin().system_time.0, self.receipt.system_time.0", "self.receipt.system_time.0, self.receipt.system_time.0"),
            ("written.contains(&admission.unit())", "true"),
            ("first.expires_at().0", "admission.expires_at().0"),
            ("admission.origin().basis == self.receipt.basis", "true"),
        ):
            self.check_rejected_replacements(
                "dated-unit-frame", "the encoded mint time agrees with the receipt's ordered system time", original, (mutant,),
            )
        for law, original, mutant in (
            ("the transaction derives request and written units from the selected ordered effect",
             "self.receipt.replayed, matches!", "false, matches!"),
            ("the transaction derives request and written units from the selected ordered effect",
             "self.check_unit_mints(&admissions).map_err(|_| Refusal::Malformed)?;", ""),
            ("the separate fixed expiry is bound to the exact authenticated request and issuance policy",
             "expiry.identity != request || ", ""),
            ("the separate fixed expiry is bound to the exact authenticated request and issuance policy",
             "expiry.issued_at.0, expiry.expires_at.0, expiry.lifetime_at_issuance_micros.get()",
             "decision.system_time.0, expiry.expires_at.0, expiry.lifetime_at_issuance_micros.get()"),
            ("every selected unit needs affirmative evidence for its exact predecessor or original mint",
             "*witnessed == predecessor", "true"),
            ("local committed mint evidence cannot name the deciding position or later",
             "admission.origin.basis.position(), predecessor.position()",
             "admission.origin.basis.position(), decision.basis.position()"),
            ("fresh work closes at the earlier fixed expiry and requires witnessed time",
             "earliest_end(expiry.expires_at.0, &committed, lower.0)", "earliest_end(expiry.expires_at.0, &[], lower.0)"),
            ("only first mints get a new expiry at the ordered stamp and class window",
             "fixed_expiry(decision.system_time.0, window.get())", "fixed_expiry(lower.0, window.get())"),
            ("the transaction derives request and written units from the selected ordered effect",
             "        let decision = self.receipt.timed_cut();\n        let written: BTreeSet<_> = crate::record_effect::written_units(&self.effects).map(UnitDigest)\n            .chain(self.metadata.instant_units().map(|unit| UnitDigest::of(unit))).collect();",
             "        let decision = self.receipt.timed_cut();\n        let written: BTreeSet<_> = crate::record_effect::written_units(&[]).map(UnitDigest)\n            .chain(self.metadata.instant_units().map(|unit| UnitDigest::of(unit))).collect();"),
        ):
            self.check_rejected_replacements("dated-work-admission", law, original, (mutant,))

    def test_a_transaction_owner_section_never_replays_without_its_batch(self):
        for law, original, mutants in (
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             ("if !carries(SectionFamily::TxBatch) {\n"
              '                        return Err(invalid("A transaction owner section requires its batch"));'),
             (("if !carries(SectionFamily::TxBatch) && false {\n"
               '                        return Err(invalid("A transaction owner section requires its batch"));'), ("if !carries(SectionFamily::TxBatch) {\n"
               "                        "),)),
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             "                | SectionFamily::EventAdmission\n",
             ("",)),
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             "                | SectionFamily::SetGlobals\n",
             ("",)),
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             "                | SectionFamily::OwnerCounterEdit\n",
             ("",)),
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             "                | SectionFamily::FenceEdits\n",
             ("",)),
            ("replay refuses a transaction owner section, a write admission among them, without its batch",
             "                | SectionFamily::ReactionRetirements\n",
             ("",)),
        ):
            self.check_rejected_replacements("authz-ordered-admission", law, original, mutants)

    def test_the_batch_view_admits_only_a_live_permitted_row(self):
        for law, original, mutants in (
            ("the batch view admits only a row live at the commit's time under a permitted label",
             "let row = stored.filter(|row| row.live_at(self.time));",
             ("let row = stored;", "let row = stored.filter(|row| row.live_at(i64::MIN));",)),
            ("the batch view admits only a row live at the commit's time under a permitted label",
             ("if let Some(row) = &row { self.require_label(column, row)?; }\n"
              "        Ok(row)"),
             ("Ok(row)", ("if let Some(row) = &row { let _ = self.require_label(column, row); }\n"
               "        Ok(row)"),)),
        ):
            self.check_rejected_replacements("row-lifetime", law, original, mutants)

    def test_a_delta_respects_closing_units_and_enters_the_overlay(self):
        for law, original, mutants in (
            ("a put carries the basis of the commit that decides it",
             "Value::Binary(self.cut.basis.to_bytes().to_vec())",
             ("Value::Binary(Basis::new(self.cut.basis.database_id(), 0).to_bytes().to_vec())",)),
            ("each reached selected field or add is charged before evaluation and its puts enter the overlay",
             ("unclosed(view, &closing, &row.units, mutation)?;\n"
              "                let Some(Value::Int64(value))"),
             ("let Some(Value::Int64(value))",)),
            ("each reached selected field or add is charged before evaluation and its puts enter the overlay",
             ("return Err(Refusal::CounterType { mutation });\n"
              "                };\n"
              "                *value"),
             (("continue;\n"
               "                };\n"
               "                *value"),)),
            ("each reached selected field or add is charged before evaluation and its puts enter the overlay",
             "emitted.push(Write::Put { table: d.table.clone(), row });",
             ("",)),
        ):
            self.check_rejected_replacements("saturating-adds", law, original, mutants)

    def test_a_row_read_in_several_versions_is_still_live_at_its_time(self):
        for law, original, mutants in (
            ("a write of an arm leaves the parts of each slice that it does not cover, and then its own row",
             "Row { valid, ..slices[slice].clone() }",
             ("slices[slice].clone()",)),
            ("a typed read answers only rows live at its evaluation time",
             "let put = put.filter(|(row, _)| live_at.is_none_or(|at| row.live_at(at.0)));",
             ("let put = put.filter(|_| true);",)),
        ):
            self.check_rejected_replacements("row-expiry", law, original, mutants)
