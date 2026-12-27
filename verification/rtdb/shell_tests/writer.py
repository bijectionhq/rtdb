"""Mutation controls for the writer shells (spec/writer.allium)."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class WriterShellTests(ShellCase):
    def test_move_binds_the_readiness_checks_and_the_exact_fenced_chain(self):
        basis = "a move runs the selected readiness checks before reading the seat"
        named = "the applied prefix names the exact recovered segment and chain before handoff"
        cut = "only a confirmed move supplies a successor cut"
        for law, original, mutant in (
            (basis, "self.ready_for_move(basis).await?;", ""),
            (basis, "self.database.require_locally_clear()?;", ""),
            (named, "segment.genesis.base, end, &chain", "end, end, &chain"),
            (named, "fence_follows(applied.head.0, end.0, named)", "fence_follows(applied.head.0, end.0, true)"),
            (cut, "Self::NotFenced(error) | Self::Unknown(error) => Err(error)", "Self::NotFenced(error) => Err(error)"),
        ):
            self.check_rejected_replacements("membership", law, original, (mutant,))

    def test_expiry_claim_and_fire_keep_one_locked_invitation(self):
        claim = "the pending arm belongs to the same invitation until answered"
        drop = "only an unanswered drop leaves expiry to the seat"
        fire = "the locked invitation remembers exactly what the fire returns"
        for law, original, mutant in (
            (claim, "pending: Some(self.clone())", "pending: None"),
            (claim, "writer_owes(*invited, next, row, now)", "writer_owes(*invited, None, row, now)"),
            (drop, "self.pending = None;", ""),
            (drop, "*invitation.invited() = Invited::Unanswered;", "*invitation.invited() = Invited::Never;"),
            (fire, "*invited = after_fire(again);", "*invited = after_fire(None);"),
        ):
            self.check_rejected_replacements("automatic-expiry", law, original, (mutant,))

    def test_export_does_not_skip_a_publication_or_turn_receipt_failures_into_evidence(self):
        receipt = "the receipt belongs to the exact database and position and a read failure survives"
        suffix = "the suffix contributes every publication at its own position"
        units = "the export reads all reachable pages and files and propagates missing units"
        for law, original, mutant in (
            (receipt, ".read(database, position).await,", ".read(database, 0).await,"),
            (receipt, "export_step::receipt_status(receipt)", "Ok(receipt.is_ok())"),
            (suffix, "roots.insert((root.through, root.root));", ""),
            (suffix, "section.family() != <CatalogPublish as Schema>::NAME", "false"),
            (units, "keys.insert(key?);", "let _ = key;"),
            (units, "for name in descriptor?.object_names()", "for name in descriptor?.object_names().take(1)"),
            (units, "read_for_recovery(&UnitName::new(key)?).await?", "read_for_recovery(&UnitName::new(key)?).await.unwrap_or_default()"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_export_certification_uses_the_observed_end_and_the_requested_cut(self):
        exact = "only the exact exported end and its witnessed epoch release the image"
        barrier = "the census publishes the committed position with its recorded time and required tenure"
        for law, original, mutant in (
            (exact, "certify(position, time.0,", "certify(at.position.0, at.recorded_time.0,"),
            (exact, "cut_epoch.map(|epoch| epoch.0)", "Some(at.writer_epoch.0)"),
            (exact, "Verdict::Gap => Err(unreachable_cut(ScanError::Gap))", "Verdict::Gap => Ok(history)"),
            (barrier, "position: committed, recorded_time, writer_epoch", "position: committed, recorded_time: publish.t_through, writer_epoch"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_quiet_checkpoint_uses_the_wake_predecessor_and_its_own_progress(self):
        found = "only the requested wake names the predecessor checkpoint"
        progress = "member progress comes from the same root whose reaction slot was quiet"
        for law, original, mutant in (
            (found, "address.wake_event(*at) == event", "true"),
            (found, "at.and_then(Version::previous)", "at"),
            (found, "index.reaction_cut(roots, quiet_through)", "index.reaction_cut(roots, through)"),
            (progress, "index.slots(before, address.row())", "index.slots(roots, address.row())"),
            (progress, "start_step::quiet_checkpoint(before, occupied)", "Ok(Some(before))"),
            (progress, "index.member_progress(quiet, address)", "index.member_progress(roots, address)"),
            (progress, "consumed: consumed.after()", "consumed: Version(0)"),
        ):
            self.check_rejected_replacements("authz-firing-gate", law, original, (mutant,))

    def test_only_a_keeper_lapse_or_erase_decision_opens_the_held_path(self):
        lapse = "only a keeper lapse opens the dated hold and the unbounded hold stays closed"
        seen = "a stamp refusal arms the hold and other observations pass through the member decision"
        clock = "the writer consults the current erase hold before taking an authenticated append witness"
        for law, original, mutant in (
            (lapse, "Self::UntilDecided => true,", "Self::UntilDecided => false,"),
            (lapse, "!rtdb_value::lapse::lapsed(Timestamp(lapses_at), lower)", "lower.is_some()"),
            (seen, "rtdb_value::lapse::arm(lower.as_timestamp(), wait)", "Some(lower.as_timestamp())"),
            (seen, "hold_step::decision(may_erase, decided)", "hold_step::decision(may_erase, true)"),
            (clock, "append_may_witness(append_witness, erase_waits, request.uses_erasure())",
             "append_may_witness(append_witness, false, request.uses_erasure())"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_exact_mirror_adoption_and_import_keep_their_own_evidence(self):
        mirror = "the mirror checks the requested database and cut under the same guard as the retained head"
        adoption = "a required adoption path checks live child links and projects only inherited cuts"
        sealed = "the import checks every unit against one closure at the erase issuer and position"
        for shell, law, original, mutant in (
            ("view-cache", mirror, "u128::from_be_bytes(state.database_id)", "u128::from_be_bytes(basis.database_id())"),
            ("view-cache", mirror, "basis.order(state.head.applied.cut().basis)", "basis.order(basis)"),
            ("view-cache", mirror, "committed_lsn = state.committed_lsn", "committed_lsn = Lsn(0)"),
            ("unit-binding-retirement", adoption, "lineage::has_child(store, inherited.birth.database, inherited.child).await?", "true"),
            ("unit-binding-retirement", adoption, "parent.as_u128(), through.0, inherited.through", "parent.as_u128(), through.0, through.0"),
            ("unit-binding-retirement", adoption, "pending = remaining;", "pending = None;"),
            ("unit-binding-retirement", adoption, "adoption_step::finish_path(pending, path)", "Some(path)"),
            ("recovery-certificate", sealed, "import_step::search(need, erase.units().len())", "need"),
            ("recovery-certificate", sealed, "image.database().as_u128(), closure.issuer.as_u128()", "closure.issuer.as_u128(), closure.issuer.as_u128()"),
            ("recovery-certificate", sealed, "erase.at().0, closure.position", "closure.position, closure.position"),
            ("recovery-certificate", sealed, "erase.units().iter().position(|unit| !closure.erase.units.contains(unit))", "None"),
            ("recovery-certificate", sealed, "import_step::accept(need, found)", "true"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_receipt_opening_precedes_an_unappended_answer(self):
        prefix = "the acknowledged cut and ancestry come from one durable state after prefix admission"
        stored = "only a current stored receipt or an opened replay can supply an answer"
        waits = "only pending original receipts consult the acknowledged end of this writer"
        opens = "a judged receipt must open before the unappended answer checks the acknowledged end"
        for law, original, mutant in (
            (prefix, "database.require_prefix()?;", ""),
            (prefix, "database.durable_transactions()?", "database.transactions()?"),
            (prefix, "ancestors: state.head().meta.ancestors()", "ancestors: &[]"),
            (stored, "stored.answer(current).map(Self)", "Ok(Self(stored.receipt))"),
            (stored, "match stored.answer(current)?", "match stored.receipt"),
            (stored, "RetryVerdict::KeyConflict(receipt) => Err(receipt),", "RetryVerdict::KeyConflict(receipt) => Ok(Self(receipt)),"),
            (waits, "stages_step::check_prefix(receipt.replayed)", "true"),
            (waits, "end.awaits(receipt.basis)", "false"),
            (opens, "database.open_judged(receipt).await", "Ok(Self::Waiting(receipt))"),
            (opens, "match self.opened(database).await?", "match self"),
            (opens, "Answer::unappended(receipt, &AcknowledgedEnd::of(database)?)", "None"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_quarantine_withdraws_before_reporting_and_marks_only_recorded_incidents(self):
        refusal = "admission refuses the quarantined database with its own identity"
        withdraw = "the withdrawn writer bounds the held seal by the last acknowledgement before reporting"
        record = "only a successful record of the pending incident marks it recorded"
        for law, original, mutant in (
            (refusal, "admission_step::refused_database(state.quarantined, db)", "admission_step::refused_database(false, db)"),
            (withdraw, "self.writes().withdraw_writer();", ""),
            (withdraw, "bound::bounds(acknowledged, sent.previous_last.0)", "true"),
            (withdraw, "self.clear_exact_mirror();", ""),
            (withdraw, "held: held.map(bytes)", "held: Some(bytes(sent))"),
            (withdraw, "self.seat.admission.quarantined = quarantined;", "self.seat.admission.quarantined = false;"),
            (record, "Ok(()) => self.seat.equivocation.recorded()", "Ok(()) => ()"),
            (record, "Err(error) => tracing::error!", "Err(error) => self.seat.equivocation.recorded(), _ => tracing::error!"),
        ):
            self.check_rejected_replacements("standing", law, original, (mutant,))

    def test_parked_projection_uses_the_movement_fence_and_checked_deadlines(self):
        floor = "the parked floor respects the move and suspension fences on its checked cold head"
        holds = "the parked hold checks both retained deadline roots on the observed lineage and version window"
        for law, original, mutant in (
            (floor, "step::floor(moving, witnessed)", "step::floor(false, witnessed)"),
            (floor, "log.suspension_fence(head).await.map_err(log_error)?", "None"),
            (floor, "snapshot.held_lane(after, through, window)", "snapshot.held_lane(None, through, window)"),
            (holds, "retained_deadline_slots(observed).await.map_err(log_error)?", "retained_deadline_slots(observed).await.ok().flatten()"),
            (holds, "head.cut().basis.version(), head.meta.floor_version()", "head.meta.floor_version(), head.meta.floor_version()"),
            (holds, "RowDeadlineRoots { slots, fired }, basis, floor", "RowDeadlineRoots { slots, fired }, floor, basis"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_record_openings_and_split_evidence_are_bound_to_their_original_inputs(self):
        seal = "the writer binds public frame metadata to the payload digest and leaf"
        read = "the read adapter releases only plaintext that agrees with the header"
        stage = "the staged child opening must verify against that child's filter digest"
        destroy = "only the selected child lineage can destroy its staged birth filter"
        split = "both signed votes are reported even when storing the split history fails"
        for law, original, mutant in (
            (seal, "sealed_header((header, restore_opening), encoded, digest)", "sealed_header((header, None), digest, digest)"),
            (seal, "address.stream, address.version.0", "0, address.version.0"),
            (read, "checked_opening((payload, body), checked)?", "checked_opening((payload, body), Ok(true))?"),
            (read, "checked)?.ok_or_else(invalid_opening)?", "checked).ok().flatten().ok_or_else(invalid_opening)?"),
            (read, "restored_control_fields(at, coordinates, sections)?", "restored_control_fields(at, coordinates, sections).ok().flatten()"),
            (stage, "opening.verifies(image.filter_digest.into())", "Ok(true)"),
            (stage, "checked_opening(opening, checked)?", "Some(opening)"),
            (destroy, "StagedSelection { keys: self.log_record_keys(database, founder)", "StagedSelection { keys: self.log_record_keys(fork.parent, founder)"),
            ("the write adapter seals a new payload once", "seal_fork_birth(address, filter, staged, plain)", "seal_fork_birth(address, filter, &[], plain)"),
            ("a bad opening reports the segment database and committed position", "database(&segment.genesis.db)", "database(&[])"),
            (split, "kept_vote(&found.other)", "kept_vote(&found.one)"),
            (split, "other_signed = %record.votes[1].signed", "other_signed = %record.votes[0].signed"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (mutant,))

    def test_revocation_observations_stay_with_their_cell_and_original_epoch(self):
        for original, mutants in (
            ("step::for_cell(observation.cell() == cell.as_str(), observation)", ("Some(observation)",)),
            ("self.refresh_for_write().await?;", ("",)),
            ("step::for_epoch(epoch.epoch.0, self.authority()?.epoch.0, observed)",
             ("Some(observed)", "step::for_epoch(epoch.epoch.0, epoch.epoch.0, observed)")),
            ("self.writes().append_trust_only(epoch, &edit).await?;", ("",)),
        ):
            self.check_rejected_replacements(
                "ordered-principal-revocations", "new rows append as a trust-only batch in the current writer epoch",
                original, mutants,
            )

    def test_router_pass_retires_models_first_and_commits_under_the_observed_plan(self):
        for law, original, mutant in (
            ("only a writer starts a pass and it retires outlived models before reading places",
             "Role::Follower => None,", "Role::Follower => Some(0),"),
            ("only a writer starts a pass and it retires outlived models before reading places",
             "self.take_outlived_models(&mut pass).await?;", ""),
            ("a failed taint batch retries each model separately and remembers individual failures",
             "self.take_models(pass, ids.clone()).await.is_ok()", "self.take_models(pass, ids.clone()).await.is_err()"),
            ("a failed taint batch retries each model separately and remembers individual failures",
             "self.take_models(pass, BTreeSet::from([id.clone()]))", "self.take_models(pass, BTreeSet::new())"),
            ("a failed taint batch retries each model separately and remembers individual failures",
             "failed.insert(id);", ""),
            ("a taint counts as work only after commit under the observed basis and erase plan",
             "RouterChange::Taint { ids,", "RouterChange::Taint { ids: BTreeSet::new(),"),
            ("a taint counts as work only after commit under the observed basis and erase plan",
             "request).await?;\n        pass.worked = true;", "request).await.ok();\n        pass.worked = true;"),
            ("activation pins its cut before commit and calibration takes the observed plan",
             "activation_pin = Some(self.pin_read(head.cut().basis.version()).await?.0);",
             "drop(self.pin_read(head.cut().basis.version()).await?);"),
            ("activation pins its cut before commit and calibration takes the observed plan",
             "calibrate_generation(pass, id, publisher.planned,", "calibrate_generation(pass, id, rtdb_fold_core::erasure::LedgerMark::empty(),"),
            ("calibration measures the pinned activation and commits before recording progress",
             "let (_pin, held) =", "let (_, held) ="),
            ("calibration measures the pinned activation and commits before recording progress",
             "self.commit_router_calibration(pass.epoch, planned, calibration).await?;", ""),
            ("training marks work and requests its flush after committing at the planned head",
             "self.commit_router(pass.epoch, publisher.planned, request.clone()).await?;", ""),
            ("a place failure stops the pass on loss of its writer epoch",
             "keeps_seat(self.routing_epoch(), pass.epoch)", "keeps_seat(Some(pass.epoch), pass.epoch)"),
            ("only a committed training counts and an error goes to the seat check",
             "Err(error) => self.note_failure(pass, scope, error)?,", "Err(_) => {},"),
            ("only a committed training counts and an error goes to the seat check",
             "Ok(TrainingStep::Flat) => {}", "Ok(TrainingStep::Flat) => return Ok(1),"),
            ("a generation awaiting a flush or waiting for work records no progress",
             "GenerationStep::Waits => return Ok(()),", "GenerationStep::Waits => self.router_progress().record(id.clone(), true),"),
        ):
            self.check_rejected_replacements("router-pass", law, original, (mutant,))

    def test_router_pass_preserves_its_budgets_cancellation_and_failure(self):
        for law, original, mutant in (
            ("training and immediate flushes stay within their separate budgets",
             "may_train(trained, TRAININGS)", "may_train(0, TRAININGS)"),
            ("training and immediate flushes stay within their separate budgets",
             "flushes += 1;", ""),
            ("the deadline preserves unfinished work and cancellation stops new work",
             "is_late(run.as_nanos(), time.as_nanos())", "is_late(run.as_millis(), time.as_nanos())"),
            ("the deadline preserves unfinished work and cancellation stops new work",
             "leaves_work(pass.unfinished, cancelled, late)", "leaves_work(false, cancelled, late)"),
            ("the deadline preserves unfinished work and cancellation stops new work",
             "stops(cancelled, late)", "stops(false, late)"),
            ("the final flush respects cancellation and an idle pass returns its failure",
             "flushes_last(pass.awaiting_flush, pass.cancellation.is_cancelled())", "flushes_last(pass.awaiting_flush, false)"),
            ("the final flush respects cancellation and an idle pass returns its failure",
             "Some(error) if fails => Err(error)", "Some(error) if fails => Ok(false)"),
            ("the final flush respects cancellation and an idle pass returns its failure",
             "follows_soon(pass.worked, pass.unfinished)", "follows_soon(pass.worked, false)"),
            ("both place lists rotate from the position of the observed head",
             "start(turn, places.len())", "start(0, places.len())"),
        ):
            self.check_rejected_replacements("router-pass", law, original, (mutant,))

    def test_writerless_boundary_binds_the_seat_checkpoint_and_erasure_ledgers(self):
        for law, original, mutant in (
            ("the seat continues the sealed end on the observed segment",
             "step::is_seated(&stand.segment.genesis == hot,", "step::is_seated(true,"),
            ("the boundary settles erasure before publishing under both masking floors",
             "end).await?.0, hot.masking_base.0", "end).await?.0, 0"),
            ("the boundary settles erasure before publishing under both masking floors",
             "self.settle_sealed_erasure(log, &head.value, epoch).await?;", ""),
            ("every boundary projection requires a ledger reading covering the owed notice",
             "self.require_boundary_masked(read.mark())?;", ""),
            ("every boundary projection requires a ledger reading covering the owed notice",
             "!masked_through(owed.at().0,", "!masked_through(0,"),
            ("boundary coverage arms erasure from the beginning of every ledger",
             "self.erasure_work().masked_under(&LedgerMark::empty());", ""),
            ("the reopened boundary checks the signed checkpoint against the database end and masking base",
             "crate::recovery::check_boundary_image(log, hot, &image)?;", ""),
            ("the reopened boundary checks the signed checkpoint against the database end and masking base",
             "checkpoint_agrees(same_database,", "checkpoint_agrees(true,"),
            ("the reopened boundary checks the signed checkpoint against the database end and masking base",
             "checkpoint.through.0, end.0,", "end.0, end.0,"),
            ("the reopened boundary checks the signed checkpoint against the database end and masking base",
             "checkpoint.last_masking.0, hot.masking_base.0,", "checkpoint.last_masking.0, 0,"),
            ("the reopened boundary checks the signed checkpoint against the database end and masking base",
             "hot.masking_base.0, evident)", "hot.masking_base.0, true)"),
            ("the boundary cut covers the sealed version and preserves the published reader floor",
             "cut_covers(cut.basis.version().0, version.0,", "cut_covers(version.0, version.0,"),
            ("the boundary cut covers the sealed version and preserves the published reader floor",
             "read_floor().0, previous", "read_floor().0, None"),
            ("masking folds nonempty pages of the sealed segment through its exact end",
             "while next <= end", "while next < end"),
            ("masking folds nonempty pages of the sealed segment through its exact end",
             "if page.records.is_empty()", "if false"),
            ("masking folds nonempty pages of the sealed segment through its exact end",
             "page.segment == sealed.id", "true"),
            ("masking folds nonempty pages of the sealed segment through its exact end",
             "masking_fold(last, next, end,", "masking_fold(last, next, Lsn(u64::MAX),"),
        ):
            self.check_rejected_replacements("registered-retained-roots", law, original, (mutant,))

    def test_frozen_sources_are_checked_before_page_output(self):
        for law, original, mutant in (
            ("a flush checks the frozen version before selecting tables",
             "require_position(frozen, through)?;", ""),
            ("a flush checks the frozen version before selecting tables",
             "frozen.hi().version().map(|at| at.0)", "Some(through.0)"),
            ("only selected keyed tables enter the ordered frozen set",
             "table_class(name) == TableClass::StreamLocal", "false"),
            ("only selected keyed tables enter the ordered frozen set",
             "cut_step::source(table.row_count(), local,", "cut_step::source(0, local,"),
            ("each nonempty leaf reserves its weighing budget before cutting",
             "let _scratch = memory.reserve(budget)?;", ""),
        ):
            self.check_rejected_replacements("segment-unit-filter", law, original, (mutant,))

    def test_live_reader_pins_hold_both_floors(self):
        for law, original, mutant in (
            ("pin acquisition holds the requested version and time under the same lock",
             "join(held.get(&at).copied(), time.0)", "join(None, time.0)"),
            ("release applies leave only at the pinned version",
             "held.insert(self.at, left);", "held.remove(&self.at);"),
            ("the first version and the earliest time are read independently",
             "self.lock().keys().next().copied()", "self.lock().keys().last().copied()"),
            ("the first version and the earliest time are read independently",
             ".reduce(earlier)", ".next()"),
        ):
            self.check_rejected_replacements("pin-floor", law, original, (mutant,))

    def test_no_reclamation_cursor_is_installed_before_settlement(self):
        self.check_rejected_replacements(
            "bound-walk", "the four ledgers retain their places including the home block",
            "u64::from(HOME_OWNER).to_be_bytes().to_vec()", ("BOUND_PLACE.to_vec()",),
        )
        for original, mutant in (
            ("Page::Rejected((basis, other))", "Page::Validated"),
            ("Page::Validated,", "Page::Applied,"),
            ("walk_step::settle(page, complete, walk)", "walk_step::settle(page, true, walk)"),
            ("self.bound_reclaim.walk = next;", "self.bound_reclaim.walk = None;"),
        ):
            self.check_rejected_replacements(
                "bound-walk", "only settlement installs the proposed ledger cursor", original, (mutant,),
            )

    def test_evicted_ledger_is_not_an_empty_ledger(self):
        for original, mutant in (
            ("head.catalog().flushed(&table).is_some()", "false"),
            ("head.snapshot().contains_table(&table)", "false"),
            ("from, to, wanted).await", "from, to, wanted).await.or_else(|_| Ok(Vec::new()))"),
        ):
            self.check_rejected_replacements(
                "bound-walk", "evicted ledgers are read at the applied cut or return the read failure", original, (mutant,),
            )

    def test_bound_walk_charges_every_key_and_removes_the_end_last(self):
        for law, original, mutant in (
            ("the sweep counts each key and resumes a full page on its own ledger",
             "read += keys.len();", "read += keys.iter().filter(|(_, live)| *live).count();"),
            ("the sweep counts each key and resumes a full page on its own ledger",
             "resume(keys.last(), keys.len(), wanted)", "resume(keys.last(), keys.len(), SWEEP_PAGE_SIZE)"),
            ("the sweep counts each key and resumes a full page on its own ledger",
             "walk.from = after(last)", "walk.from.clear()"),
            ("only the complete walk removes the generation end",
             "walk_step::remove_end(walk.table, ledgers.len())", "true"),
            ("only the complete walk removes the generation end",
             "if complete { rows.push", "if !complete { rows.push"),
        ):
            self.check_rejected_replacements("bound-walk", law, original, (mutant,))

    def test_automatic_expiry_witnesses_the_seat_and_the_row_end(self):
        for law, original, mutant in (
            ("the writer installs the expiry deadline and retry pause from one decision",
             "owner_step::arm(self.next, self.retry_at, deadline)", "owner_step::arm(self.next, None, deadline)"),
            ("only the exact live segment and an open deadline head authorize an expiry root",
             "current.id == seat.segment().id", "true"),
            ("only the exact live segment and an open deadline head authorize an expiry root",
             "HeadRoots::of(observed)", "HeadRoots::of(old)"),
            ("a seed checks the exact row end before installing it",
             "takes_up(ends, *at)", "takes_up(ends, 0)"),
            ("a seed checks the exact row end before installing it",
             "let entries = named.into_iter()", "let entries = other.into_iter()"),
        ):
            self.check_rejected_replacements("automatic-expiry", law, original, (mutant,))

    def test_exact_before_fence_mutants(self):
        shell = "exact-before-fence"
        for law, original, mutant in (
            ("the grant takes the maximum of the seed upper bound and its admitted floors",
             "census_moment.max(witnessed.upper()).max(witnessed.lower())", "census_moment.max(witnessed.lower())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_decision_is_placed_and_recorded_by_the_queue(self):
        shell = "group-commit"
        for law, original, mutant in (
            ("the writer's last decision is the queue's, over the durable cut",
             "self.in_flight.last_decided(self.durable.cut())", "self.durable.cut()"),
            ("a candidate queues the batch, the cut and the metadata of the decision whose record it holds",
             "let pending = InFlight::new(cut, identity, batch, meta);", "let pending = InFlight::new(self.cut(), identity, batch, meta);"),
            ("a candidate's record leaves it only once the queue holds its entry",
             "let pending = order::stage(&mut self.in_flight, pending).map_err(|why| match why {",
             "let pending = Ok(&pending).map_err(|why| match why {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            shell, "a decision whose record no append carries is refused where its record is made, before it is staged",
            "require_fits(body).map_err(|refused| if held.of().erases() { name_erase(refused, held.of()) } else { refused })?;", ("",),
        )
        self.check_rejected_replacements(
            shell, "a decision whose record no append carries is refused where its record is made, before it is staged",
            "if defers && tx.recorded_bytes(rows) <= SMALL_RECORD_BYTES {", ("if defers {",),
        )

    def test_signed_position_cutover_mutants(self):
        self.check_rejected_replacements(
            "window-pending", "prepared time is checked against its live stand and retained clock",
            "self.advance_online(strengthened.online_bounds()).ok()", ("self.advance_online(sample.round.online_bounds()).ok()",),
        )
        self.check_rejected_replacements(
            "exact-before-fence", "a seated decision is seeded only by a nonce-bound round of its segment",
            "let stamps = self.log.fresh_stamps(&stand.segment).await?;",
            ("let stamps = stand.last_append_stamps()?;",),
        )
        self.check_rejected_replacements(
            "exact-before-fence", "a round becomes a time only within reach",
            ".map_err(|beyond| Anomaly::from_code(crate::errors::BEYOND_REACH, beyond.told()))?;", (".ok();",),
        )
        self.check_rejected_replacements(
            "n1-idle-floor", "append lower bounds are group minima and fold monotonically",
            "prev.durable_fact().max_floor(folded.durable_fact())", ("folded.durable_fact()",),
        )
        self.check_forbidden_replacements(
            "exact-before-fence", "a decision cannot judge post-append position evidence",
            "census_moment: census.max(witnessed.upper()),",
            ("census_moment: stamps.durable_by(p).map(Timestamp).unwrap_or(census),",),
        )
        self.check_forbidden_replacements(
            "exact-before-fence", "a decision cannot judge post-append position evidence",
            "TimeWindow { not_before: None, before }).fit(time)",
            ("TimeWindow { not_before: None, before }).fit(stamps.durable_by(p).map(Timestamp).unwrap_or(time))",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "only a settled key-home tombstone confirms a lineage retirement",
            "commit(&path(lineage), Change::Keep).await?.held, Held::Retired",
            ("read(&path(lineage)).await, Err(Error::Punctured)",),
        )

    def test_family_capture_cannot_skip_a_member_or_turn_a_failure_into_success(self):
        trial = "an ended issuer's hold is out of the way of the next hold, once its mark is closed"
        refusal = "a failed restore releases its party and returns the original noncontention failure"
        record = "a fresh hold only attaches captured versions and closes its fence on capture failure"
        for law, original, mutant in (
            (trial, "probe_issuer(foreign, ended.insert(issuer))", "probe_issuer(foreign, true)"),
            (refusal, "restore_failure(error.code == rtdb_store::errors::CONTENDED, error)", "restore_failure(true, error)"),
            (record, "if retry {", "if !retry {"),
            (record, "self.close_family_hold(&fence).await?;\n                Err(error)", "Err(error)"),
        ):
            self.check_rejected_replacements("hold-close-due", law, original, (mutant,))
        index = "the family capture rejects duplicate members and incomplete or changing child indexes"
        masks = "capture obtains complete masks and reads both current and undone versions before sealing"
        for law, original, mutant in (
            (index, "(!manifest.has_pending_child_edit()).then", "true.then"),
            (index, "Uuid::try_parse(key).is_ok_and(|child|", "Uuid::try_parse(key).map_or(true, |child|"),
            (index, "hold_step::capture_children(children, coverage)", "Some(children)"),
            (masks, "if !read.erasures().left_out(None).is_empty()", "if false"),
            (masks, "self.whole_masks_of(member, head.meta.descent()).await?", "Default::default()"),
            (masks, "fence.seal_capture(store).await?;", ""),
        ):
            self.check_rejected_replacements("hold-fork-issuer-commits", law, original, (mutant,))

    def test_hold_takeover_and_private_rewind_mutants(self):
        """\u00a72.10-H-d2 (H.19 G6, G11 step 4): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-stream-takeover', "G6 a lease of the head's tenure that outlived HOLD_ARM_WAIT asks the pool for a successor seat (\u00a72.10-H.19 G6)",
             'reporter.arm_hold_takeover(log.database(), asker).await?;', ('let _ = reporter;',)),
            ('hold-stream-takeover', "G6 a stalled lease settles only through the successor's tenure (d), never by its age (\u00a72.10-H.19 G6, HG3\u2032)",
             'HoldLease::settles(lease.as_ref(), instance, through),',
             ('taken_over || HoldLease::settles(lease.as_ref(), instance, through),',)),
            ('hold-stream-takeover', "G6 a stalled lease settles only through the successor's tenure (d), never by its age (\u00a72.10-H.19 G6, HG3\u2032)",
             'CutPair::Cold(image.cut.through.0, through.0)', ('CutPair::Cold(through.0, through.0)',)),
            ('hold-stream-takeover', "G6 a stalled lease settles only through the successor's tenure (d), never by its age (\u00a72.10-H.19 G6, HG3\u2032)",
             'CutPair::Hot(head.segment().map(|own| own.id.0), segment.0)', ('CutPair::Hot(Some(segment.0), segment.0)',)),
            ('hold-stream-takeover', "G6 a stalled lease settles only through the successor's tenure (d), never by its age (\u00a72.10-H.19 G6, HG3\u2032)",
             'pair, log.scoped_heads().is_some(), lease.map(|held| held.epoch), epoch,', ('pair, true, Some(0), epoch,',)),
            ('hold-stream-takeover', 'G6 the takeover is the pool\'s failover wake, due now (\u00a72.10-H.19 G6)',
             'DuePurpose::Awake { at_micros: 0 }', ('DuePurpose::Unbound { at_micros: 0 }',)),
            ('hold-private-rewind', 'G11 a rewind is gated after its seal, and a refused one returns the register to its base (\u00a72.10-H.19 G11 steps 1 and 4)',
             'if let Some(ticket) = ticket { ticket.unsent(); }', ('drop(ticket);',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'self.fence.take().ok_or_else(invalid_restore)?.cancel_empty().await.map_err(log_anomaly)?;', ('',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'Stage::Reserving => Known::Asked,', ('Stage::Reserving => Known::Unreserved,',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'Err(error) => (Work::Refused(error), None, None),', ('Err(error) => return Err(error),',)),
            ('hold-private-rewind', 'a started append declines the restore only on a definite refusal that is no equivocation',
             'VerifiedAppendError::Write(error @ WriteError::Unknown(_)) => Self::unknown(write_anomaly(error)),',
             ('VerifiedAppendError::Write(error @ WriteError::Unknown(_)) => Self::Refused(write_anomaly(error)),',)),
            ('hold-private-rewind', 'a started append declines the restore only on a definite refusal that is no equivocation',
             'Err(NotLanded::Unknown(error)) => Told::Maybe(error),', ('Err(NotLanded::Unknown(error)) => Told::NotTaken(error),',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'Err(attempt_run::Refusal::Open(error)) => Err(error.with_prior_use_unknown()),', ('Err(attempt_run::Refusal::Open(error)) => Err(error),',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'let holds = fence.settled()? == RestoreEnd::Recorded;', ('let holds = false;',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'Err(log_anomaly(Refusal::Busy).with_prior_use_unknown()),', ('Err(log_anomaly(Refusal::Busy)),',)),
            ('hold-private-rewind', 'a restore whose receipt is stored is never refused as not applied',
             'saved.ok_or_else(invalid_restore)?).await\n                    .map_err(Anomaly::with_prior_use_unknown),',
             ('saved.ok_or_else(invalid_restore)?).await,',)),
            ('hold-private-rewind', 'a restore whose receipt is stored is never refused as not applied',
             'return self.shown_restore(log, saved).await.map_err(Anomaly::with_prior_use_unknown);',
             ('return self.shown_restore(log, saved).await;',)),
            ('hold-private-rewind', 'early restore refusals use the captured claim or the original empty fence',
             'port.answer(ask).await.unwrap_or_else(Told::Failed);', ('port.answer(ask).await.unwrap_or(Told::Done);',)),
            ('hold-private-rewind', 'only the owner that ends the attempt opens the work before the append and holds the private writer',
             'pub(in crate::pipeline) struct Unsent<T>(Result<RestoreStep<T>>);', ('pub(in crate::pipeline) struct Unsent<T>(pub Result<RestoreStep<T>>);',)),
            ('hold-private-rewind', 'G11 a recovered empty rewind is gated again before it is resent, and cancelled when refused (\u00a72.10-H.19 G11 step 4)',
             'rewind_ticket(gate, at).await?.unsent();', ('drop(rewind_ticket(gate, at).await?);',)),
            ('hold-stream-takeover', 'G6 the settle is bounded by HOLD_ARM_WAIT plus one takeover, then TakeoverBlocked (\u00a72.10-H.19 G6, HC3\u2032)',
             '() = monotonic.sleep_until(give_up) => Err(takeover_blocked()),', ('() = std::future::pending::<()>() => Err(takeover_blocked()),',)),
            ('hold-private-rewind', 'the saved restore receipt binds its marker digest to the authenticated frame',
             '|| sealed_restore.frame.opening.header.digest() != recorded.marker.frame_digest', ('',)),
            ('hold-private-rewind', 'the saved parked head supplies the epoch to reopening and exposure',
             'if !restore::resumes(&pending, &retry, predecessor_epoch) { return Ok(None); }',
             ('if pending.retry != retry { return Ok(None); }',)),
            ('hold-private-rewind', 'a claim copies the parked base, and a staged seal keeps it',
             'PendingRestore { working: &working, ..pending }',
             ('PendingRestore { working: &working, base: &working, ..pending }',)),
            ('hold-private-rewind', 'a claim copies the parked base, and a staged seal keeps it',
             'PendingRestore { retry, base: bytes, working: bytes }',
             ('PendingRestore { retry, base: bytes, working: raw }',)),
            ('hold-private-rewind', 'the exposed head is the record of the working head',
             'encode_with_birth(epoch, cut, raw, birth, last_seal)\n            .map_err(read_error).map_err(crate::log_error)?;\n        self.protect_restore(db, &pending, base.version, &working).await.map_err(read_error).map_err(crate::log_error)?;\n        self.write_head(&object, published)',
             ('encode_with_birth(epoch, cut, &expected_raw, birth, last_seal)\n            .map_err(read_error).map_err(crate::log_error)?;\n        self.protect_restore(db, &pending, base.version, &working).await.map_err(read_error).map_err(crate::log_error)?;\n        self.write_head(&object, published)',)),
            ('hold-private-rewind', 'the pending turn and the complete selected head guard exposure',
             'working.head == expected.value, working.annex == expected.annex,',
             ('true, working.annex == expected.annex,', 'working.head == expected.value, true,')),
            ('hold-private-rewind', 'the pending turn and the complete selected head guard exposure',
             'pending.retry, retry, working.version.0, expected.version.0,',
             ('retry, retry, working.version.0, expected.version.0,', 'pending.retry, retry, working.version.0, working.version.0,')),
            ('hold-private-rewind', 'birth admission distinguishes the pending claim and its actual genesis',
             'annex_records::check_park_birth(&current.head, image.cut, cut, &proof).map_err(unreadable)?;', ('',)),
            ('hold-private-rewind', 'the private handle supplies its turn to birth and exposure',
             'self.seal_park(version, next, cut, None, None, Some(birth), None).await', ('self.seal_park(version, next, cut, None, None, None, None).await',)),
            ('hold-private-rewind', 'reopening a private receipt checks the original epochs before root publication',
             'recorded.publication_epoch != scope.successor_epoch || ', ('',)),
            ('hold-private-rewind', 'reopening a private receipt checks the original epochs before root publication',
             '&& bound.predecessor_epoch == scope.predecessor_epoch ', ('',)),
            ('hold-private-rewind', 'reopening a private receipt checks the original epochs before root publication',
             '|| !matches_restore(scope, to, position.0, &bound)', ('',)),
            ('hold-private-rewind', 'a first stamp parks its authenticated birth with the same cut',
             'Some(SealedBirth::from_batch(batch)?)', ('None',)),
            ("restorable-floor", "a commit is shown by the same batch, by linked seals of its segment or by the segment that continues it",
             ".filter(|fresh| fresh.reseals(&self.sealed))", ("",)),
            ("restorable-floor", "a commit is shown by the same batch, by linked seals of its segment or by the segment that continues it",
             "seal.links_onto(&self.end)", ("true",)),
            ("restorable-floor", "a commit is shown by the same batch, by linked seals of its segment or by the segment that continues it",
             "let onto = predecessor_end(&later.genesis) == Some(end);", ("let onto = true;",)),
            ("restorable-floor", "kept votes count only for the batch that the links lead to and after their check",
             "kept.votes.check(&segment, seal, path, log.verifier.as_ref())", ("Some(())",)),
            ("restorable-floor", "kept votes count only for the batch that the links lead to and after their check",
             "if path.len() > limit { return Ok(None); }", ("",)),
            ("restorable-floor", "kept votes count only for the batch that the links lead to and after their check",
             "links.get(..shown_run::links_to_votes(last.0, seal.last.0, &ends)?)",
             ("Some(links)", "links.get(..shown_run::links_to_votes(last.0, last.0, &ends)?)")),
            ("restorable-floor", "a quorum request accepts only checked live or retained votes even after a writer commit",
             "if requirement == CommitRequirement::KeeperQuorum {", ("if requirement == CommitRequirement::KeeperQuorum && sealed.commit < at {",)),
            ("restorable-floor", "a quorum request accepts only checked live or retained votes even after a writer commit",
             "VoteSource::Stored => seat.log.kept_votes(&segment).await.map_err(log_error)?,", ("VoteSource::Stored => None,",)),
            ("restorable-floor", "a quorum request accepts only checked live or retained votes even after a writer commit",
             "let Some(limit) = link_budget(Some(&kept.votes)) else { continue };", ("let limit = 64;",)),
            ("restorable-floor", "a quorum request accepts only checked live or retained votes even after a writer commit",
             "if path.len() > limit { continue; }", ("",)),
            ("restorable-floor", "votes use the original segment and only its required archive prefix",
             "log.segments().seals_after(segment, after, through, limit)",
             ("log.segments().seals_after(segment, after, segment.genesis.last_allowed, limit)",)),
            ("restorable-floor", "votes use the original segment and only its required archive prefix",
             "self.archive_seals(after, through, limit, refused)",
             ("self.archive_seals(after, self.database.require_prefix()?.head, limit, refused)",)),
            ("restorable-floor", "votes use the original segment and only its required archive prefix",
             "if !links_unavailable(&error) { return Err(error); }", ("",)),
            ("restorable-floor", "votes use the original segment and only its required archive prefix",
             "if later.genesis != segment.genesis { return Err(invalid_evidence()); }", ("",)),
            ("restorable-floor", "quorum pages advance only by linked seals and spend one shared budget",
             "Err(error) if links_unavailable(&error) => return Ok(VoteLinks::Unavailable(links, error)),",
             ("Err(error) => return Ok(VoteLinks::Unavailable(links, error)),", "Err(error) => return Err(error),")),
            ("restorable-floor", "quorum pages advance only by linked seals and spend one shared budget",
             "limit.saturating_sub(links.len())", ("limit",)),
            ("restorable-floor", "quorum pages advance only by linked seals and spend one shared budget",
             "let mut end = *links.last().unwrap_or(seal);", ("let mut end = *seal;",)),
            ("restorable-floor", "quorum pages advance only by linked seals and spend one shared budget",
             "self.vote_page(log, segment, end.last, through, remaining)",
             ("self.vote_page(log, segment, seal.last, through, remaining)",)),
            ("restorable-floor", "quorum pages advance only by linked seals and spend one shared budget",
             "!next.links_onto(&end) || next.last > through", ("next.last > through",)),
            ("restorable-floor", "a quorum request accepts only checked live or retained votes even after a writer commit",
             "Ok(CommitEvidence::KeeperQuorum) => Ok(proof),", ("Ok(_) => Ok(proof),",)),
            ("restorable-floor", "a way of births names each child and each source from the signed record",
             "child: u128::from_be_bytes(fork.child().0)", ("child: ask.of",)),
            ("restorable-floor", "a source that no record names is told as unknown",
             "if birth.is_none() && !replaced_regions(&self.database.store, oldest).await?.is_empty() { behind = Behind::Unknown; }", ("",)),
            ("hold-private-rewind", "the word that a restore was given up stands before its keys and is refused only by a receipt",
             "found.is_some_and(|word| !word.starts_with(GIVEN_UP_FORMAT))", ("found.is_some()",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "forks.database.flush_read().register_parked_root(epoch, head, admission, stored).await?;", ("let _ = (admission, stored);",)),
            ('hold-private-rewind', "a stamp's receipt, its pack and its park follow the proved order",
             "let pack = archive.keep(store, range, pack).await?;\n                self.publication.keys.publish().await?;", ("let pack = archive.keep(store, range, pack).await?;",)),
            ('hold-private-rewind', "the recorded time of a head is read only as the proved step says",
             "observed.cut.frame_digest.is_some(), self.unwoken_version()?.is_some(),", ("observed.cut.frame_digest.is_some(), false,",)),
            ('hold-private-rewind', 'the writer opens the private log from the same registered claim',
             'let log = bound.as_ref().unwrap_or(ordinary_log);', ('let log = ordinary_log;',)),
            ('hold-private-rewind', 'the captured base fixes the turn issued for every private read and seal',
             'let input = restore::issue(&pending)', ('let input = Some([0; 56])',)),
            ('hold-private-rewind', 'a selected private turn refuses public maintenance',
             'dead_key_step::head_is_public(self.restore_turn().is_some())', ('dead_key_step::head_is_public(false)',)),
            ('hold-private-rewind', 'the seal uses the selected turn',
             'match self.restore_turn() {', ('match self.view.restore.as_ref() {',)),
            ('hold-private-rewind', 'a database keeps the whole pool view',
             'DatabaseLog {\n            view: self.view.clone(),', ('DatabaseLog {\n            view: public,',)),
            ('hold-private-rewind', 'a pool keeps the whole database view',
             'PoolLog {\n            view: self.view.clone(),', ('PoolLog {\n            view: public,',)),
            ('hold-private-rewind', 'the private turn follows only its database',
             'self.view.restore.as_ref().filter(|turn| turn.db.same_database(&self.db))', ('self.view.restore.as_ref()', 'None')),
            ('hold-private-rewind', 'the head and observation select the same turn',
             'registers.read(&self.db, self.restore_turn()).await', ('registers.read(&self.db, None).await',)),
            ('hold-private-rewind', 'the native read view and the scoped seal use one claimed turn',
             'registers.restore_log(&turn.db, input.clone())', ('registers.restore_log(&turn.db, Bytes::new())',)),
            ('hold-private-rewind', 'G11 only a segment fenced empty at the rewind cancels it; a landed rewind is exposed (\u00a72.10-H.19 G11 step 4)',
             '(named.id.0, named.genesis.base.0), end.0,', ('(segment.0, named.genesis.base.0), end.0,',)),
            ('hold-private-rewind', 'G11 the restore fence keeps the segment and its authenticated quorum end together (§2.10-H.19 G11 step 4)',
             'self.restore_end(segment, restore_fence_refused).await?;', ('self.restore_end(segment, crate::write_error).await?;',)),
            ('hold-private-rewind', 'G11 the restore fence keeps the segment and its authenticated quorum end together (§2.10-H.19 G11 step 4)',
             'if !self.is_empty() { return Err(Refusal::Corrupted); }', ('',)),
            ('hold-private-rewind', "a later act releases another caller's restore only before its segment exists or by the fence of that segment",
             'Working::Open { decided: decided == Some(retry) }',
             ('Working::Open { decided: decided.is_some() }',)),
            ('hold-private-rewind', "a later act releases another caller's restore only before its segment exists or by the fence of that segment",
             'if matches!(stands, end_step::Standing::Withdraw) {',
             ('if true {',)),
            ('hold-private-rewind', "a later act releases another caller's restore only before its segment exists or by the fence of that segment",
             'if fence.settled()? == RestoreEnd::Empty {\n                fence.cancel_empty().await.map_err(crate::log_anomaly)?;',
             ('if true {\n                fence.cancel_empty().await.map_err(crate::log_anomaly)?;',)),
            ('hold-private-rewind', "a restore is judged lost only when no quorum answers its fence and Logkeeper's rule for a lost segment accepts the evidence",
             'GivenUp::by_loss(&certificate, &segment, working.version, self.verifier.as_ref())',
             ('Ok::<(), Refusal>(())',)),
            ('hold-private-rewind', 'a restore that a declared loss gives up is recorded under its own key before its mark is released',
             'lost.release().await?;',
             ('drop(lost);',)),
            ('hold-private-rewind', 'a restore that a declared loss gives up is recorded under its own key before its mark is released',
             'Some(StoredReceipt::GivenUp) => {',
             ('Some(StoredReceipt::GivenUp) if false => {',)),
            ('hold-private-rewind', 'a later act claims the pending restore it read, whoever began it',
             '(pending.retry, restore::untouched(&pending))',
             ('(pending.retry, true)',)),
            ('hold-private-rewind', 'only a restore whose record is committed is finished for another caller, by the order its own record carries',
             'log.end_unrecorded_restore(decided.then_some(retry)).await?',
             ('log.end_unrecorded_restore(Some(retry)).await?',)),
            ('hold-private-rewind', 'an error after the record says that the restore may have been applied',
             'self.expose_landed_restore((ordinary_log, log), &base, landed, prepared).await.map_err(Anomaly::with_prior_use_unknown)',
             ('self.expose_landed_restore((ordinary_log, log), &base, landed, prepared).await',)),
            ('hold-private-rewind', 'a rewind whose receipt is stored is finished from it before any attempt could ask the private segment',
             'word: SavedRestore::word(saved.as_ref()),', ('word: KeyWord::Absent,',)),
            ('hold-private-rewind', 'a finisher checks the kept end, the parked base and the erases of the receipt before it folds the restore',
             'let erases = self.database.erasure_reader.require_reading()?.mark().covers(&recorded.erased);', ('let erases = true;',)),
            ('hold-private-rewind', 'a finisher checks the kept end, the parked base and the erases of the receipt before it folds the restore',
             'log.kept_end(&segment, parked.through, at, &recorded.end)', ('log.kept_end(&segment, claimed, at, &recorded.end)',)),
            ('hold-private-rewind', 'a receipt names the erases that were read before the restore was folded',
             'let erased = self.database.erasure_reader.require_reading()?.mark().clone();', ('let erased = LedgerMark::empty();',)),
            ('hold-private-rewind', "a kept end is a checked fence of the restore's own segment over its one packet",
             'closing::closes(closing, packet, Place { previous: previous.0, at: at.0 })', ('true',)),
            ('hold-private-rewind', "a park on a receipt replaces only the working head it was judged on, by Logkeeper's own plan",
             'db == envelope.db(), input, envelope.register_input().map(|bytes| bytes.as_ref())',
             ('db == envelope.db(), input, Some(input)', 'true, input, envelope.register_input().map(|bytes| bytes.as_ref())')),
            ('hold-private-rewind', "a dropped restore segment without keepers is the one that the head's newest restore names",
             '(last.sealed.genesis.header() == *header).then(|| SegmentRef', ('(true).then(|| SegmentRef',)),
            ('hold-private-rewind', 'a stored restore receipt answers only if the visible head lists the restore or a later one that covers it',
             'RestoreShown::Absent => Ok(false),', ('RestoreShown::Absent => Ok(true),',)),
            ('hold-private-rewind', 'a stored restore receipt answers only if the visible head lists the restore or a later one that covers it',
             'Ok(recorded.shown_by(log, &observed)?.then_some(recorded))', ('Ok(Some(recorded))',)),
            ('hold-private-rewind', 'a retry whose restore was given up is refused, never answered from its receipt',
             '        if !shown {', ('        if false {',)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its hold decision names',
             'admit_restore(self.restored.0.as_u128(), id.0.as_u128(), ground, stand)', ('admit_restore(id.0.as_u128(), id.0.as_u128(), ground, stand)',)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its hold decision names',
             'epoch: identity.writer_epoch, retry_key: &identity.retry_key,', ('epoch: current.r#ref.writer_epoch, retry_key: &identity.retry_key,',)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its hold decision names',
             'began_by: identity.began_by.judged(),', ('began_by: sender.judged(),',)),
            ('hold-private-rewind', 'a restore order is recorded under its own retry key, so another order for the same cut is another restore',
             'serde_json::to_vec(&(key, db, target,', ('serde_json::to_vec(&(db, target,',)),
            ('hold-private-rewind', 'a suspension is read after the restore that may have ended it is finished',
             '            LifecycleRead::Suspension { db } => {\n                self.settle_hidden_restore(db).await?;\n',
             ('            LifecycleRead::Suspension { db } => {\n',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.settle_or_withdraw(db, &tenancy, Some(&identity)).await?;\n        let (version, _, current)', ('let (version, _, current)',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.heads.derive(db, Disposition::Parked).await?,\n                    SealOp::Suspend', ('parked_set,\n                    SealOp::Suspend',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.heads.settle_standing_restore(db).await?;\n        let mut view', ('let mut view',)),
            ('hold-private-rewind', 'a restore records nothing over a parked base whose standing another act changed after the order was judged',
             'if log.control_annex(base).await.map_err(log_anomaly)? != found { return Err(head_moved()); }', ('',)),
            ('hold-private-rewind', 'a due finishes the restore that hides its head before it reads the head',
             '        self.acts.settle_hidden_restore(db).await?;\n', ('', '        let _ = self.acts.settle_hidden_restore(db).await;\n')),
            ('hold-private-rewind', 'a terminal seal ends a pending restore before it reads the head',
             'self.settle_hidden_restore(db).await?;\n        let (version, lsn, current)', ('let (version, lsn, current)',)),
            ('hold-private-rewind', 'a fork ends a pending restore of its parent before the birth',
             'self.settle_hidden_restore(parent).await?;\n            self.fork_kept_by(', ('self.fork_kept_by(',)),
            ('hold-private-rewind', 'a prepared fork ends a pending restore of its parent before it takes the turn of the child',
             'self.settle_hidden_restore(parent).await?;\n            let tenancy = self.residency.tenancy(child);', ('let tenancy = self.residency.tenancy(child);',)),
            ('hold-private-rewind', 'a restore arms its due after it read the head and before it hides it',
             'reporter.arm_restore(options.database, at_micros).await?;', ('', 'let _ = reporter.arm_restore(options.database, at_micros).await;')),
            ('hold-private-rewind', 'the segment under a parked head goes only by its own plan, under the root that the register names',
             'record.extent.end < extent.base', ('false',)),
            ('hold-private-rewind', 'a restore hides only the exact head that it read before it armed its due',
             'registers.write_head(&object, staged).await', ('registers.write_head(&registers.head_object(object.key()).await?, staged).await',)),
            ('hold-private-rewind', 'a due that finds no mark writes the head again before it ends',
             'self.write_head(object, object.bytes().clone()).await.map_err(read_error)?;', ('',)),
            ('hold-private-rewind', 'only a strictly later visible marker short circuits restore publication',
             'head_step::restored_past(shown, last_restore.marker_position().0)', ('true', 'head_step::restored_past(shown, 0)')),
            ('hold-private-rewind', "the evidence of an awake restore is never written under a restore's mark",
             '            if restore::marked(bytes) {\n                return Err(crate::log_error(Refusal::Busy));\n            }\n', ('',)),
            ('hold-private-rewind', 'a restore hides only a parked head, whose writer has sealed its last segment',
             'cold: matches!(base.head, Head::Cold(..)), epoch,', ('cold: true, epoch,',)),
            ('hold-private-rewind', 'a restore hides only a parked head, whose writer has sealed its last segment',
             'head_step::Claim::Moved => return Err(Refusal::HeadMoved { current: Box::new(base.into()) }),', ('head_step::Claim::Moved => {}',)),
            ('hold-private-rewind', 'a restore that stays unfinished for an hour tells an operator with the last error',
             'if waited >= RESTORE_UNFINISHED_AFTER {', ('if waited < RESTORE_UNFINISHED_AFTER {', 'if false {')),
            ('hold-private-rewind', 'the due of a restore ends only after the head is shown and no mark can land',
             'self.log.database(db.0).withdraw_unmarked_restores().await.map_err(log_error)?;', ('',)),
            ('hold-private-rewind', 'the commits are judged again on the parked head that the restore replaces, because the writer committed until its park',
             'covered: admitted.covers(db.0.as_u128(), ends, self.last_commit.0), last', ('covered: true, last',)),
            ('hold-private-rewind', 'the restored head ends the suspension that admitted it, and every finisher derives that from the parked base alone',
             'restored_standing(&self.log, &base.head, base.writer_epoch).await?;', ('None;',)),
            ('hold-private-rewind', 'a suspended parent keeps its undone head only for the restore that its suspension admitted',
             '        if !keeps {', ('        if kept_by.is_none() {',)),
            ('hold-private-rewind', 'a wake settles a pending restore before it reads the head it seals over',
             'self.heads.settle_standing_restore(db).await?;\n                Told::Restored',
             ('Told::Restored',)),
            ('hold-private-rewind', 'a drop settles a pending restore under its turn before it reads the head',
             '                self.settle_or_withdraw(db, tenancy, None).await?;\n                Told::Settled',
             ('                Told::Settled',)),
            ('hold-private-rewind', 'a drop settles a pending restore under its turn before it reads the head',
             '                Ok(None) => return Err(unfinished),\n', ('                Ok(None) => None,\n',)),
            ('hold-private-rewind', 'a drop settles a pending restore under its turn before it reads the head',
             '                        return Err(refused);\n                    }\n                }\n            }\n            Act::Read', ('                        Told::Settled\n                    }\n                }\n            }\n            Act::Read',)),
            # The refusal would not say what ends a database whose key home nobody can repair, or the statement would not count.
            ('hold-private-rewind', 'a drop settles a pending restore under its turn before it reads the head',
             'if let Some(why) = unproven.message {', ('if let Some(why) = None::<String> {',)),
            ('hold-private-rewind', 'a drop settles a pending restore under its turn before it reads the head',
             'let abandoned = record.counters.abandoned;', ('let abandoned = false;', 'let abandoned = true;')),
            ('hold-private-rewind', "a drop settles a pending restore under its turn before it reads the head",
             'let damaged = FailedRead::of(&unfinished).is_final().then(', ('let damaged = true.then(',)),
            ('hold-private-rewind', "a Drop goes on over a restore only with a proven unreadable receipt, the operator's evidence of a lost stamp or the owner's statement",
             'match (under_restore(read, unread.is_none(), damaged.is_some(), gives_up_counters), receipt, lost, unread, damaged) {',
             ('match (under_restore(read, unread.is_none(), damaged.is_some(), true), receipt, lost, unread, damaged) {',)),
            ('hold-private-rewind', "a Drop goes on over a restore only with a proven unreadable receipt, the operator's evidence of a lost stamp or the owner's statement",
             'Hidden::Stamp { lost: lost.is_some() }', ('Hidden::Stamp { lost: true }',)),
            ('hold-private-rewind', "a Drop goes on over a restore only with a proven unreadable receipt, the operator's evidence of a lost stamp or the owner's statement",
             'Err(_) => Hidden::Unread,', ('Err(_) => Hidden::Settles,', 'Err(_) => Hidden::Unreadable,')),
            ('hold-private-rewind', "a Drop goes on over a restore only with a proven unreadable receipt, the operator's evidence of a lost stamp or the owner's statement",
             'return Err(super::seats::counters_unread(db, unread)),', ('return Err(unread),', 'return Ok(None),')),
            ('hold-private-rewind', "a Drop goes on over a restore only with a proven unreadable receipt, the operator's evidence of a lost stamp or the owner's statement",
             '                        self.require_lost_stamp(db, &hidden, evidence).await?;\n', ('',)),
            ('hold-private-rewind', 'a stamp is lost only for the same restore over the same base and under checked evidence',
             'if lost.retry == hidden.retry && lost.base == hidden.base.head => Ok(()),', ('=> Ok(()),',)),
            ('hold-private-rewind', 'a stamp is lost only for the same restore over the same base and under checked evidence',
             '        crate::decide::check_loss_evidence(evidence)?;\n        match self.log(db)', ('        match self.log(db)',)),
            ('hold-private-rewind', 'a receipt is unreadable only when it is absent under a parked private head or its stored bytes fail their checks or their key is destroyed',
             'Ok(Some(bytes)) if !StoredReceipt::knows(&bytes) => StoredWord::OtherFormat,', ('Ok(Some(bytes)) if !StoredReceipt::knows(&bytes) => StoredWord::Damaged,',)),
            ('hold-private-rewind', 'a receipt is unreadable only when it is absent under a parked private head or its stored bytes fail their checks or their key is destroyed',
             'Ok(None) => StoredWord::Absent,', ('Ok(None) => StoredWord::Damaged,',)),
            ('hold-private-rewind', 'a receipt is unreadable only when it is absent under a parked private head or its stored bytes fail their checks or their key is destroyed',
             'Err(error) if [rtdb_blob::error::CORRUPT_UNIT, rtdb_blob::error::UNIT_UNREADABLE].contains(&error.code) =>', ('Err(_) =>',)),
            ('hold-private-rewind', 'a pool move settles a pending restore under its turn before it fences the head',
             'self.heads.settle_standing_restore(db).await?;\n        match self.heads.apply_seal',
             ('match self.heads.apply_seal',)),
            ('hold-private-rewind', 'a declared loss settles a pending restore under the turn before it judges the head',
             'true => crate::decide::restore_given_up(name.as_str(), db),\n                        false => unsettled,',
             ('_ => unsettled,',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_hold_issuer_restore_end_and_gate_void_mutants(self):
        """\u00a72.10-H-f3 (H.19 G7, G8, G10, U7, U9; H.17): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-undone-everywhere', 'G10 an issuer restore requested during a hold turn waits in the FIFO: it heads the hold queue only while no hold instance stands (§2.10-H.19 G10, U13)',
             'let busy = match slot.instances.iter().find(|instance| instance.is_hold()) {',
             ('let busy = match None::<&FenceInstance> {',)),
            ('hold-undone-everywhere', 'G10 an issuer restore requested during a hold turn waits in the FIFO: it heads the hold queue only while no hold instance stands (§2.10-H.19 G10, U13)',
             '.filter(|head| !head.is_restore(issuer))',
             ('.filter(|_| false)',)),
            ('hold-undone-everywhere', "G10 a restore's party is never dropped by age, only by its issuer's own actor (§2.10-H.19 G10, U6)",
             'let HoldParty::Create { eligibility, .. } = &mut head.party else { return false };',
             ('let HoldParty::Create { eligibility, .. } = &mut head.party else { self.hold_queue.remove(0); return true };',)),
            ('hold-undone-everywhere', 'G10 an awake restore at an issuer holds HOLD(lineage) from before its first read to after its last write (§2.10-H.19 G10, U13)',
             "let party = self.database.take_restore_hold_party().await?;\n        let restored = self.restore_under_party(time).await;",
             ("\n        let restored = self.restore_under_party(time).await;",)),
            ('hold-undone-everywhere', "G10 a parked issuer's restore takes HOLD(lineage) as an awake one's does (§2.10-H.19 G10)",
             '        let party = self.database.take_restore_hold_party().await?;\n        let restored = Box::pin(',
             ('        let restored = Box::pin(',)),
            ('hold-undone-everywhere', "G10 the restore's party is taken by the hold queue's CAS, after the descendant gate admits it (§2.10-H.19 G10, H.1.1)",
             '            gate.admits_restore().await?;\n        }\n        let (store, family, issuer)',
             ('        }\n        let (store, family, issuer)',)),
            ('hold-undone-everywhere', 'G10 a restore that waited its bound gives its place up, so it never blocks a hold it does not run beside (§2.10-H.19 G10, U6)',
             '                HoldFence::release_restore_party(store.as_ref(), family, issuer).await?;\n                return Err(hold_fence::restore_hold_busy());',
             ('                return Err(hold_fence::restore_hold_busy());',)),
            ('hold-issuer-handoff', 'U7 End refused while an instance its database issued stands; a loss is exempt, and a quarantined drop leaves the instance to its disposal (§2.10-H.19 U7, HC7)',
             'SealOp::End { expected_version, decision } => {\n                self.seats.require_hold_drained(db).await?;',
             ('SealOp::End { expected_version, decision } => {',)),
            ('hold-issuer-handoff', 'U7 End refused while an instance its database issued stands; a loss is exempt, and a quarantined drop leaves the instance to its disposal (§2.10-H.19 U7, HC7)',
             'SealOp::DeclareLost { expected_version, order, .. } => {\n                Ok(self.seats.declare_lost',
             ('SealOp::DeclareLost { expected_version, order, .. } => {\n'
              '                self.seats.require_hold_drained(db).await?;\n                Ok(self.seats.declare_lost',)),
            ('hold-issuer-handoff', 'U7 hold-draining judges every instance its database issued, hold or publication (§2.10-H.19 U7)',
             '        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0) {',
             ('        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0 && instance.is_hold()) {', '        if false {')),
            ('hold-issuer-handoff', 'G7 one post-create re-scan: the subtree is walked from the registry once, after the instance was added (§2.10-H.19 G7)',
             'let mut pending: Vec<Uuid> = lineage::children(store, issuer).await?.into_iter().collect();',
             ('let mut pending: Vec<Uuid> = instance.subtree.clone();', 'let mut pending: Vec<Uuid> = Vec::new(); loop { let found = lineage::children(store, issuer).await?; if found.is_empty() { break; } pending.extend(found); }')),
            ('hold-issuer-handoff', "G7 a member gates by its own birth ancestry, never by an instance's recorded member set (§2.10-H.19 G7, G2)",
             'slot.instances.iter().filter(|instance| self.ancestors.contains(&instance.identity.issuer)).cloned()',
             ('slot.instances.iter().filter(|instance| instance.subtree.contains(&self.stream)).cloned()',)),
            ('hold-issuer-handoff', 'G8 every renewal reads the mark of every strict ancestor of the birth chain, never issuers learned from slot history (§2.10-H.19 G8, G5)',
             'for ancestor in &self.ancestors {',
             ('for ancestor in &slot.issuers() {',)),
            ('hold-issuer-handoff', "G8 an ancestor absent from a frame's mark read reads as never published, so its closures refuse (§2.10-H.19 G8)",
             'if mask.mark <= mark_read(*index, *ancestor) { continue; }',
             ('if mark_read(*index, *ancestor).is_none() || mask.mark <= mark_read(*index, *ancestor) { continue; }',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for shell, law, original, mutants in (
            ('hold-issuer-handoff', 'G7 births are never refused by an instance: the edge a birth opens reads no fence slot (§2.10-H.19 G7)',
             "lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new(), owner, loss });",
             (("if hold_fence::SlotRecord::default().instances.iter().any(|i| i.phase == hold_fence::FencePhase::Captured) { return Err(unlinked()); }\n"
               "        lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new(), owner, loss });"),)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_hold_h19_completion_mutants(self):
        """\u00a72.10-H-h (H.15.1, H.15.10, H.19 U1, U3, U8, U12, G11): the H.19 shells H-h binds to landed code reject their mutants."""
        for shell, law, original, mutants in (
            ('hold-lease-unknown-tail', 'H.15.1 publishing a lease never waits on the stream: it records the sent extent every released ticket raised (\u00a72.10-H.15.1)',
             'HoldLeaseState::Open { fence_seen: view.gating_gen, sent_through: Lsn(self.sent_through().0) }',
             ('HoldLeaseState::Open { fence_seen: view.gating_gen, sent_through: Lsn(*self.settled.borrow()) }',)),
            # lower sent_through without recovery
            ('hold-lease-unknown-tail', 'H.15.1 the sent extent only rises with released tickets; only recovery republishes it at the recovered end (\u00a72.10-H.15.1, H.19 U1)',
             'self.sent_through.fetch_max(last.0, Ordering::AcqRel);',
             ('self.sent_through.store(last.0, Ordering::Release);',)),
            # recovery re-sends outside the gate
            ('hold-lease-unknown-tail', 'U3 every send, a re-send included, is gate-checked afresh before it is handed to the keeper (\u00a72.10-H.19 U3)',
             'match gate.check(&gated, |index, ancestor| batch.frames.get(index)?.write.family_mask_read.newest(ancestor.into_bytes()), batch.cut.through).await {',
             ('match Ok::<GateCheck, Anomaly>(GateCheck::Exempt) {',)),
            ('hold-lease-unknown-tail', 'U3 a recovered not-landed batch is re-sent as a new gated send: it re-enters the send path, whose every batch is gate-checked (\u00a72.10-H.19 U3)',
             "unclaimed.push_front(batch);",
             ("let _ =batch;",)),
            # recovery only after renew
            ('hold-lease-unknown-tail', "U8 an unknown append's recovery republishes the recovered end on its own, whatever a renewal saw (\u00a72.10-H.19 U8)",
             '            gate.settle_recovered(head).await?;\n',
             ('            if *gate.recovery_due().borrow() { gate.settle_recovered(head).await?; }\n',)),
            # a failed renew admits gated sends on a stale view
            ('hold-gate-store-down', 'H.15.10 a renewal that fails refuses gated sends Busy until one succeeds; no gated send is admitted on a stale view (\u00a72.10-H.15.10)',
             'state.read_at.is_some_and(|read_at| self.monotonic.now() - read_at < self.interval)',
             ('state.read_at.is_some()',)),
            ('hold-gate-store-down', 'H.15.10 a renewal that fails refuses gated sends Busy until one succeeds; no gated send is admitted on a stale view (\u00a72.10-H.15.10)',
             '            self.renew().await.map_err(gate_error)?;',
             ('            if self.renew().await.is_err() { return Ok(GateCheck::Exempt); }',)),
            # coordinator's read only
            # eraser re-sends the rewind
            ('hold-private-rewind', 'G11 the eraser settles a pending private rewind by fencing its working segment and never sends the rewind itself (\u00a72.10-H.19 G11 step 2)',
             'return Ok(SettledStream::PrivateRewind { base });',
             ('log.commit_restore_frame().await?; return Ok(SettledStream::PrivateRewind { base });',)),
            ('hold-private-rewind', 'the log settles the private segment before returning only the parked base',
             'capture_restore(base, through, unchanged, seen).map(Some).ok_or_else(corrupt)',
             ('Ok(Some(working))', 'Ok(Some(base))')),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        # renew waits for settlement under the lock
        self.check_forbidden_replacements('hold-lease-unknown-tail', 'H.15.1 no renewal waits for settlement under the gate lock (\u00a72.10-H.15.1)',
            "        let mut state = self.state.write().await;\n        if self.current(&state) { return Ok(()); }",
            ("        let mut state = self.state.write().await;\n        let _ = self.settled.subscribe().wait_for(|settled| *settled >= self.sent_through()).await;\n        if self.current(&state) { return Ok(()); }",))

    def test_hold_certified_reader_mutants(self):
        """\u00a72.10-H-e (H.3, H.13.2, H.14, H.19 U11, G10, G11 step 3): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-undone-everywhere', "G10 every settled descendant member's undone intervals are captured over its retained history at its settled cut (\u00a72.10-H.19 G10)",
             '\n            self.capture_undone_cuts(member, &head, units, admission, &mut captured).await?;',
             # issuer-only undone capture
             ('            let _ = &reader_log;',)),
            ('hold-private-rewind', "G11 a pending private rewind is captured from its base's registered retained root, never waiting on exposure or the restorer (\u00a72.10-H.19 G11 step 3)",
             'SettledStream::PrivateRewind { base } => self.read_restore_base(log.database(), &base).await,',
             # settle at base's head cut; wait for exposure
             ('SettledStream::PrivateRewind { base } => { let through = base.recorded(); self.read_settled_member(log, family, base, 0, through).await }',
              'SettledStream::PrivateRewind { .. } => Err(hold_fence::fenced()),')),
            ('hold-private-rewind', "G11 a pending private rewind is captured from its base's registered retained root, never waiting on exposure or the restorer (\u00a72.10-H.19 G11 step 3)",
             "RegisteredRetainedRoot::parked(self.store.as_ref(), member, &image).await?;",
             ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_scoped_erase_attempt_mutants(self):
        for shell, law, original, mutants in (
            ('k12-refreeze-after-clear', "E.9 K12 flush requires the member's resolution", 'erasure.resolve_family_erasures().await?;\n        erasure.require_family_resolved()', ('erasure.resolve_family_erasures().await?;\n        Ok(())',)),
            # The separating history: the rewrite is published first, and the resolution after it finds no row.
            ('k12-refreeze-after-clear', "a derived file is published only after the member's resolution, and a job that met one is planned again",
             "                self.writer.database.erasure_work().hold_family_closure().await?;\n                self.writer.database.erasure_work().require_family_resolved()?;\n",
             ("", "                self.writer.database.erasure_work().hold_family_closure().await?;\n",
              "                self.writer.database.erasure_work().require_family_resolved()?;\n")),
            # The separating history: the resolution moves the log, and the record is judged where it does not go.
            ('k12-refreeze-after-clear', "a derived file is published only after the member's resolution, and a job that met one is planned again",
             "Ask::Confirm { .. } => Told::Placed(self.writer.database.flush_read().publication_order()?.1.0),",
             ("Ask::Confirm { at } => Told::Placed(at),",)),
            # The separating history: a merge drops a version under an erase below no mark, and a follower counts its retraction.
            ('k12-refreeze-after-clear', "a derived file is published only after the member's resolution, and a job that met one is planned again",
             "                self.writer.database.erasure_work().finish_owed_erasure().await?;\n",
             ("",)),
            # The separating history: a mask without a resolution proves clean a recovered root that still holds the row.
            ('k12-refreeze-after-clear', "a recorded census compares the captured mark after refreshing every ledger",
             "unreflected_erase(ledgers.newest(*own.as_bytes()), Some(recorded))", ("None",)),
            ('k12-refreeze-after-clear', "a recorded census compares the captured mark after refreshing every ledger",
             "self.unapplied_lineage_masks(mark).map(|pending| !pending.is_empty())", ("Ok(false)",)),
            ('k12-refreeze-after-clear', "a recorded census compares the captured mark after refreshing every ledger",
             "self.erasure_work().refresh_ledgers_now().await?;\n        Ok(refresh.confirms", ("Ok(refresh.confirms",)),
            ('k12-refreeze-after-clear', "a recorded census compares the captured mark after refreshing every ledger",
             "self.erasure_reader.reading().map(|now| now.mark() == mark)", ("Some(true)",)),
            ('k12-refreeze-after-clear', "an inherited mask is recorded only for family erases that the same capture shows resolved",
             "        self.erasure_work().hold_family_closure().await?;\n        let reading = self.erasure_reader.reading();",
             ("        let reading = self.erasure_reader.reading();",)),
            ('k12-refreeze-after-clear', "an inherited mask is recorded only for family erases that the same capture shows resolved",
             "read.mark(), read.erasures().has_unresolved()",
             ("read.mark(), false", "read.mark(), self.erasure_reader.require_reading()?.erasures().has_unresolved()")),
            ('k12-refreeze-after-clear', "a fork takes the models that miss an ancestor's erase, and writes their ledger entry, before it records the mask",
             "        let changed = self.erase_models_under(&erases).await;\n        let Some(erases) = step::after_models(erases, changed)? else { return Ok(true) };\n",
             ("", "        self.erase_models_under(&erases).await?;\n", "        let changed = Ok(false);\n")),
            ('k12-refreeze-after-clear', "model erasure records the earliest deadline of every inherited suffix",
             "inherited_positions(issuer, head.reflected_erase_prefix(database), through)? {",
             ("inherited_positions(issuer, Some(through), through)? {",)),
            ('k12-refreeze-after-clear', "model erasure records the earliest deadline of every inherited suffix",
             "step::first_deadline(erase_by.map(|first: Timestamp| first.0), entry.erase_by.0)",
             ("entry.erase_by.0", "step::first_deadline(None, entry.erase_by.0)")),
            # The separating history: the recovered root redacts the row, and the resolution after it names nothing.
            ('k12-refreeze-after-clear', "a root cut without a writer keeps what the pending resolution must name",
             "        let masks = applied.snapshot().lineage_erasures().before_resolution(rtdb_typed::seek::is_units);\n        let applied = applied.with_lineage_erasures(Arc::new(masks));\n",
             ("", "        let masks = applied.snapshot().lineage_erasures().lasting().into_owned();\n        let applied = applied.with_lineage_erasures(Arc::new(masks));\n")),
            ('k12-refreeze-after-clear', "a root cut before the resolution leaves the pending units open and applies every other mask",
             "self.for_family_resolution_reads(posts_units).lasting().into_owned()",
             ("self.lasting().into_owned()", "self.for_family_resolution_reads(posts_units)", "Self::default()")),
            ('k12-refreeze-after-clear', "E.9 a pending lineage mask does not substitute for the member's closure",
             "self.closed.contains_key(unit) && !all_lacking(&self.resolved, &self.family).into_iter().any(|(_, units)| units.contains(unit))",
             ("self.closed.contains_key(unit)", "self.closes_in_memory(unit)",),),
            ('cross-fold', 'the decoder of a carried payload refuses an invalid one with share-invalid', 'Anomaly::from_code(crate::errors::CARRIED_INVALID, "A carried payload must be one resolved transaction")', ('Anomaly::from_code(crate::errors::ENTRY_METADATA, "A carried payload must be one resolved transaction")',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_serialized_writer_mutants(self):
        window = "a fresh retry must be above the effective floor and within the smaller window"
        stage = "stage_decided takes only a decided append and marks its key as deciding at its position"
        for law, original, mutant in (
            (window, "DEFAULT_MAX_RETRY_WINDOW.min(history_window)", "DEFAULT_MAX_RETRY_WINDOW"),
            (window, "key, witnessed_lower, folded, DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),",
             "key, witnessed_lower, None, DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),"),
            (window, "DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),",
             "DEFAULT_MAX_RETRY_WINDOW.as_micros(), u128::MAX,"),
            (window, "RetryWindow::Expired(not_after) => Err(SubmitRefusal::KeyExpired { not_after }),",
             "RetryWindow::Expired(_) => Ok(()),"),
            (window, "RetryWindow::TooLong(not_after) => Err(SubmitRefusal::KeyWindowTooLong { not_after, max_window }),",
             "RetryWindow::TooLong(_) => Ok(()),"),
            (stage, "!Arc::ptr_eq(&predecessor, self.predecessor_meta())", "false"),
            (stage, "generation != self.generation() || !Arc::ptr_eq", "!Arc::ptr_eq"),
            (stage, "order::stage(&mut self.in_flight, pending)", "Ok(&pending)"),
            (stage, "order::Refused::Occupied => pending_error(),", "order::Refused::Occupied => invalid_record(),"),
            ("a pending key and a lookup that stopped leave the outcome of the write unknown",
             "is waiting for a terminal record\",\n    ).with_prior_use_unknown()", "is waiting for a terminal record\",\n    )"),
            ("a pending key and a lookup that stopped leave the outcome of the write unknown",
             "if looked_up || error.effect()", "if true || error.effect()"),
            ("pending identity includes the receipt namespace and key",
             "writer.pipeline.is_deciding(&TxKey { namespace, key: key.clone() })",
             "writer.pipeline.is_deciding(&TxKey { namespace: None, key: key.clone() })"),
            ("pending identity includes the receipt namespace and key",
             "state.tx_status(set, key, *namespace)", "state.tx_status(set, key, None)"),
            ("pending identity includes the receipt namespace and key",
             "deciding, state, &namespace,", "false, state, &namespace,"),
            (stage, "pending.write().predecessor() != self.tx_basis()", "false"),
            ("pending position and staged ownership come from the same timed cut",
             "tx.receipt(), tx.receipt_namespace())", "tx.receipt(), None)"),
            ("pending position and staged ownership come from the same timed cut",
             "(write.predecessor(), write.tx_key(),", "(None, write.tx_key(),"),
            (stage, "\n            || !pending.owns_original(InFlight::opening)", ""),
            ("missing decision reads take precedence over any provisional append",
             "let misses = reads.misses();\n    if !misses.is_empty() || matches!(&result,",
             "let misses = reads.misses();\n    if matches!(&result,"),
            ("the stored sample is distinct from the assigned receipt instant",
             "admitted_at: Some(tx.admitted_at.0)", "admitted_at: Some(tx.receipt.system_time.0)"),
            ("follower application uses exactly the checked record effects",
             "effects: tx.effects,", "effects: Vec::new(),"),
            ("follower application uses exactly the checked record effects",
             "taints(&meta, tx, &tx.effects, write, position,", "taints(&meta, tx, &[], write, position,"),
            ("catalog failure precedes head and notice installation",
             "let head = super::publication::apply_effects(head, taints,",
             "self.head = Held::opened(head.clone()); let head = super::publication::apply_effects(head, taints,"),
            ("adoption binds staged transaction keys to the receipt cut",
             "!db_writer::matches_staged_cut(cut, tx.receipt.timed_cut(), write.tx_key())?", "false"),
            ("adoption binds staged transaction keys to the receipt cut",
             "meta.head() != cut || !db_writer::matches_staged_cut(cut, tx.receipt.timed_cut(), write.tx_key())?", "false"),
            ("staged adoption checks the ordered group before installing its writes",
             "receipts.push(tx.receipt.clone());", "receipts.extend([tx.receipt.clone(), tx.receipt.clone()]);"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (mutant,))

    def test_native_retry_cutoff_mutants(self):
        self.check_rejected_replacements(
            "window-pending", "Native decodes the typed retry key independently of the transaction window",
            "Timestamp(bounded.horizon_micros)", ("Timestamp(0)",),
        )
        for law, original, mutant in (
            ("the retry fingerprint uses the explicit digest or the canonical request",
             "Some(intent) => crate::model::bind_client_admission_fingerprint(intent, self.client_admission_digest()),", "Some(intent) => intent,"),
            ("the selected window enters the canonical transaction bytes",
             "window: window(&request.window),", "window: window(&Window::default()),"),
            ("ordered retries compare the retained body before key admission",
             "request.retry_fingerprint(&request.canonical_request()?)", "stored.fingerprint"),
            ("retained and joined retries compare their own canonical fingerprints",
             "if !stored.compare(request.retry_fingerprint(&request.canonical_request()?)) {",
             "if false {"),
            ("joined retries consult the durable receipt at their own anchor",
             "view.retry_receipt(&retry.request, scope, None).await.map_err(Anomaly::with_prior_use_unknown)?", "view.retry_receipt(&work.request, scope, None).await.map_err(Anomaly::with_prior_use_unknown)?"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (mutant,))

    def test_host_maintenance_authority_mutants(self):
        for law, original, mutant in (
            ("maintenance is exact to the nominated database and request",
             "self.database == writer.database_id()", "true"),
            ("maintenance is exact to the nominated database and request",
             "std::ptr::eq(&self.request, request)", "true"),
            ("maintenance is exact to the nominated database and request",
             "nominate(LogId::of(DatabaseId(database)).bytes())", "nominate([0; 32])"),
            ("maintenance is exact to the nominated database and request",
             "GuardedWrite::adapter_admitted(SWEEP_PRINCIPAL, submit,", "GuardedWrite::adapter_admitted([0; 32], submit,"),
            ("the host consumes the permit on its nominated write",
             "MaintenancePermit::mint(self.database_id(), epoch.0,", "MaintenancePermit::mint(self.database_id(), 0,"),
            ("the host consumes the permit on its nominated write",
             "Submit::expire_index_stage(log, nomination, attempt)", "Submit::expire_index_stage(log, nomination, [0; 32])"),
            ("the permit checks the current writer epoch and append authority",
             "!plan_step::epoch_matches(writer.authority()?.epoch.0, self.epoch)", "false"),
            ("the host consumes the permit on its nominated write",
             "async fn execute(self, writer: &mut WriterCore)", "async fn execute(&self, writer: &mut WriterCore)"),
            ("the public command rejects expiry in either branch",
             "submit.names_index_expiry().is_some()", "false"),
            ("the public command rejects expiry in either branch",
             "submit.names_bound_reclaim().is_some()", "false"),
            ("the public command rejects expiry in either branch",
             "submit.names_bound_seed().is_some()", "false"),
            # The keys before this law: digests of the page that never ended.
            ("the retry key of a page is drawn, bounded by the keeper's time and says nothing of the page",
             "maintenance_key(Timestamp(lower.0), history, nonce)", "maintenance_key(Timestamp(i64::MAX), history, nonce)"),
            ("maintenance identities expire within history and at most one minute after the lower bound",
             "RetryIdentity::bounded(Timestamp(lower.0.saturating_add(span)), nonce)", "RetryIdentity::perpetual(nonce)"),
            ("maintenance identities expire within history and at most one minute after the lower bound",
             "history.min(std::time::Duration::from_secs(60))", "history"),
            ("the retry key of a page is drawn, bounded by the keeper's time and says nothing of the page",
             "        self.buffers.object_store().keys().entropy().fill_bytes(&mut nonce).map_err(rtdb_effects::entropy_failed)?;\n", ""),
            ("every page of rows is ordered under such a key",
             "Submit::sweep(log, key, entries)", "Submit::sweep(log, RetryIdentity::perpetual(entries[0].key.as_slice()).unwrap(), entries)"),
            ("checking a maintenance permit or rejecting a public command precedes lookup",
             ("permit.check(self, request)?;\n"
              "                self.settled_prefix()?;"), "self.settled_prefix()?;"),
            ("the fresh order rechecks the maintenance permit",
             "TransactionOrder::Maintenance(permit) => return permit.check(self, request),", "TransactionOrder::Maintenance(_) => return Ok(()),"),
            ("Cell nominates expiry through its held seat's maintenance port",
             "seat.writer().expire_index_stage(expiry.clone()).await?", "seat.handle().adapter_submit_raw(expiry.clone()).await?"),
        ):
            self.check_rejected_replacements("host-maintenance-authority", law, original, (mutant,))

    def test_scoped_progress_mutants(self):
        for law, original, mutant in (
            ("Data refuses the raw read response before routing or opening",
             "        if admitted.principal().reader_scope(&request.get_ref().database) != ReaderScope::Unrestricted {\n            return Err(unsupported_status(rtdb_auth::ROW_VISIBILITY, \"Typed reads require unrestricted row visibility\"));",
             "        if false {\n            return Err(unsupported_status(rtdb_auth::ROW_VISIBILITY, \"Typed reads require unrestricted row visibility\"));"),
            ("Native admits scoped rows before it opens any progress-bearing query",
             "if !disclose_progress && (request.track",
             "if disclose_progress && (request.track"),
            ("Native suppresses the basis and system time for a scoped query",
             "basis: disclose_progress.then(|| page.basis.into()),",
             "basis: Some(page.basis.into()),"),
            ("Native suppresses the basis and system time for a scoped query",
             "system_time_micros: if disclose_progress { cut.0 } else { 0 },",
             "system_time_micros: cut.0,"),
            ("session progress refuses before evaluating raw inputs or opening a catalog",
             "ControlStatement::Show { name } => ProgressAsked::Shows(shown(name)),",
             "ControlStatement::Show { name } => ProgressAsked::Shows(Shown::Other),"),
            ("session progress refuses before evaluating raw inputs or opening a catalog",
             "        self.admit_control(statement, arguments, options)?;\n        let allocation = self.admit_control_arguments(arguments)?;\n",
             "        let allocation = self.admit_control_arguments(arguments)?;\n        self.admit_control(statement, arguments, options)?;\n"),
            ("each name that SHOW answers from the progress of a database is read as such",
             '        "latest_completed_txs" => Shown::LatestCompleted,\n', ""),
            ("portable session state protects the private progress floor",
             "read_floor: if self.service.require_progress_authority().is_ok() {",
             "read_floor: if true {"),
        ):
            self.check_rejected_replacements("scoped-progress", law, original, (mutant,))

        self.check_forbidden_replacements(
            "host-maintenance-authority", "a maintenance permit has no external constructor",
            "fn mint(database:", ("pub fn mint(database:", "pub(crate) fn mint(database:"),
        )

    def test_live_reservation_limits_come_from_control_for_each_fresh_grant(self):
        shell = "reservation-order"
        for law, original, replacement in (
            ("a birth record's ordering provision cannot be replaced under its current tag (P11)",
             "self.name_bindings().create(&key, &record).await", "self.name_bindings().cas(&key, None, &record).await"),
            ("a birth record's register family admits no replacement (P11)",
             "WriteDiscipline::CreateThenDelete, \"name-binding\"", "WriteDiscipline::CasThenDelete, \"name-binding\""),
            ("the hosted opener receives the control records as its reservation policy reader",
             "reservation_policy: rtdb_writer::ReservationPolicy::Controlled(Arc::new(registers.control_records())),", "reservation_policy: rtdb_writer::ReservationPolicy::Fixed(None),"),
            ("opening a hosted writer binds the control reader instead of a fixed reservation policy",
             "reservation_policy: self.ports.reservation_policy.clone(),", "reservation_policy: ReservationPolicy::Fixed(None),"),
            ("a fresh single-log grant reads its own database policy after deciding replay",
             "let limits = self.reservation_limits().await?", "let limits = None"),
            ("the database policy is read from its own cell's Control record, by the single-log writer and by Home alike (SHARD-v2 R40)",
             "db: rtdb_store::register::Db(self.options.database),", "db: rtdb_store::register::Db(uuid::Uuid::nil()),"),
            ("the database policy is read from its own cell's Control record, by the single-log writer and by Home alike (SHARD-v2 R40)",
             "reader.read(cell, self.db).await", "Ok(None)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(shell, "the pool cell service never routes the reservation limit edit",
            "cell_paths::GRANT_ROOTS => CellCall::GrantRoots,",
            ("cell_paths::GRANT_ROOTS | cell_paths::SET_RESERVATION_LIMITS => CellCall::GrantRoots,",))

    def test_placed_append_requires_verified_origin_and_current_authority(self):
        law = "the placed append updates the witness at the acknowledged end and checks that end"
        for original in ("verified.end().0, at.0, expected.0)", "&& verified.db() == &origin.log.db",
                         "&& verified.header() == &origin.sent_stand.segment.genesis.header()"):
            self.check_rejected_replacements("append-witness", law, original, ("",))
        self.check_rejected_replacements(
            "append-witness", law, "PacketsHeldNow::checked(self.database_id(), self.epoch, last.end())",
            ("PacketsHeldNow::checked(self.database_id(), self.epoch, self.tail())",))
        stages = "the publication stages take each input from the sending seat and the install"
        for original, replacement in (
            ("seat.require_settlement(&packets)", "Ok::<(), ()>(())"),
            ("publish_order::owned(&group, held).ok_or_else(no_writer)?", "publish_order::owned(&other, held).ok_or_else(no_writer)?"),
            ("database.require_live_seat()?;", ""),
            ("self.database.seat.phase.writer().map(|writer| writer.writer_epoch.epoch)", "Some(group.epoch())"),
        ):
            self.check_rejected_replacements("append-witness", stages, original, (replacement,))
        self.check_rejected_replacements(
            "seat-roll", "only a quorum-acknowledged nonempty append publishes its send time",
            "appended.verify(&sent_segment, &bound, verifier.as_ref())",
            ("{ witnessed.committed(at, end); appended.verify(&sent_segment, &bound, verifier.as_ref()) }",
             "{ log.observe_clock_bounds(bounds); appended.verify(&sent_segment, &bound, verifier.as_ref()) }"),
        )

    def test_unit_binding_retirement_mutants(self):
        shell = "unit-binding-retirement"
        self.check_forbidden_replacements(shell, "AD1 no undated binding encoder or decoder",
            "        (form == Self::V2).then_some(Self {",
            ('        if form == *b"RTDBIND1" { return Self::new_dated(cell, 0, [0; 10]); }\n'
             "        (form == Self::V2).then_some(Self {",))
        for law, original, mutant in (
            ("AD1 an undated binding is refused on every wire intent",
             "BoundUnit::from_bytes(&binding.proposed_unit).ok_or_else(invalid)?",
             "BoundUnit::new_dated(0, 0, [0; 10]).ok_or_else(invalid)?"),
            ("AD1 the bound-unit parser recognizes the dated tag",
             'const V2: [u8; 8] = *b"RTDBIND2";', 'const V2: [u8; 8] = *b"RTDBIND3";'),
            ("AD1 binary and human-readable bindings require a mint",
             "#[serde(deny_unknown_fields)]\nstruct UnitFields", "struct UnitFields"),
            ("AD1 the proposal horizon is computed from commit time and both policy extrema",
             "verdict::is_after(self.horizon_micros, unit.mint_micros())", "true"),
            ("AD1 mint admission reads the keeper lower bound independently of the horizon",
             "self.witnessed_lower.is_some_and(|lower|", "self.horizon_micros.is_some_and(|lower|"),
            ("AD1 embedded decisions carry the witnessed lower bound and ordered proposal horizon",
             "self.binding_proposal_window.map(|(window, skew)| (time, window, skew)),", "None,"),
            ("AD1 hosted creation carries its own witness even with retirement disabled",
             "BindingTime::new(witnessed_lower,", "BindingTime::new(None,"),
            ("AD1 both recorded attachment routes decode a dated unit before accepting the witness",
             "attach.unit.as_deref().and_then(BoundUnit::from_bytes)", "BoundUnit::new_dated(0, 0, [0; 10])"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "BoundUnit::from_bytes(&live.unit)", "Some(binding.intent.unit())"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "read_live_point(unit, live.issued)", "read_live_point(unit, Some(0))"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "unit.same(binding.intent.unit())", "true"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "DatabaseId::from_slice(&mark.issuer), mark.through", "DatabaseId::from_slice(&mark.issuer), Some(0)"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "probe_results(reply.bindings, bindings.len())", "Some(reply.bindings)"),
            ("AD1 descendant Live requires the exact dated binding unit",
             "descendant_step::new_issuer(basis.insert(issuer, Version(through)))", "true"),
            ("AD1 a stale proposal refuses before the carrier reads binding state",
             "&& !binding_time.admits_proposal(unit)", "&& false"),
            ("AD1 ordered binding disclosure requires every selected write label",
             ".any(|binding| !judged.writes_label(Some(&binding.place)))", ".any(|_| false)"),
            ("AD1 every ordered creation runs the mint admission check",
             "attached, binding_time.admits_create(unit))", "attached, true)"),
            ("AD1 existing retirement heads activate the horizon when configuration is absent",
             "windows = Some(windows.map_or(frontier.windows, |current| current.join(frontier.windows)));",
             "windows = windows.map(|current| current.join(frontier.windows));"),
            ("AD1 a disposing or disposed descendant cannot admit an adoption",
             "disposition.is_disposed(descendant.uuid()).await? || disposition.disposal_settled(descendant.uuid()).await?.is_some()",
             "disposition.is_disposed(descendant.uuid()).await?"),
            ("AD1 the retirement head commits the minimum window and maximum skew with its frontier",
             "w_floor: self.w_floor.min(other.w_floor)", "w_floor: self.w_floor.max(other.w_floor)"),
            ("AD1 the retirement head commits the minimum window and maximum skew with its frontier",
             "skew_ceil: self.skew_ceil.max(other.skew_ceil)", "skew_ceil: self.skew_ceil.min(other.skew_ceil)"),
            ("AD1 the lineage manifest stores the upper keeper witness for fork and loss births",
             "witnessed.map(|witness| witness.upper())", "witnessed.map(|witness| witness.lower())"),
            ("AD1 the birth route requires the witnessed date and all projected frontiers",
             "birth.t_birth_hi.is_some_and(|upper| unit.minted_after(upper))",
             "birth.t_birth_hi.is_some()"),
            ("AD1 the birth route requires the witnessed date and all projected frontiers",
             "&& covers_frontiers(&birth.basis)", "&& true"),
            ("AD1 the fallback judges the recorded answer to this very binding by the proved rule",
             "born, birth.through, self.probes.get(binding)", "born, Version(0), self.probes.get(binding)"),
            ("AD1 the fallback judges the recorded answer to this very binding by the proved rule",
             "self.probes.get(binding), covers_frontiers)?", "self.probes.get(binding), |_| true)?"),
            ("AD2 a probe requires the correct member and a bounded delivery",
             "if !step::member_served(&database.database_id(), &member.0) { return Err(protected()); }", ""),
            ("AD2 a probe requires the correct member and a bounded delivery",
             "if !grant.is_bounded() { return Err(relay_read_deadline()); }", ""),
            ("AD2 a probe re-admits the member audience and write label before reading",
             "self.authorized_member(routing, member, authority, origin).await?",
             "routing.family_member_target(member, origin).await.map_err(member_error)?"),
            ("AD2 a probe re-admits the member audience and write label before reading",
             "WriteLabels::Only(labels.write.clone())", "WriteLabels::All"),
            ("AD2 a probe re-admits the member audience and write label before reading",
             "!visibility.admits_write_label(&binding.place)", "false"),
            ("AD2 a probe re-admits the member audience and write label before reading",
             "u128::from_be_bytes(member.0),", "0,"),
            ("AD2 a probe uses the authenticated label before opening the binding point",
             "visibility.admits_write_label(&binding.place)", "true"),
            ("AD2 a probe uses the authenticated label before opening the binding point",
             "u128::from_be_bytes(head.cut().basis.database_id())", "0"),
            ("AD2 a probe uses the authenticated label before opening the binding point",
             "binding.intent.descendant().map(|id| u128::from_be_bytes(id.0))", "Some(member)"),
            ("AD2 binding closure reads the stored unit and forwards failures before considering vacancy",
             "predecessor_step::binding_status(erased_unit(view, &unit.bytes()))", "predecessor_step::binding_status(Ok(false))"),
            ("AD2 binding closure reads the stored unit and forwards failures before considering vacancy",
             "BindingState::Live(unit), BindingState::Vacant", "BindingState::Vacant, BindingState::Live(unit)"),
            ("AD2 binding closure reads the stored unit and forwards failures before considering vacancy",
             "BindingState::Live(_) => Err(crate::errors::binding_replan())", "BindingState::Live(_) => Ok(())"),
            ("AD2 an absent table answers every point negatively and a present table reads each declared cell",
             "view.meta().table(&table).is_some(), bindings.len()", "false, bindings.len()"),
            ("AD2 an absent table answers every point negatively and a present table reads each declared cell",
             "DescendantBindingProbe::NotLive; count", "DescendantBindingProbe::NotLive; 0"),
            ("AD2 an absent table answers every point negatively and a present table reads each declared cell",
             "declared_cell(head, &table, &key)", "declared_cell(head, &table, &[])"),
            ("AD2 a probe error leaves adoption evidence untouched",
             "let results = reader.probe(descendant, bindings).await.map_err(|error| match error.kind.effect() {\n"
             "            OutcomeEffect::NotApplied => error,\n"
             "            OutcomeEffect::MayHaveApplied => Anomaly::from_code(\n"
             '                crate::errors::INCOMPLETE, "The descendant probe failed before proving every requested binding",\n'
             "            ),\n"
             "        })?;",
             "let results = reader.probe(descendant, bindings).await.unwrap_or_else(|_| vec![DescendantBindingProbe::NotLive; bindings.len()]);"),
            ("AD2 missing, incomplete and freezing descendant probes refuse before recording evidence",
             "let reader = self.reader.as_ref().ok_or(rtdb_value::labels::ProtectedRowUnreadable)?;",
             "let Some(reader) = self.reader.as_ref() else { return Ok(ProbeProgress::Retry); };"),
            ("AD2 a descendant transport failure ends the only member probe attempt",
             "release_probe(live, page.reply)", "release_probe(Some(true), page.reply)"),
            ("AD2 a descendant transport failure ends the only member probe attempt",
             "let page = self.service.read_descendant_probe(request, RequestOrigin::default(), None, cancellation).await.map_err(anomaly)?;",
             "let page = match self.service.read_descendant_probe(request.clone(), RequestOrigin::default(), None, cancellation).await {\n"
             "            Err(_) => self.service.read_descendant_probe(request, RequestOrigin::default(), None, cancellation).await,\n"
             "            ok => ok,\n"
             "        }.map_err(anomaly)?;"),
            ("AD2 Submit propagates a failed probe without retrying the decision",
             "&& let ProbeProgress::Retry = Box::pin(probes.after_refusal(receipt)).await?",
             "&& let ProbeProgress::Retry = Box::pin(probes.after_refusal(receipt)).await.unwrap_or(ProbeProgress::Retry)"),
            ("AD2 Publish propagates a failed probe without retrying the decision",
             "match probes.after_refusal(&receipt).await? {",
             "match probes.after_refusal(&receipt).await.unwrap_or(ProbeProgress::Retry) {"),
            ("AD1 carrier replay requires the exact recorded adoption premise",
             "&& !held.contains(&(carrier, point, unit, from))", "&& false"),
            ("AD1 a probe replan keeps its reservation",
             "rtdb_typed::submit::Refusal::DescendantBindingUnread { .. },",
             "rtdb_typed::submit::Refusal::BindingProbeRetired,"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_witnessed_write_is_assigned_after_its_speculative_predecessor_at_its_next_position(self):
        shell = "witnessed-assignment"
        one = (
            "            grant.frame().with_witnessed_lower(witnessed.lower()).with_witnessed_upper(witnessed.upper())\n"
            "                .with_census_moment(census_moment), now,\n"
            "            write_ctx.with_counter_epoch(writer_epoch.epoch));"
        )
        group = "let frame = grant.frame().with_witnessed_lower(member_clock.now).with_census_moment(census_moment);"
        for law, original, replacement in (
            ("an erase is stamped only at its keeper-witnessed ceiling, by Logkeeper's origin",
             "opening::agrees(time.0, ceiling.0, stamp.time(), stamp.ceiling())", "true"),
            ("an erase is stamped only at its keeper-witnessed ceiling, by Logkeeper's origin",
             "opening::opening_wait(Some(time.0), ceiling.0)", "opening::opening_wait(Some(ceiling.0), time.0)"),
            ("a witnessed time is the verified automatic assignment over the witnessed upper bound and the predecessor",
             "let time = GrantedTime { predecessor: previous,", "let time = GrantedTime { predecessor: None,"),
            ("the predecessor is the newest staged decision while any is staged",
             "self.in_flight.last_decided(self.durable.cut())", "self.durable.cut()"),
            ("a witnessed time steps past the pipeline's predecessor",
             "self.durable.head().meta.grant_predecessor(self.predecessor().predecessor_time(), self.erasures.latest_inherited())",
             "self.durable.head().meta.grant_predecessor(self.durable.head().cut().predecessor_time(), self.erasures.latest_inherited())"),
            ("a witnessed grant proposes the writer's next log position in the active stream with the witnessed time",
             "let first = stream.version(self.next)?;\n        self.sequencer.grant(",
             "let first = stream.version(self.acknowledged)?;\n        self.sequencer.grant("),
            ("a witnessed grant proposes the writer's next log position in the active stream with the witnessed time",
             "self.sequencer.grant(first, self.pipeline.grant_predecessor_time(), floor, window)",
             "self.sequencer.grant(first, None, floor, window)"),
            ("a decision takes its grant only at the granted position, aligned with the next log position",
             "if position != grant.version {", "if false {"),
            ("every seated write is witnessed by the keepers",
             "writer.keeper_time.witness().await.map(Some)", "Ok(None)"),
            ("a single witnessed write decides at its witnessed grant's frame",
             one, one.replace("grant.frame()", "Frame::at(grant.version)")),
            ("a single witnessed write decides at its witnessed grant's frame",
             one, one.replace(".with_witnessed_lower(witnessed.lower())", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "DecisionContext::for_write(frame, member_clock.now, write.with_answer_replays",
             "DecisionContext::for_write(frame, census_moment, write.with_answer_replays"),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace("grant.frame()", "Frame::at(grant.version)")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace(".with_census_moment(census_moment)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace(".with_witnessed_lower(member_clock.now)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "                    checked.as_ref(),\n                    &kernel,", "                    None,\n                    &kernel,"),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "let kernel = enrich_group_request(self.database, request).await?;",
             "let kernel = None;"),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "let planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read.clone())?;",
             "let planned = stage_ordered(writer, decision, other_grant, writer_epoch, stream, family_mask_read.clone())?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_write_before_its_window_is_pending_without_a_position_or_a_receipt(self):
        shell = "window-pending"
        one = "a single write answers its durable receipt first, judges not_before on its witness's lower bound and is granted that witness's time"
        group = "a grouped write answers its durable receipt first, judges not_before on its witness's lower bound and is granted that witness's time"
        decide = "decide_request reads the receipt ledger before the window and judges the window on its witnessed lower bound before any position"
        stored = "    let stored = view.receipt_at(request.anchor, receipt_namespace, &request.key)?;"
        one_now = "        let witnessed = witnessed.ok_or_else(no_writer)?;\n        let now = witnessed.lower();\n"
        one_grant = "        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?;\n        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;"
        one_retry = "        if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n            return Ok(Planned::Answer(Unsent::Current(receipt)));\n        }\n"
        group_retry = "                if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n                    return Ok(Some(Planned::Answer(Unsent::Current(receipt))));\n                }\n"
        for law, original, replacement in (
            ("the window opens only once the witnessed lower bound reaches not_before, and retry_after is the remaining gap",
             ".map(Duration::from_micros)", ".map(Duration::from_millis)"),
            ("the window opens only once the witnessed lower bound reaches not_before, and retry_after is the remaining gap",
             "not_before.map(|at| at.0), witnessed_lo.0)", "not_before.map(|at| at.0), 0)"),
            ("window-pending is a non-terminal Busy reply carrying retry_after",
             'Anomaly::from_code(crate::errors::WINDOW_PENDING,', 'Anomaly::from_code(crate::errors::WINDOW_EXPIRED,'),
            (decide, "crate::time_window::check_not_before(not_before, now)", "crate::time_window::check_not_before(not_before, time.unwrap_or(now))"),
            (decide, "let receipt_namespace = authority.filter(|_| request.adapter.is_none()).map(|authority| authority.receipt_namespace);",
             "let receipt_namespace = None;"),
            (decide, stored,
             "    if let Some(retry_after) = crate::time_window::check_not_before(request.window.not_before, now) {\n"
             "        return Ok(Decision::NotYet { retry_after });\n    }\n" + stored),
            ("a kernel decision stages only a Decided dispatch, and a window-pending answer returns before staging",
             "Dispatched::NotYet { retry_after } => return Ok(SpeculationDecision::NotYet { retry_after }),",
             "Dispatched::NotYet { retry_after } => { self.deciding.insert(identity.clone()); return Ok(SpeculationDecision::NotYet { retry_after }) }"),
            ("only a candidate from the Append arm checks and takes its grant",
             "SpeculationDecision::NotYet { retry_after } => return Err(rtdb_tx::time_window::window_pending(retry_after)),\n        SpeculationDecision::NeedReads",
             "SpeculationDecision::NotYet { retry_after } => { writer.take_grant(grant, writer.next); return Err(rtdb_tx::time_window::window_pending(retry_after)) },\n        SpeculationDecision::NeedReads"),
            ("every write is witnessed by the keepers",
             "writer.keeper_time.witness().await.map(Some)",
             "Ok(None)"),
            (one, one_now, one_now.replace("witnessed.lower()", "(self.database.clock)()")),
            (one, one_now, one_now.replace("witnessed.lower()", "witnessed.upper()")),
            (one, one_grant, one_grant.replace("writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?",
                                               "writer.grant_at_floor(stream, now, rtdb_tx::time_window::TimeWindow::of(request))?")),
            ("a retry receipt is read from the durable ledger",
             "&& prepared.durable.cut() == state.cut()", "&& true"),
            ("a retry receipt is read from the durable ledger",
             "&& writer.pipeline.generation() == prepared.mark.generation", "&& true"),
            ("a retry receipt is read from the durable ledger",
             "&& std::ptr::eq(state, writer.pipeline.durable())", "&& true"),
            ("a retry receipt is read from the durable ledger",
             "state.retry_receipt(&prepared.durable, request, namespace).map_err(lookup_error)?",
             "state.retry_receipt(&prepared.durable, request, namespace)?"),
            (one, one_retry, ""),
            (one, "self.database.require_fresh_premises(premises)?;\n        if let Some(turn)",
             "if let Some(turn)"),
            (group, ("now: witnessed.lower(),\n"
                     "            ceiling: Some(witnessed.upper()),"), ("now: (self.database.clock)(),\n"
                                "            ceiling: Some(witnessed.upper()),")),
            (group, group_retry, ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_timed_write_is_judged_at_ordering_in_one_receipted_record(self):
        # E-deadline-at-ordering: RTDB.Writer.Window deadline laws and Controls.
        shell = "window-pending"
        judged = "an append deadline uses its granted time and a validation uses its observed head time"
        expired = "a write at or past its deadline is refused rtdb/window-expired as a caller error"
        for law, original, replacement in (
            (judged, "let decision_time = if validation { now.max(cut.system_time) } else { cut.system_time };", "let decision_time = now.max(cut.system_time);"),
            (judged, "time: decision_time", "time: now"),
            (expired, "}).fit(time) == crate::time_window::WindowFit::Late", "}).fit(sample) == crate::time_window::WindowFit::Late"),
            (expired, 'Anomaly::from_code(crate::errors::WINDOW_EXPIRED,', 'Anomaly::from_code(crate::errors::WINDOW_PENDING,'),
            ("a caller refusal is decided as a receipted Refused outcome with no effects and no metadata",
             "        Err(error) if error.is_caller_error() => (super::outcome::record_plain_refusal(&error)?, Decided::default()),\n", ""),
            ("no ordinary timed write reserves a terminal position, so it publishes at its own",
             "Cut { basis: Basis::new(head.basis.database_id(), position), system_time: assigned.time() }",
             "Cut { basis: Basis::new(head.basis.database_id(), position + 1), system_time: assigned.time() }"),
            ("a staged write publishes in one record with no terminal slot",
             "staged.push_back(Staged { work, write });",
             "staged.push_back(Staged { work, write, original_timed: true });"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_annex_only_standing_write_cannot_install_a_suspension(self):
        guard = "        committed.standing.require_annex_preserves_suspension(next)?;\n"
        self.check_rejected_replacements(
            "standing", "an annex-only standing write checks the suspension at its exact observed version",
            guard, ("",),
        )

    def test_standing_ends_only_by_end_and_keeps_a_suspension_under_its_cas(self):
        shell = "standing"
        ended = "Self::Ended(decision) => return Err(StandingRefusal::Ended(decision.clone())),"
        erase_cas = "erase_step(cut.parked(), held, expected_head.parked(), next_cut.parked(), writer_epoch, non_erase_at)"
        moved = "cut: SuspensionCut { head_version: next_head_version, ..*cut },\n                            verified_through"
        release = "if releases_tenancy {\n                self.release_sealed_tenancy(tenancy).await;\n            }"
        for law, original, replacement in (
            ("an ended standing refuses every event with its decision before any event is read", ended,
             "Self::Ended(_) => (&Service::Serving { retired_through: 0 }, &None, &None),"),
            ("an ended standing refuses every event with its decision before any event is read",
             "if !may_follow(from, act, to) || !carries(", "if !carries("),
            ("an ended standing refuses every event with its decision before any event is read",
             " || !carries(from.place, act, to.place, self.carried(&next)) {", " {"),
            ("a quarantine blocks a terminal seal",
             "if quarantine.is_some() && matches!(decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. })",
             "if false && matches!(decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. })"),
            ("an erase while suspended is admitted only at the expected head and version, else returns the current head, version and identity",
             erase_cas, erase_cas.replace("expected_head.parked()", "cut.parked()")),
            ("a floor raise or pool move keeps the suspension identity and the parked position and advances the version",
             moved, moved.replace("head_version: next_head_version", "head_position: next_head_version")),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             "if quarantine.is_some() {\n                    return Err(StandingRefusal::Quarantined);",
             "if false {\n                    return Err(StandingRefusal::Quarantined);"),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             "cut.parked(), held, expected_head.parked(), selects, retire_through, identity.writer_epoch, selected.successor_epoch,",
             "cut.parked(), held, expected_head.parked(), selects, retire_through, retire_through, selected.successor_epoch,"),
            ("a restore ends a suspension and retires the epoch that wrote the replaced head",
             "(*retired_through).max(replaced_epoch)", "*retired_through"),
            ("a resume completes only with a writer epoch above the retired ones",
             "return Err(StandingRefusal::EpochRetired { retired_through, attempted: selected.successor_epoch });",
             "retired_through"),
            ("a quarantine is kept by every event but its clearance",
             "_ => service.clone(),\n                },\n                quarantine: Some(quarantine.unwrap_or(mark)),",
             "_ => service.clone(),\n                },\n                quarantine: None,"),
            ("a quarantine is kept by every event but its clearance",
             "Service::Resuming { selected, .. } => Service::Serving {\n                        retired_through: selected.successor_epoch,\n                        resumed: None,\n                    },\n                    ", ""),
            ("a quarantine is kept by every event but its clearance",
             "                    quarantine: Some(quarantine.unwrap_or(mark)),",
             "                    quarantine: None,"),
            ("a quarantine is kept by every event but its clearance",
             "evidence_digest: existing.evidence_digest,", "evidence_digest: [0; 32],"),
            ("only a suspended service holds no idle seat",
             "matches!(self, Self::Suspended { .. })", "false"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             release, "let _ = releases_tenancy;"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });", "let releases_tenancy = matches!(plan.seal, SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });", "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::DeclareLost { .. } | SealOp::Restore { .. });", "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::Suspend { .. } | SealOp::End { .. } | SealOp::Drop { .. } | SealOp::DropUnderRestore { .. } | SealOp::Restore { .. });"),
            ("releasing the sealed tenancy closes any held writer before retiring its state",
             "self.heads.release(tenancy.db()).await;\n        }\n        tenancy.swap_state(TenancyState::Released);",
             "self.heads.release(tenancy.db()).await;\n        }"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "expected_head: ExpectedHead { position: view.position.0, version: view.version },",
             "expected_head: ExpectedHead { position: view.position.0, version: view.version.saturating_sub(1) },"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "retire_through: retired_through.max(identity.writer_epoch).max(view.writer_epoch),",
             "retire_through: retired_through.max(identity.writer_epoch),"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "let successor_epoch = next_u64(began, exhausted)?;",
             "let successor_epoch = began;"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "SealOp::Seat {\n                expected_version: over, permit: Permit::Own, writer_epoch: epoch, next_standing: resuming.clone(),",
             "SealOp::Seat {\n                expected_version: epoch, permit: Permit::Own, writer_epoch: epoch, next_standing: resuming.clone(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        forbid_check = next(
            check for check in json.loads((RULES / "standing.json").read_text())["checks"]
            if "the writer performs no control-register I/O" in check.get("forbid", {})
        )
        for target_rel, injection in (
            ("rust/crates/writer/src/pipeline/quarantine.rs", "\n// test: registers.quarantines()\n"),
            ("rust/crates/writer/src/pipeline/suspension.rs", "\n// test: registers.suspensions()\n"),
            ("rust/crates/writer/src/pipeline/adapter_submit.rs", "\n// test: domain_storage.directory_registers()\n"),
            ("rust/crates/writer/src/opener.rs", "\n// test: registers.terminals()\n"),
        ):
            with self.subTest(path=target_rel):
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    for path in forbid_check["paths"]:
                        target = root / path
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text((ROOT / path).read_text())
                    trial = root / "standing.json"
                    trial.write_text(json.dumps({"checks": [{"paths": forbid_check["paths"], "forbid": forbid_check["forbid"]}]}))
                    self.assertEqual(check_shell(SourceTree(root), trial), [])
                    mutated = root / target_rel
                    mutated.write_text(mutated.read_text() + injection)
                    failures = check_shell(SourceTree(root), trial)
                    self.assertEqual(len(failures), 1, failures)
                    self.assertIn("forbidden the writer performs no control-register I/O", failures[0])

    def test_restore_versions_are_never_used_as_log_position_keys(self):
        for law, original, replacement in (
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "let at = Lsn(at);",
             "let at = Lsn(version.0);"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "!address::at_version(version, &restore.opening.fields)", "false"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "address::at_position(restore.sealed.genesis.db.same_database(db), at, &restore.opening.fields)",
             "address::at_position(restore.sealed.genesis.db.same_database(db), restore.marker_position(), &restore.opening.fields)"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "restore.sealed.genesis.db.same_database(db)", "true"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "restore_opening(store, domain, db, at, facts, Replication::Standard).await?.ok_or_else(rtdb_log::seal_pack::malformed)?",
             "match restore_opening(store, domain, db, at, facts, Replication::Standard).await? { Some(r) => r, None => return Ok(None) }"),
            ("an Exact restore cut uses the authenticated version of its signed frame",
             "sealed.home_version(facts)? == version",
             "sealed.position().is_ok_and(|at| at == Lsn(version.0))"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "            cap: self.cap_position,\n            cap_time: Self::timestamp(self.cap_time_micros),", "            cap: Version(self.marker_position.0),\n            cap_time: Self::timestamp(self.cap_time_micros),"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "            marker: self.marker_version,\n            marker_commit: Self::timestamp(self.restore_time_micros),", "            marker: Version(self.marker_position.0),\n            marker_commit: Self::timestamp(self.restore_time_micros),"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "self.link().checked_time(self.predecessor()).is_some()", "self.link().checked_time(None).is_some()"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "cap_time: Self::timestamp(self.cap_time_micros),", "cap_time: None,"),
            ("an Exact floor resolves a version to a signed home frame",
             "Some(frame.checked_home_version(database, at, facts)?.0)", "Some(frame.position()?.0)"),
            ("archived Exact evidence requires an LSN for physical reads",
             "pub async fn cut(&self, at: Lsn)", "pub async fn cut(&self, at: u64)"),
            ("floor projection compares the requested version against the applied version frontier",
             "if Version(position) > head_version {", "if position > self.end.0 {"),
            ("a catalog fork pin carries a root LSN and an exact version on distinct types",
             "pub root_lsn: Lsn,", "pub root_lsn: u64,"),
            ("a catalog fork pin carries a root LSN and an exact version on distinct types",
             "pub exact: Option<(Version, Timestamp)>,", "pub exact: Option<(Lsn, Timestamp)>,"),
            ("the fork catalog opens the requested cut under its own history floor",
             "&head, &storage, BasisHead::Applied(publish.frontier), request,",
             "&head, &storage, BasisHead::Applied(publish.frontier), BasisRequest::Head,"),
            ("the writer's exact child basis crosses the root opener as a version",
             "struct ExactFork {\n    version: Version,", "struct ExactFork {\n    version: u64,"),
            ("replay takes the pin's physical position from the signed fork catalog",
             "root_lsn: catalog.through, root: catalog.root", "root_lsn: rtdb_value::coord::Lsn(frame_version.0), root: catalog.root"),
            ("SealsAfter checks undone intervals in the signed endpoint version",
             "observed.undone_restore(&log.db, version)",
             "observed.undone_restore(&log.db, Version(boundary.0))"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (replacement,))

    def test_a_single_stream_fork_uses_its_signed_root_image_version(self):
        for shell, law, original, mutant in (
            ("restore-scales", "a single-stream fork bounds the inherited cut by the authenticated image's version",
             "version: publication.frontier, time:", "version: Version(pin.root_lsn.0), time:"),
            ("restore-scales", "exact fork cuts above the last batch use the registered publication",
             "BasisHead::Applied(publish.frontier), request,", "BasisHead::Applied(Version(publish.through.0)), request,"),
            ("restore-scales", "an as-of fork records the exact version in the zero-copy birth image",
             "let fork = origin.fork(origin.cut(), window, terms);\n        ColdImage::of(&ColdRoot::Fork(fork), origin.basis())",
             "let fork = origin.fork(ForkCut::Exact { position: fork.at, time: Timestamp::MIN, cap: None, valid_time: None }, window, statement);\n        ColdImage::of(&ColdRoot::Fork(fork), origin.basis())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_cold_restore_checks_and_keeps_the_frontier_version(self):
        for law, original, mutant in (
            ("the lifecycle restore crosses its storage port as a version",
             "target_position: Version,", "target_position: u64,"),
            ("the recorded restore frontier is typed separately from the head CAS generation",
             "-> Result<RestoreFrontier>;", "-> Result<(u64, WriterEpoch)>;"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "if observed.head.version != expected {", "if false {"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "opener.reader_at_head(log, observed.head, buffers.object_store().as_ref()).await?",
             "opener.recorded_reader_at_head(log, observed.head).await?"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "_ => applied.version,", "_ => Version(recorded_lsn.0),"),
            ("an unchanged restore and its optional kept fork use the recorded frontier version",
             "Told::Admitted { frontier: frontier.0,", "Told::Admitted { frontier: position,"),
            ("an unchanged restore and its optional kept fork use the recorded frontier version",
             "acts.fork_kept_by(db, *kept, name, frontier.0, None,", "acts.fork_kept_by(db, *kept, name, position, None,"),
            ("a fork without a time is cut at the version that a reader of the latest head tells",
             "LifecycleReadAnswer::ForkPoint(Some(version)) => version,", "LifecycleReadAnswer::Head(Some(view)) => Version(view.position.0),"),
            ("a fork that names a valid time is refused",
             "if valid_time_micros.is_some() {", "if false {"),
            ("the point of a fork at the head is the frontier of a reader there",
             "Ok(Some(self.heads.restore_frontier(db, logkeeper_contract::HeadVersion(head.version)).await?.version))", "Ok(Some(Version(head.position.0)))"),
            ("a fork is cut at a version, which the log position of a head is not",
             "    pub position: Lsn,", "    pub position: u64,"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (mutant,))

    def test_an_offset_fork_genesis_authenticates_the_inherited_version_and_physical_successor(self):
        for shell, law, original, mutant in (
            ("restore-scales", "fork genesis checks physical adjacency and the selected version of its authenticated fold",
             "catalog.through.0, self.head.0, lsn.0)", "catalog.through.0, self.head.0, frame_version.0)"),
            ("restore-scales", "fork genesis checks physical adjacency and the selected version of its authenticated fold",
             "|| meta.inherited_birth_version() != Some(fork.selected_version())", ""),
            ("restore-scales", "the writer signs the inherited version of its authenticated cold birth",
             "self.require_prefix()?.pending_fork().ok_or_else", "other.pending_fork().ok_or_else"),
            ("restore-scales", "the writer signs the inherited version of its authenticated cold birth",
             "self.db_log.set_fork_birth(origin, staged);", "self.db_log.set_fork_birth(other, staged);"),
            ("registered-retained-roots", "an unprojected birth replays the exact parent catalog from its own retained reference",
             "Ok((head, selected))", "Ok((head, estimated))"),
            ("registered-retained-roots", "a projected birth pairs the inherited version with its recorded image time",
             "Basis::new(fork.parent.into_bytes(), version.0), system_time", "Basis::new(fork.parent.into_bytes(), fork.at), system_time"),
            ("registered-retained-roots", "a projected birth pairs the inherited version with its recorded image time",
             "let system_time = fork.filtered.as_ref().map(|image| image.time)", "let system_time = Some(fork.birth_time)"),
            ("registered-retained-roots", "cold fork replay checks the birth before opening its catalog",
             "open_fork_birth(&birth, catalogs).await?", "open_fork_birth(&other, catalogs).await?"),
            ("registered-retained-roots", "replay rejects missing or substituted fork origins and catalogs",
             "if entry.fork.map(|fork| (fork.origin(), fork.catalog())) != self.pending_fork {", "if false {"),
            ("r60-birth", "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)",
             ".chain(inherited).chain(markers).max();", ".chain(markers).max();"),
            ("r60-birth", "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)",
             "self.inherited_birth_version().max(self.birth_root_version())", "self.inherited_birth_version()"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_projected_fork_birth_checks_the_cut_instead_of_the_checkpoint_lsn(self):
        shell = "restore-scales"
        for law, original, mutant in (
            ("the opened fork projection binds the exact cut and filter to folded ancestry",
             "&& inherited != Some(Version(position))", "&& position > fork.at"),
            ("the opened fork projection binds the exact cut and filter to folded ancestry",
             "inherited != Some(Version(image.position)) ||", ""),
            ("a filtered fork materializes the version selected by its parent fold",
             "origin.exact(), fork.valid_time(), fork.birth_time", "origin.exact(), None, fork.birth_time"),
            ("a filtered fork materializes the version selected by its parent fold",
             "check_filtered_cut(fork.parent, head.meta.inherited_birth_version(), resolved)?;",
             "check_filtered_cut(fork.parent, Some(Version(fork.at)), resolved)?;"),
            ("a filtered fork materializes the version selected by its parent fold",
             "if cut != resolved {", "if cut.basis != resolved.basis {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for original in ("                        let size = filter_len as usize;\n",
                         "                let fork = ForkRoot {\n                    parent: Uuid::from_bytes(head.parent),"):
            self.check_forbidden_replacements(
                shell, "a fork root decoder cannot compare the selected version with a root LSN", original,
                ('                        if position > head.at { return Err(malformed("outside the root")); }\n' + original,),
            )

    def test_a_birth_tells_the_version_of_its_root_from_its_log_position(self):
        shell = "birth-root-coordinates"
        for law, original, mutant in (
            ("a fork's edge names the log position and the version of its root",
             "(edge.through, edge.frontier) != (at, root.version)", "edge.through != at"),
            ("a version below the root of a fork is told by the version of that root",
             "self.birth_root_version() == Some(version)", "self.birth_root_lsn() == Some(Lsn(version.0))"),
            ("materialization closes a birth edge at the version of its root", "edge.frontier.0 <= at", "edge.through.0 <= at"),
            ("a settlement drops a birth edge at the version of its root", "edge.frontier.0)", "edge.through.0)"),
            ("the settling decision asks everything the live head can open", "&self.held().await?", "&[]"),
            ("everything a head can open includes its cold archive", "self.held_archive().collect()", "Vec::new()"),
            ("replay localizes a fork's pages once the version of its root is settled",
             "edge.frontier <= materialized.at", "edge.through.0 <= materialized.at.0"),
            ("a fork genesis stands right after the version its root covers",
             "frontier: Version(frame_version.0.checked_sub(1).ok_or_else(", "frontier: Version(Some(catalog.through.0).ok_or_else("),
            ("an inherited birth stands at the version of its registered root",
             "reincarnate(database_id(database), publication.frontier)?", "reincarnate(database_id(database), Version(pin.root_lsn.0))?"),
            ("a projected birth stands at the version its fork root names",
             "Basis::new(*owner.as_bytes(), fork.frontier.0)", "Basis::new(*owner.as_bytes(), fork.at)"),
            ("the line of a child follows both coordinates of its root",
             "aligned_at(Lsn(self.at), self.frontier)", "aligned_at(Lsn(self.at), Version(self.at))"),
            ("a birth is refused where its parent's root covers another version", "if fork.frontier != frontier {", "if false {"),
            ("a parked fork's stream is the line of its birth",
             "root.version_line().map_err(|_| unreadable_stream())", "Ok(FrameCoordinates::default())"),
            ("the version line of a stored root is that of its publication, its birth or its fork",
             "Self::Fork(fork) => fork.line(),", "Self::Fork(_) => Ok(FrameCoordinates::default()),"),
            ("a fork's position is judged on the line that the parent's birth fixed while its new segment is empty",
             "return birth.version_line(log.facts());", "return Ok(FrameCoordinates::default());"),
            ("the version line of an unborn fork is the line of its birth root",
             "ColdRoot::Fork(fork) => fork.line()?,", "ColdRoot::Fork(_) => FrameCoordinates::default(),"),
            ("a filtered birth holds its rows at the version of its root",
             "self.filtered_birth_census().is_some() => edge.frontier,", "self.filtered_birth_census().is_some() => Version(edge.through.0),"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            shell, "no birth takes the log position of its root for a version",
            "let birth_version = fork.frontier;", ("let birth_version = Version(fork.at);",),
        )

    def test_a_timed_fork_and_awake_restore_check_the_registered_root_version(self):
        for law, original, mutant in (
            ("timed fork and awake restore check the registered publication frontier",
             ".filter(|publish| publish.covers_version(frontier) && state.root_history.covers((publish.through.0, publish.root)));", ".filter(|publish| publish.through.0 >= frontier.0 && state.root_history.covers((publish.through.0, publish.root)));"),
            ("timed fork and awake restore check the registered publication frontier",
             "self.open_pinned_fork(registered, child, from, Some(frontier)).await?",
             "self.open_pinned_fork(registered, child, from, None).await?"),
            ("a publication covers versions through its logical frontier",
             "version <= self.frontier", "version.0 <= self.through.0"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (mutant,))

    def test_placed_erase_receipts_require_the_ordered_position_and_ledger_notice(self):
        for law, original, replacement in (
            ("retirement uses the minimum timestamp for an elapsed deadline only",
             "EraseBy::Due(deadline) => Some(deadline),\n        EraseBy::Unknown => None,",
             "EraseBy::Due(deadline) => Some(deadline),\n        EraseBy::Unknown => Some(Timestamp::MIN),"),
            ("idle reclaim and sealed recovery service the folded notice",
             "self.finish_owed_erasure().await?;\n                self.database.forks().settle_fork_caps().await?;",
             "self.database.forks().settle_fork_caps().await?;"),
            ("idle reclaim and sealed recovery service the folded notice",
             "if unmarked.is_none() && self.database.unmasked_erase().is_none() { return Ok(()); }", "if unmarked.is_none() { return Ok(()); }"),
            ("recovery finishes any owed erase entry and refreshes ledgers before opening",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;\n                }\n                self.refresh_ledgers_now().await",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;"),
            ("each step of a mask publication does what its run asks (HG6: the check of the tenure, the mark, and the removal of the Publishing instance)",
             "Ask::Close(fence) => done(HoldFence::close(&fence, self.database.store.as_ref()).await),", "Ask::Close(_) => Told::Done,"),
            ("each step of a mask publication does what its run asks (HG6: the check of the tenure, the mark, and the removal of the Publishing instance)",
             "Some(hot) => hot.require_standing().await,", "Some(_) => Ok(()),"),
            ("the mask publishes exactly the folded notice for this position",
             "owed.at().0 == position)\n            .ok_or_else(", "owed.at().0 <= position)\n            .ok_or_else("),
            ("the mask publishes exactly the folded notice for this position",
             "units: owed.units(), resolves: owed.resolves(),", "units: &[], resolves: owed.resolves(),"),
            ("the entry supplies its original page names for key publication",
             "!limits::same_request(issued.requested_at.map(|time| time.0), written.requested_at.map(|time| time.0))", "false"),
            ("the entry supplies its original page names for key publication",
             "!same_resolutions(&each_once(issued.resolves), &written.resolves)", "false"),
            ("the entry supplies its original page names for key publication",
             "!limits::same_continuation(issued.rows_owed, written.rows_owed, issued.part_of.map(part), written.part_of.map(part))", "false"),
            ("the entry supplies its original page names for key publication",
             "units.publish_erase_closure(keys).await?;", "units.publish_erase_closure(Vec::new()).await?;"),
            ("the entry supplies its original page names for key publication",
             "!crate::operations::same(issued.time, issued.ordinals, written.t_e, &written.erase_ordinals)", "false"),
            ("the entry supplies its original page names for key publication",
             "!closes_the_record(&each_once(issued.units), &written.units) || ", ""),
            ("the mask publishes exactly the folded notice for this position",
             "versions: owed.versions(), places: owed.places() },\n        };", "versions: &[], places: owed.places() },\n        };"),
            ("the entry supplies its original page names for key publication",
             "standing.entry(table.clone()).or_default();", "standing.entry(written.tables[0].0.clone()).or_default();"),
            ("the entry supplies its original page names for key publication",
             "if !closes_the_record(&table_digests(&rows_by_table(issued.rows)), &table_digests(&standing)) {", "if false {"),
            ("the entry supplies its original page names for key publication",
             "places.extend(read.places);", ""),
            ("the entry supplies its original page names for key publication",
             "*issued.held_losses != written.held_losses", "false"),
            ("the mask publishes exactly the folded notice for this position",
             "held_losses: owed.held_losses(), units", "held_losses: &Default::default(), units"),
            ("a new or recovered ledger entry publishes keys before raising and reading its mark",
             "publish_entry_keys(&self.units, &self.domain, self.database, position, issued).await?;", ""),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if seat.epoch != epoch.epoch || !seat.matches_observed(&observed) { return Err(rtdb_log::no_writer()); }", ""),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "}.record(store).await?;", "};"),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if new { options.incidents.record(", "{ options.incidents.record("),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if new { self.tell_silent_ledger(erase).await; }", ""),
            ("an erase commits only once the one before it was told",
             "if erases && let Err(error) = self.erasure().require_predecessor_told().await {", "if false {"),
            ("an erase commits only once the one before it was told",
             "self.database.erasure().require_predecessor_told().await?;", ""),
            ("a new ledger entry over the unrooted mark requires a pass",
             "!rtdb_reclaim::needs_masking(entries.last().copied(), masked)", "true"),
            ("the erases are told of the root before a job is armed, and the unrooted mark goes only once each job is armed or ran",
             "let told = self.owe_root(issuer, root, masked).await;", "let told = true;"),
            ("the erases are told of the root before a job is armed, and the unrooted mark goes only once each job is armed or ran",
             "if settled { self.database.flush_cut.unrooted = None; }", "self.database.flush_cut.unrooted = None;"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

    def test_a_purge_receipt_states_the_bound_its_ledger_entry_recorded(self):
        law = "the receipt returns the bound from its ledger entry"
        self.check_rejected_replacements("placed-erase-receipt", law, "let erase_by = entry.erase_by;", (
            "let erase_by = rtdb_history::erasure_time::legal_erase_by(entry.t_e).unwrap_or(entry.erase_by);",
        ))
        self.check_rejected_replacements("placed-erase-receipt", law, "purge_target(entry.t_e).unwrap_or(erase_by);", (
            "purge_target(observed).unwrap_or(erase_by);",
        ))
        self.check_rejected_replacements("placed-erase-receipt", law, "system_time: entry.t_e };", ("system_time: observed };",))
        unknown = "an erase status with no committed ledger entry finds no erase"
        self.check_rejected_replacements(
            "placed-erase-receipt", unknown,
            "records.committed(erased.position()).await?",
            ("records.committed(erased.position() + 1).await?",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", unknown,
            "return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE,",
            ("return Err(Anomaly::from_code(crate::errors::NO_SUCH_DB,",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", "hosted erase status reads its erase site's masking marks",
            "ErasureRecords::new(&site.store, &site.domain, site.database, site.masking_marks())",
            ("ErasureRecords::new(&site.store, &site.domain, site.database, None)",),
        )
        self.check_forbidden_replacements(
            "placed-erase-receipt", "the erase status never recomputes the legal deadline",
            "let erased = TimedCut { basis: erased, system_time: entry.t_e };",
            ("let erased = TimedCut { basis: erased, system_time: entry.t_e }; let _ = rtdb_history::erasure_time::legal_erase_by(observed);",),
        )

    def test_republishing_authenticates_the_unit_and_settles_its_original_keyring(self):
        law = "republishing authenticates each stored unit and writes to the original keyring"
        for original, replacement in (
            ("let seal = UnitHeader::parse(&key, &sealed)?.seal;\n            self.open_sealed(&key, &sealed).await?;",
             "let seal = UnitHeader::parse(&key, &sealed)?.seal;"),
            ("self.ship_copy(&key, sealed).await?;", "self.ship_copy(&key, sealed).await.ok();"),
            ("self.keys.cover(&units).await", "Ok(())"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

        law = "coverage groups the original seal ordinals and rejects conflicting names"
        for original, replacement in (
            ("rings.entry(seal.ring()).or_default().entry(seal.object)",
             "rings.entry(other_ring).or_default().entry(seal.object)"),
            ("self.register(ring, Registration::Coverage(&names)).await?;",
             "self.register(other_ring, Registration::Coverage(&names)).await?;"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

    def test_erase_entry_publishes_all_original_closure_names(self):
        law = "the entry supplies its original page names for key publication"
        for original, replacement in (
            ("let key = page_key(domain, issuer, position, written.page_set, index, number)?;",
             "let key = page_key(domain, issuer, position, written.page_set, index, 0)?;"),
            ("let key = page_key(domain, issuer, position, written.page_set, index, number)?;",
             "let key = page_key(domain, issuer, position, 0, index, number)?;"),
            ("let mut keys = vec![entry_key(domain, issuer, position)?];", ""),
            ("units.publish_erase_closure(keys).await?;", ""),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))
        self.check_rejected_replacements(
            "placed-erase-receipt", "a new or recovered ledger entry publishes keys before raising and reading its mark",
            "let marks = self.marks.as_ref().ok_or_else(|| unconfigured(Db(self.database)))?;\n        let back",
            ("let Some(marks) = &self.marks else { return Ok(position) };\n        let back",),
        )

    def test_erase_status_requires_publication_of_the_issuer_and_member_entries(self):
        shell = "placed-erase-receipt"
        for law, original, replacements in (
            ("erase status opens only entries covered by the live mark",
             "match self.read(issuer).await?.erase {\n            Some(through) if through == position",
             ("match self.leased(issuer).await?.erase {\n            Some(through) if through == position",
              "match Some(position) {\n            Some(through) if through == position")),
            ("erase status opens only entries covered by the live mark",
             "Some(through) if through == position => entry(store, &self.domain, issuer, position).await.map(Some),",
             ("Some(through) if through >= position => written_entry(store, &self.domain, issuer, position).await,",)),
            ("a later erase counts toward a receipt only once its entry is committed (SHARD-v2 R53)",
             "let Some(committed) = self.committed(later).await? else { continue };",
             ("let Some(committed) = self.committed(position).await? else { continue };",)),
            ("hosted erase status uses the configured marks",
             "Some(marks) => marks.committed_entry(self.store, self.issuer, position).await,",
             ("Some(_) => erase_ledger::written_entry(self.store, self.domain, self.issuer, position).await,",)),
            ("the erase site receives the domain masking marks",
             "masking_marks: self.database.options.masking_marks.clone(),",
             ("masking_marks: None,",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_committed_family_mask_does_not_wait_for_member_purge(self):
        law = "the family mask is acknowledged from the issuer's marked entry independently of member purge"
        self.check_rejected_replacements("placed-erase-receipt", law, "let family_masked = true;", (
            "let family_masked = false;",
            "let family_masked = matches!(settled(&site, position, &entry).await?, Settlement::Purged(_));",
        ))
        self.check_rejected_replacements(
            "placed-erase-receipt", law,
            "match self.family_receipt(position, entry, &evidence).await? {",
            ("match Ok(Default::default()) {",),
        )

    def test_a_page_without_an_entry_never_stops_an_erase(self):
        law = "a page that no entry names never stops an erase, and the entry names the set that holds its own pages"
        for original, replacement in (
            ("Err(error) if sealing.holds_another_unit(&key, &error).await? => {", "Err(Error::CorruptUnit { .. }) => {"),
            ("continue 'sets;", "continue;"),
            ("let key = page_key(domain, issuer, position, set, *table, *page)?;", "let key = page_key(domain, issuer, position, 0, *table, *page)?;"),
            ("let page_set = store_pages(sealing, domain, issuer, position, &pages).await?;",
             "store_pages(sealing, domain, issuer, position, &pages).await?;\n    let page_set = 0;"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))
        taken = "a unit that no key opens takes a name only where an object stands under it"
        for original, replacement in (
            ("Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } => match self.header_of(key).await {",
             "Error::KeyPunctured { .. } => match self.header_of(key).await {"),
            ("                Err(Error::MissingObject(_)) => Ok(false),\n                Err(error) => Err(error),",
             "                Err(Error::MissingObject(_)) => Ok(true),\n                Err(error) => Err(error),"),
        ):
            self.check_rejected_replacements("keyring-lease", taken, original, (replacement,))

    def test_a_shipped_object_of_an_owed_erase_comes_back_with_its_shipped_bytes(self):
        law = "an entry or a page that was shipped and then lost comes back from its copy before anything is sealed anew"
        for original, replacement in (
            ("\n            || self.store.restore_from_recovery(&entry_key(&self.domain, self.database, position)?).await?", ""),
            ("let back = self.store.restore_from_recovery(&key).await.map_err(unopened_page)?;", "let back = false;"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))
        self.check_rejected_replacements(
            "placed-erase-receipt", "a unit of the erase ledger is put back with the shipped bytes, and only after they open",
            "let Some(sealed) = history.read(key).await? else { return Ok(false) };\n        self.open_sealed(key, &sealed).await?;",
            ("let Some(sealed) = history.read(key).await? else { return Ok(false) };",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", "each standing refusal of an owed erase is counted, also one by the recovery copy",
            "rtdb_erase_ledger::errors::ERASE_LEDGER, IMMUTABLE_OBJECT_CONFLICT, CORRUPT_UNIT,", ("rtdb_erase_ledger::errors::ERASE_LEDGER, CORRUPT_UNIT,",),
        )

    def test_a_racing_erase_record_write_adopts_the_winner(self):
        law = "an erase's sealed ledger entry is create only and preserves a racing winner"
        adopt = ("        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),\n"
                 "        Err(error) => Err(error.into()),\n    }\n}\n\n/// The entry an erase owes, as the committed record")
        self.check_rejected_replacements("placed-erase-receipt", law, adopt, (
            adopt.replace("Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(())", "Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(())"),
            adopt.replace("Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),\n", ""),
        ))
        self.check_rejected_replacements(
            "placed-erase-receipt", law,
            "match put_unit(sealing, entry_key(domain, issuer, position)?, Bytes::from(bytes)).await {",
            ("match put_unit(sealing, entry_key(domain, issuer, position + 1)?, Bytes::from(bytes)).await {",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt",
            "an erase-job progress fact is create only under its value digest and preserves a racing winner",
            "erase_ledger::put_unit(self.store, key, Bytes::from(bytes)).await?;\n        Ok(())",
            ("let _ = erase_ledger::put_unit(self.store, key, Bytes::from(bytes)).await;\n        Ok(())",
             "match erase_ledger::put_unit(self.store, key, Bytes::from(bytes)).await {\n"
             "            Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),\n"
             "            Err(error) => Err(error.into()),\n        }",
             "erase_ledger::put_unit(self.store, self.record_key(issuer, position, &[0; 32])?, Bytes::from(bytes)).await?;\n        Ok(())"),
        )

    def test_shard_records_are_refused_before_reserving_and_fold_only_the_global_set(self):
        shell = "shard-records"
        reserve = "reserve_control refuses every critical operation before reserving a position"
        group = "append_group refuses a group holding such a record before reserving any position"
        for law, original, replacement in (
            (reserve, "if matches!(record, Record::Extension(_)) {",
             "if false {"),
            (reserve, "let at = writer.reserve()?;\n        writer.pipeline.next_generation();",
             "let at = writer.reserve()?;"),
            (group, "if records.iter().any(|record| matches!(record, Record::Extension(_))) {",
             "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_head_s_lineage_erasures_and_snapshot_replacement_keep_its_metadata(self):
        self.check_rejected_replacements(
            "funded-clock-range", "the lineage erasures keep a head's metadata",
            "Self::new(snapshot, Arc::clone(self.catalog()), self.meta.0)",
            ("Self::new(snapshot, Arc::clone(self.catalog()), Arc::new(DbHead::genesis([0; 16])))",),
        )

    def test_the_home_grant_is_todays_reservation(self):
        shell = "funded-clock-range"
        for law, original, replacement in (
            ("the first requested version must follow the staged frontier",
             "if first.0 <= self.last().0", "if first.0 < self.last().0"),
            ("the parallel cursor accepts exactly the physical, signed and time endpoints",
             "let more = (count - 1) as u64;", "let more = count as u64;"),
            ("the parallel cursor accepts exactly the physical, signed and time endpoints",
             "next.checked_add(more).is_none() || ", ""),
            ("the parallel cursor accepts exactly the physical, signed and time endpoints",
             " || Version(end).tx_id().is_none()", ""),
            ("the parallel cursor accepts exactly the physical, signed and time endpoints",
             "more as i128 >= i64::MAX as i128", "more as i128 > i64::MAX as i128"),
            ("the next grant uses the adjacent version and the last successful time",
             "first: Version(self.first.0 + 1),", "first: self.first,"),
            ("the next grant uses the adjacent version and the last successful time",
             "bound: key.system_time.0 + 1,", "bound: self.bound,"),
            ("one witnessed floor and the prior assignment determine every granted time",
             "Err(_) => (WindowFit::Inside, None)", "Err(_) => (WindowFit::Inside, previous)"),
            ("planning visits the same prevalidated cursor as staging and retains the preceding key",
             "candidates.into_iter().zip(grants).zip(results)", "candidates.into_iter().zip(grants.skip(1)).zip(results)"),
            ("planning visits the same prevalidated cursor as staging and retains the preceding key",
             "tx_basis = Some(key);", "tx_basis = None;"),
            ("a grant's frame carries its version and time",
             "Frame::at(self.version).granted(self.time)", "Frame::at(self.version)"),
            ("the batch uses the same mapped head and the shared floor",
             "self.sequencer.batch(self.next.0, first, self.pipeline.grant_predecessor_time(), floor, count)",
             "self.sequencer.batch(self.acknowledged.0, first, None, floor, count)"),
            ("the resume position covers the log head and every decided version",
             "let current = stream.version(head)?;", "let current = through;"),
            ("the resume position covers the log head and every decided version",
             "stream.version(Lsn(next))?;", ""),
            ("the resume position covers the log head and every decided version",
             "cursor::after(head.0, current.0, through.0)", "cursor::after(head.0, current.0, current.0)"),
            ("the resume position covers the log head and every decided version",
             "Ok((Version(decided), Lsn(next)))", "Ok((Version(next), Lsn(decided)))"),
            ("recovery keeps the fresh head against the acknowledged end and the recovered installation (Verus cursor::kept)",
             "cursor::kept(claim, acknowledged.0, installed)", "cursor::kept(claim, acknowledged.0, None)"),
            ("recovery keeps the fresh head against the acknowledged end and the recovered installation (Verus cursor::kept)",
             "cursor::kept(claim, acknowledged.0, installed)", "cursor::kept(claim, head.0, installed)"),
            ("recovery withdraws before serving a replayed prefix the writer may not serve (Verus Kept::serving)",
             "let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {\n            self.withdraw_writer();\n",
             "let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {\n"),
            ("a replay resumes the sequencer above the decided versions and the next log position above both",
             "writer.next = next_lsn;\n        self.database.seat.phase.serve(serving)",
             "writer.next = next_lsn;\n        Ok(())"),
            ("a replay resumes the sequencer above the decided versions and the next log position above both",
             "resume_position(stream, Lsn(serving.head()), Version(pipeline.decided_through()))?", "resume_position(stream, Lsn(serving.head()), Version(0))?"),
            ("resuming sets the last version",
             "self.last = last;",
             "let _ = last;"),
            ("taking a grant raises the last version to the grant's last",
             "self.last.0 = self.last.0.max(last.0);", "self.last = last;"),
            ("a witnessed grant starts strictly above the last taken version at the next log position and assigns time after the pipeline predecessor",
             "let first = stream.version(self.next)?;\n        self.sequencer.grant(",
             "let first = stream.version(self.acknowledged)?;\n        self.sequencer.grant("),
            ("a witnessed grant starts strictly above the last taken version at the next log position and assigns time after the pipeline predecessor",
             "self.sequencer.grant(first, self.pipeline.grant_predecessor_time(), floor, window)",
             "self.sequencer.grant(first, None, floor, window)"),
            ("the grant's predecessor is the durable head's cut while nothing is staged, else the last staged decision's cut",
             "self.in_flight.last_decided(self.durable.cut())",
             "self.durable.cut()"),
            ("an appended decision takes its grant at the next log position and moves past its last",
             "self.sequencer.took(grant.version);",
             "self.sequencer.took(Version(next.0));"),
            ("an appended decision takes its grant at the next log position and moves past its last",
             "stream.check_aligned(self.next, position)?;\n        next(self.next)",
             "stream.check_aligned(self.next, position)?;\n        next(self.acknowledged)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_purge_receipt_uses_kept_totals_from_the_original_entry(self):
        self.check_rejected_replacements(
            "scoped-erase-publication", "the Home receipt takes kept totals from the original sealed entry",
            "let kept_totals = entry.kept_totals.clone();", ("let kept_totals = BTreeSet::new();",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", "the authenticated ledger refuses unknown fields before key publication",
            "#[serde(deny_unknown_fields)]\npub struct Entry {", ("pub struct Entry {",),
        )

    def test_ordered_append_frontiers(self):
        drive = "ordered frontier samples preserve the FIFO tail across landing and distinguish confirmation from publication"
        coordinates = "frontiers use the serving epoch and map the speculative version into the acknowledged log coordinates"
        positions = "both frontier markers belong to the epoch and preserve log order"
        for law, original, mutant in (
            (drive, "flight.back().map(|batch| (batch.writer_epoch.epoch, batch.through))",
             "flight.front().map(|batch| (batch.writer_epoch.epoch, batch.through))"),
            (drive, "let claimed = submitted(&flight);", "let claimed = None;"),
            (drive, "FrontierEvent::QuorumConfirmed(writer_epoch.epoch, through).report(database, claimed);", ""),
            (drive, "FrontierEvent::Applied(writer_epoch.epoch).report(database, submitted(&flight));", ""),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "FrontierEvent::Unknown.report(database, claimed);", "FrontierEvent::Rewound.report(database, None);"),
            (coordinates, "let decided = stream.lsn(decided)?;", "let decided = Lsn(decided.0);"),
            (coordinates, "tail.map(|(owner, through)| (owner.0, through.0)), landing,", "None, landing,"),
            (coordinates, "Self::QuorumConfirmed(owner, through) => Some((owner.0, through.0)),",
             "Self::QuorumConfirmed(_, _) => None,"),
            (coordinates, "Self::Rewound | Self::Unknown => None,", "Self::Rewound | Self::Unknown => Some((epoch.0, decided.0)),"),
            (positions, "let sent = match tail {\n        Some((owner, at)) if owner == epoch => at,",
             "let sent = match tail {\n        Some((_, at)) => at,"),
            (positions, "let confirmed = match landing {\n        Some((owner, at)) if owner == epoch => at,",
             "let confirmed = match landing {\n        Some((_, at)) => at,"),
            (positions, "if applied <= confirmed && confirmed <= sent && sent <= decided {", "if applied <= decided {"),
            ("the frontier trace distinguishes the submitted, confirmed and applied prefixes",
             "applied_lsn = sample.applied.0", "applied_lsn = sample.quorum_confirmed.0"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_group_admission_uses_the_request_and_only_installs_a_prepared_charge(self):
        for law, original, replacement in (
            ("typed intake charges the submitted decision records before the next arrival",
             "submit.decision_records()", "submit.all_ops().count()"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "self.budget = budget;", ""),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "frames.iter().map(|frame| frame.charge), append", "frames.iter().map(|_| 0), append"),
            ("sealed chunks carry each write with its stored charge and identity in submission order",
             "Frame::new(frame.write, &frame.record.bytes, frame.digest, frame.record.plain_commit)",
             "Frame::new(frame.write, &[], frame.digest, frame.record.plain_commit)"),
            ("the staged transaction binds its scoped waiter before application",
             "source: tx.receipt(),", "source: &Receipt { replayed: false, ..tx.receipt().clone() },"),
            ("the ordering authority names the queue's receipt namespace",
             "self.transaction().authority().map(|authority| authority.receipt_namespace)", "None"),
            ("the ordering authority names the queue's receipt namespace",
             "namespace: self.origin.receipt_namespace(),", "namespace: None,"),
            ("the staged transaction binds its scoped waiter before application",
             "namespace: tx.receipt_namespace(),", "namespace,"),
            ("the staged transaction binds its scoped waiter before application",
             "admission: tx.write_admission().map(|admission| admission.encoded()),", "admission: None,"),
            ("the staged transaction binds its scoped waiter before application",
             "body: || tx.recorded_form(request),", "body: || tx.recorded_request().cloned(),"),
            ("the staged transaction binds its scoped waiter before application",
             "&waiter.request, waiter.origin.receipt_namespace()", "&waiter.request, None"),
            ("the staged transaction binds its scoped waiter before application",
             "AppliedGroup::new(receipts, full_evidence)", "AppliedGroup::new(receipts, None)"),
            ("the logged handoff returns every waiter unless the acknowledged interval matches",
             "accepted.confirms(writer_epoch, through, waiters.len())", "true"),
            ("the waiter count is checked against the issued epoch and exact end",
             "self.batch.confirms(writer.epoch, through, count)", "self.batch.confirms(writer.epoch, through, 1)"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_a_sought_key_holds_the_versions_that_a_decision_judges(self):
        for law, original, replacement in (
            ("a seek that is brought forward keeps the versions that a fresh one keeps",
             "if let Some(versions) = seek { *history = visible::seen(std::mem::take(history), versions.window()); }",
             ""),
            ("a seek that is brought forward keeps the versions that a fresh one keeps",
             "Some(versions) => visible::seen(history.clone(), versions.window()),",
             "Some(_) => history.clone(),"),
            ("a decision reads of each sought key the versions that it judges",
             "let versions = SeekVersions::decided_on(table, at.system_time);",
             "let versions = SeekVersions::VisibleWithin(rtdb_typed::filter::ValidSelect::At(at.system_time.0));"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_a_second_opening_of_a_birth_makes_the_checks_of_the_first(self):
        for law, original, mutant in (
            ("the first record of a continuing segment is its boundary cut or a fork's genesis",
             "matches!(first.genesis, Some(rtdb_tx::log_entry::GenesisAppend::Forked { .. }))", "first.genesis.is_some()"),
            ("a birth's basis is checked at every open until its first record lands",
             "if through == opened {\n            self.check_root_basis", "if clean_cold {\n            self.check_root_basis"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_a_writer_that_waits_for_room_hears_the_command_that_ends_it(self):
        waits = "a wait for room ends when the writer is asked to leave, and an append that finds room goes on"
        asks = "every command that ends the writer asks it to leave before it is sent"
        for law, original, mutant in (
            (waits, "() = self.asked() => Err(AttemptError::BeforeAppend(withdrawn())),", ""),
            (waits, "biased;", ""),
            (asks, "Control::FenceForMove(self.leave.ask(), basis, reply)", "Control::FenceForMove(LeaveAsks::default().ask(), basis, reply)"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))
        for original, mutant in (
            ("self.leave.room(self.db_log.ready()).await", "{ self.db_log.ready().await; Ok(()) }"),
            ("self.leave.room(self.seat.writer.ready()).await.map_err(DeadlineAppendFailure::Unsent)?;", "self.seat.writer.ready().await; {}"),
        ):
            self.check_forbidden_replacements(
                "group-commit", "the writer waits for room only through its leave signal", original, (mutant,))

    def test_a_burst_keeps_several_batches_in_flight_and_settles_a_failure_behind_it_once(self):
        shell = "group-commit"
        for law, original, replacement in (
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             'let InFlight { waiters, writer_epoch, sent_at, through, .. } = flight.pop_front().expect("the batch that landed");',
             'let InFlight { waiters, writer_epoch, sent_at, through, .. } = flight.pop_back().expect("the batch that landed");'),
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             "flight.push_back(InFlight { waiters, writer_epoch, sent, sent_at, through, bytes: encoded_group_bytes });",
             "flight.push_front(InFlight { waiters, writer_epoch, sent, sent_at, through, bytes: encoded_group_bytes });"),
            ("a send the seat refuses Busy claims nothing and is sent again first, in position order",
             "Sending::Busy(batch) => {\n                    stage.on_send_busy(waiters, batch, !flight.is_empty(), &mut unclaimed);",
             "Sending::Busy(batch) => {\n                    stage.on_send_busy(waiters, batch, false, &mut unclaimed);"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "stage.can_dispatch(flight.len(), pipeline_depth, flight.back().is_some_and(|batch|", "stage.can_dispatch(0, pipeline_depth, flight.back().is_some_and(|batch|"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "capacity.can_dispatch(flight.len(), flight_bytes(&flight))", "true"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "for batch in again.into_iter().rev() {", "for batch in again {"),
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             "LoggedGroup::confirm(writer_epoch, accepted, waiters, through)", "LoggedGroup::confirm(writer_epoch, other, waiters, through)"),
            ("a send the seat refuses Busy claims nothing and is sent again first, in position order",
             "time.settled(sent_at, landed_at);\n        stage.on_landing(flight.len());",
             "time.settled(sent_at, landed_at);\n        stage.on_landing(0);"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "flight.back().is_some_and(|batch| batch.sent.holds)", "flight.back().is_some_and(|_| false)"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "if batch.row_deadlines.is_some() && !flight.is_empty() {", "if false {"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "\n            return Sending::Sent(Sent { holds: true, landed: Box::pin(landed) });",
             "return Sending::Sent(Sent { holds: false, landed: Box::pin(landed) });"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "let holds = pending.holds();", "let holds = false;"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "filter_map(|frame| frame.write.witness_ceiling).min()", "filter_map(|frame| frame.write.witness_ceiling).max()"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "AppendFailed::Unknown(_) => Ended::MayHold,", "AppendFailed::Unknown(_) => Ended::Absent,"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "sends_again(&ends, wall_ahead.is_some(), *resent, stage.is_stopped())", "sends_again(&ends, wall_ahead.is_some(), false, stage.is_stopped())"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "error: AttemptError::SegmentLog(SegmentLogError::Refused), .. } => Ended::Spent,", "error: AttemptError::SegmentLog(SegmentLogError::Refused), .. } => Ended::Absent,"),
            ("a write behind an unknown failure is answered unknown, never withdrawn",
             "OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),",
             "OutcomeEffect::MayHaveApplied => withdrawn(),"),
            ("a write behind an unknown failure is answered unknown, never withdrawn",
             "OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),",
             "OutcomeEffect::MayHaveApplied => failed.into_error().into_anomaly(),"),
            ("an unknown failure stops a batch and never leaves it refused",
             "Failure::Unknown(error) => self.settle(Reply::Unknown, cause, error),",
             "Failure::Unknown(error) => self.settle(Reply::Refused, cause, error),"),
            ("unknown on any group, or a failure after a group committed, is unknown for the whole batch",
             "let _ = prefix.observe_all();",
             "return Err(AppendFailure::of(error));\n                }"),
            ("only a definite refusal other than equivocation leaves a batch to be sent again",
             "WriteError::Definite(Refusal::Equivocated { .. }) => send_step::Failed::Equivocated,",
             "WriteError::Definite(Refusal::Equivocated { .. }) => send_step::Failed::Refused,"),
            ("a deferred suffix holds the pipeline and refills after the oldest outcome before draining for a roll",
             "let holds = !deferred.is_empty();", "let holds = false;"),
            ("a busy initial send defers behind claimed groups without waiting for the capability",
             "deferred.extend(groups.by_ref());", "seat.writer.ready().await; deferred.extend(groups.by_ref());"),
            ("a busy bound group delivers the oldest pending group before waiting for a capability",
             "() = &mut stops => {", "() = std::future::pending() => {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            "seat-roll", "an append in flight shares the capability until its outcome returns, so a roll or withdrawal waits for it",
            "stand.retain_verified(guard.claim);", ("",),
        )
        self.check_rejected_replacements(
            "seat-roll", "an append in flight shares the capability until its outcome returns, so a roll or withdrawal waits for it",
            "self.stand.mark_unknown_claim(self.claim);",
            ("",),
        )
        self.check_rejected_replacements(
            "seat-roll", "an append in flight shares the capability until its outcome returns, so a roll or withdrawal waits for it",
            "Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;\n        self.send_on(held, at, Claimed::raw(records), kind, None, verifier).await",
            ("Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;\n        drop(held);\n        self.send(at, records, kind)",),
        )

    def test_claimed_wal_work_starts_before_fifo_observation(self):
        law = "each claimed submit starts a cancellable WAL task before ordered observation and a lost task is unknown"
        for original, replacement in (
            ("drop(ticket);\n        let holds = pending.holds();", "ticket.unwrap().unsent();\n        let holds = pending.holds();"),
            ("let task = drive_claim(pending.complete());", "let task = async move { drive_claim(pending.complete()).await };"),
            ("fn drive_claim<T: Send", "async fn drive_claim<T: Send"),
            ("AbortOnDropHandle::new(tokio::spawn(work))", "tokio::spawn(work)"),
            ("task.await.map_err(|_| AppendFailure::Unknown(SegmentLogError::Unavailable))",
             "task.await.map_err(|_| AppendFailure::Definite(SegmentLogError::Unavailable))"),
            ("completion_to_observation_us = completed.observation_delay()", "completion_to_observation_us = Duration::ZERO"),
            ("completed.observe()", "Ok((Lsn(through), None))"),
            ("Err(AppendFailure::Unknown(error)) => return Err(AppendFailed::Unknown(AttemptError::MayHold(error))),",
             "Err(AppendFailure::Unknown(error)) => return Err(AppendFailed::Definite { error, batch: Box::new(batch) }),"),
            ("Err(AppendFailure::Unknown(error)) => return Sending::Refused(AttemptError::MayHold(error), batch),",
             "Err(AppendFailure::Unknown(error)) => return Sending::Refused(AttemptError::SegmentLog(error), batch),"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_row_deadlines_group_with_neighbours_and_settle_each_keeper_append(self):
        for law, original, replacement in (
            ("the contiguous order and size bound group queue records regardless of deadline transitions",
             "MAX_GROUP_BYTES, Append::stamp, |item| item.estimated_cost().0",
             "MAX_GROUP_BYTES, Append::stamp, |item| if row_deadlines::reserves(&item.write) { u64::MAX } else { item.estimated_cost().0 }"),
            ("the contiguous order and size bound group queue records regardless of deadline transitions",
             "&mut staged, capacity, MAX_GROUP_BYTES, Append::stamp", "&mut staged, usize::MAX, MAX_GROUP_BYTES, Append::stamp"),
            ("deadline transitions fold in group order over the prior write's roots",
             "edits.stage(&index, roots, &mut timers, &mut refired, &mut ended)", "edits.stage(&index, before, &mut timers, &mut refired, &mut ended)"),
            ("each exact keeper group settles before the next, and a partial append reports Unknown",
             "if after_prefix { error.after_prefix() } else { error }", "error"),
            ("an arming is published before its exact keeper group and ended slots are forgotten after settlement",
             "reporter.arm_row_deadline(self.reported.0, timer).await", "Ok(())"),
            ("an arming is published before its exact keeper group and ended slots are forgotten after settlement",
             "settle_reservation(&self.log, Some((seat, self.append))).await?;", ""),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))
        for original, replacement in (
            ("crate::HistoryRead::Lost(loss) => return Err(loss.into_refusal()),", "crate::HistoryRead::Lost(_) => return Err(Refusal::Busy),"),
            ("append.at.0, seal.last.0, commitment", "append.at.0, append.at.0, commitment"),
            ("else { seal.plain_root }", "else { commit }"),
            ("|| segment_end.is_some_and(|end| seal.last > end)", ""),
            ("|| VerifiedSeal::verify(&segment.genesis, &seal).is_err()", ""),
        ):
            self.check_rejected_replacements(
                "row-deadline-head", "settling a row append verifies the end and whole authenticated group before selecting new roots",
                original, (replacement,),
            )

    def test_settlement_survives_each_await_and_requires_the_entire_roll(self):
        for law, original, replacement in (
            ("the placed append updates the witness at the acknowledged end and checks that end",
             "|packets| Self::remaining(packets).is_some()", "|_| true"),
            ("the sending seat admits the verified head before acknowledgement",
             "seat.settle_prepared(&packets, &self.records, self.witness_ceiling)", "Ok(self.records.last().unwrap().0)"),
            ("the sending seat admits the verified head before acknowledgement",
             "cut, head, frames, tail, records.as_slice(),",
             "cut, through, frames, tail, records.as_slice(),"),
            ("the placed append updates the witness at the acknowledged end and checks that end",
             "PacketSettlement::settled_end(packets, records, ceiling)", "packets.last().map(PacketSettlement::end)"),
            ("the placed append updates the witness at the acknowledged end and checks that end",
             "self.require_sending_authority(packets, self.stand())?;", ""),
            ("the placed append updates the witness at the acknowledged end and checks that end",
             "end <= cut", "end.0 <= cut.0 + 1"),
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "prior.require_authority(&self.seat)", "Ok(())"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_reserved_keeper_groups_use_their_own_acknowledged_witness(self):
        for law, original, replacement in (
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "self.seat.require_settlement(std::slice::from_ref(packet))",
             "Ok(())"),
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "let packet = prior.observe(observation).map_err(|error| {", "let packet = observation.observe();"),
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "let sending = cancel_guard.stand.insert(stand);", "let sending = stand;"),
            ("the reserved append retains every packet through settlement",
             "max_wall_us, &mut landed, &mut cancel_guard",
             "max_wall_us, &mut SettlementPrefix::default(), &mut cancel_guard"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_prepared_time_is_private_and_bound_to_the_live_stand(self):
        for law, original, replacement in (
            ("one closed group shares a fresh witness only in its writer epoch and opening, and never a consumed stamp",
             "member_step::Challenge::Prepared(witnessed)", "member_step::Challenge::Ordered(witnessed)"),
            ("one closed group shares a fresh witness only in its writer epoch and opening, and never a consumed stamp",
             "*generation == writer.pipeline.generation()", "true"),
            ("one closed group shares a fresh witness only in its writer epoch and opening, and never a consumed stamp",
             "stand.same_opening(&time.stand).then", "true.then"),
            ("one closed group shares a fresh witness only in its writer epoch and opening, and never a consumed stamp",
             "seat.stand().same_opening(&stand).then", "true.then"),
            ("one closed group shares a fresh witness only in its writer epoch and opening, and never a consumed stamp",
             "rtdb_tx::time_window::TimeWindow::of(request).not_before.is_some(),", "false,"),
            ("prepared time is checked against its live stand and retained clock",
             "!stand.matches_opening(&sample.opening)", "false"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (replacement,))

    def test_side_refresh_preserves_keys_witnesses_and_priority(self):
        cohort = "a single closed refresh round clears witnesses and keeps each repair with its request"
        keys = "same-key retries wait for their leader and a pinned tail closes bypass"
        drain = "a hard barrier closes intake while resident refreshes drain before burst exit"
        priority = "ready refreshes outrank channel intake and only batchable writes can pass"
        for law, original, replacement in (
            (cohort, "prepared.witness = None;", ""),
            (cohort, "let work = without_witness(work);", ""),
            (cohort, "self.active.is_some() || self.pending.is_empty()", "self.pending.is_empty()"),
            (cohort, "work.refresh(snapshot, cohort, partial, wall.as_ref(), features, buffers, memory).await.ok()", "None"),
            (cohort, "work.preparation = work.preparation.after_refresh(work.prefetched.is_some());", ""),
            (cohort, ".buffered(remaining).ready_chunks(remaining)", ".buffer_unordered(remaining).chunks(remaining)"),
            (keys, "side.blocked_keys.contains_key(&key)", "false"),
            (keys, "deferred.blocked_keys.contains(&key)", "false"),
            (keys, "deferred.blocked_keys.insert(work.key());", ""),
            (keys, "deferred.missed.push((work, repair));", "deferred.missed.push((work, None));"),
            (keys, "queued.extend(retries);", ""),
            (drain, "staged.is_empty() && side.is_empty()", "staged.is_empty()"),
            (drain, "barrier.is_none() && side.held.is_empty()", "barrier.is_none()"),
            (drain, ".full() && database.takes_group()", ".full()"),
            (drain, "time.stage(clock.now() - deciding, 0);", "time.stage(clock.now() - deciding, 1);"),
            (drain, "queued = side.ready(), if stage.allows_intake()", "queued = side.ready(), if limit > 0"),
            (priority, "barrier.is_none() && !side.has_priority()", "barrier.is_none()"),
            (priority, "!job.batches.is_empty()", "false"),
            (priority, "work.preparation != Preparation::Pinned && work.request.publication_live_until().is_none()", "true"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_writer_preparation_reentry(self):
        for law, original, replacement in (
            ("caller and refresh use the same authority and read budget",
             "ordinary, self.request.publication_live_until().is_some(), self.request.fence_read_count().is_some(),",
             "ordinary, false, false,"),
            ("caller and refresh use the same authority and read budget",
             "witness_time::receipt_absent(durable.receipt(self.request.anchor, namespace.as_ref(), self.request.key.as_bytes()))",
             "witness_time::receipt_absent(durable.receipt(self.request.anchor, None, self.request.key.as_bytes()))"),
            ("caller and refresh use the same authority and read budget",
             "let mut admission = Admission::read(memory)?;\n        let authority = self.origin.transaction().authority();", "let authority = None;"),
            ("refresh binds repair to the snapshot and validates the receipt key",
             "if p.mark == snapshot.mark", "if true"),
            ("refresh binds repair to the snapshot and validates the receipt key",
             "set.cut() == snapshot.acknowledged_cut() && set.contains(&key)", "set.cut() == snapshot.acknowledged_cut()"),
            ("only the actor takes the next barrier and a blocking cut stops fresh intake",
             "self.upload.as_ref().map(|cut| cut.blocks_intake(cut.is_finished()))", "self.upload.as_ref().map(|_| false)"),
            ("the last retention search and completed cut phases stop fresh intake",
             "Self::Files { task, .. } => task.is_finished(),", "Self::Files { .. } => false,"),
            ("the last retention search and completed cut phases stop fresh intake",
             "Self::Checkpoint { task, .. } => task.is_finished(),",
             "Self::Checkpoint { .. } => false,"),
            ("the last retention search and completed cut phases stop fresh intake",
             "checkpoint_intake(attempt, DROP_ATTEMPTS, step)", "checkpoint_intake(0, DROP_ATTEMPTS, step)"),
            ("the last retention search and completed cut phases stop fresh intake",
             "CutWork::Retention(_) => CheckpointWork::Retention,", "CutWork::Retention(_) => CheckpointWork::Image,"),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "|| prepared.durable.cut() != durable.cut()", ""),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "decisions.push(GroupDecision::Missed(None));", "break;"),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "if missed && preparation == Preparation::Pinned", "if false"),
            ("a missing round yields its own read credit without staging a grant",
             "decisions.push(GroupDecision::Missed(repair));", "break;"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_group_reply_requires_the_original_occurrence(self):
        law = "fresh replies require the original database key and mapped waiter position"
        for original, mutant in (
            ("receipts.only(key, position)", "receipts.only(key, Lsn(1))"),
            ("for work in waiters {\n            let key = work.key();\n            let result = answers.answer(&key.key)",
             "for work in waiters.into_iter().skip(1) {\n            let key = work.key();\n            let result = answers.answer(&key.key)"),
            ("answers.answer(&key.key)", "answers.answer(&key.key).and(None)"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))
        law = "an applied answer is an original receipt of this database at an entry of the released group"
        for original, mutant in (
            ("self.receipts, self.released.database().0, self.released.offset(), position.0, key,",
             "self.receipts, self.released.database().0, 0, position.0, key,"),
            ("self.receipts, self.released.database().0, self.released.offset(), position.0, key,",
             "self.receipts, [0; 16], self.released.offset(), position.0, key,"),
            ("VecDeque::from(self.receipts), first.0, end.0, self.released.database().0, self.released.offset(),",
             "VecDeque::from(self.receipts), end.0, end.0, self.released.database().0, self.released.offset(),"),
            ("VecDeque::from(self.receipts), first.0, end.0, self.released.database().0, self.released.offset(),",
             "VecDeque::from(self.receipts), first.0, end.0, [0; 16], self.released.offset(),"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

        self.check_rejected_replacements(
            "group-commit", "serial transaction answers only its original applied occurrence",
            "submission::applied_receipt(&request.key, original, receipts).map_err(Anomaly::with_prior_use_unknown)?",
            ("receipts.into_iter().next().ok_or_else(missing_receipt)?",))
        self.check_rejected_replacements(
            "group-commit", "a burst takes a further group only if the writer takes one",
            'if !database.takes_group() { break "family_erase"; }', ("",))
        self.check_rejected_replacements(
            "group-commit", "a waiting family resolution closes intake until the writer is settled",
            "self.erasure_reader.reading().is_none_or(|read| read.erasures().has_unresolved()), self.settled_prefix().is_ok(),",
            ("false, self.settled_prefix().is_ok(),", "self.erasure_reader.reading().is_none_or(|read| read.erasures().has_unresolved()), true,"))
        self.check_rejected_replacements(
            "group-commit", "a writer reads the census fence only after the head names it",
            "Seat::leased(&log, &observed, writer, tail,", ("Seat::new(writer, tail,",))
        self.check_rejected_replacements(
            "group-commit", "every census moment that a writer grants lies at or above the fence",
            "Ok(witnessed.max(writer.census_floor()))", ("Ok(witnessed)", "Ok(witnessed.max(writer.pipeline.meta().census_floor()))"))
        self.check_rejected_replacements(
            "group-commit", "a burst that drained resolves the family erase it met",
            "pending.is_none() && Box::pin(database.erasure_work().resolve_after_burst()).await", ("pending.is_none()",))
        self.check_rejected_replacements(
            "group-commit", "a family resolution takes its position only behind every write in flight",
            "let authority = self.database.settled_prefix()?.authority;\n        self.database.erasure().require_predecessor_told().await?;",
            ("let authority = self.database.authority()?;\n        self.database.erasure().require_predecessor_told().await?;",))
        self.check_rejected_replacements(
            "group-commit", "a section record of its own takes its position only behind every write in flight",
            "// no position and leaves the writes in flight to land.\n        self.database.require_settled_epoch(writer_epoch)?;\n",
            ("// no position and leaves the writes in flight to land.\n",))
        self.check_rejected_replacements(
            "group-commit", "an authority kept past a separate record is opened again",
            "&& authority.next != front.write.at", ("&& authority.next > front.write.at",))
        self.check_rejected_replacements(
            "group-commit", "serial resolution uses the staged physical position",
            "self.commit_one(authority, write).await?;\n                submission::applied_receipt(&key.key, position, receipts)",
            ("self.commit_one(authority, write).await?;\n                receipts.into_iter().next().ok_or_else(missing_receipt)",))
        self.check_rejected_replacements(
            "group-commit", "serial router uses the staged physical position",
            "self.commit_one(authority, write).await?;\n        submission::applied_receipt(&key.key, position, receipts)",
            ("self.commit_one(authority, write).await?;\n        receipts.into_iter().next().ok_or_else(missing_receipt)",))

    def test_group_commit_of_queued_writes_at_home_and_at_a_shard_writer(self):
        shell = "group-commit"
        for law, original, replacement in (
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "Ok(reads) => work.prefetched = Some(reads),", "Ok(_) => {},"),
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "let Some(snapshot) = self.snapshot.borrow().clone() else { return Ok(work) };",
             "let Some(snapshot) = None else { return Ok(work) };"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "let touched = reads.touched(mark.position, &written);", "let touched = BTreeSet::new();"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "    stale.extend(keys.into_iter().filter(|key| !reads.contains(key)));\n", ""),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "pipeline.staged_since(mark)", "Some((Vec::new(), Vec::new()))"),
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "if work.batchable() {", "if work.batchable() && work.origin.scope().is_none() {"),
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "if self.input.is_closed() {", "if false {"),
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "() = self.input.closed() => return Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),",
             "() = self.input.closed() => return Err(self.unsent(asked::Asked::Write)),"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "let mut complete = reads.rebase(cut, fresh)?;", "let mut complete = reads;"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "missing = more;", "missing = BTreeSet::new();"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "if !missing.is_empty() || replay.is_some()", "if replay.is_some()"),
            ("the writer joins each owned read task and cancels it on drop",
             "AbortOnDropHandle::new(tokio::spawn(read)).await", "tokio::spawn(read).await"),
            ("the overlay brings touched reads forward from the contiguous staged decisions under the head's erasures",
             "let mut stale = reads.bring_forward(touched, &staged, cut, head.snapshot().lineage_erasures(), admission)?;",
             "let mut stale = touched;"),
            ("the same contiguous decisions provide their footprints and events, across acknowledgement",
             "self.conflicts.retained_interval(mark, self.predecessor().basis.position())", "self.conflicts.retained_interval(mark, self.durable.cut().basis.position())"),
            ("replacing the representation of the acknowledged prefix preserves the snapshot generation",
             "self.durable.rebase(head)", "self.next_generation(); self.durable.rebase(head)"),
            ("a new range or seek identity needs the retained snapshot point history",
             "let Some(history) = points.get(&(table.clone(), event.iid)) else { return Ok(false); };",
             "let history = &Vec::new();"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "if staged.iter().any(|write| !write.index_changes().is_empty() || write.renews_tables()) {",
             "if staged.iter().any(|write| write.renews_tables()) {"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "for event in &rows { charge.event(event)?; }\n                                history.append(&mut rows);\n                            }\n                        }\n                        ForwardEvents::Shared(all) => {\n                            for event in all.iter().filter(|event| event.iid == *iid) {", "for event in &rows { charge.event(event)?; }\n                                history.append(&mut rows);\n                            }\n                        }\n                        ForwardEvents::Shared(all) => {\n                            for event in all.iter() {"),
            ("a snapshot's reads are brought forward only while the head is the snapshot plus every decision staged on it",
             "kept_run::required_count(mark.generation == self.generation, mark.position, through)?",
             "kept_run::required_count(true, mark.position, through)?"),
            ("a snapshot's reads are brought forward only while the head is the snapshot plus every decision staged on it",
             "kept_run::suffix_start(end, count)?", "kept_run::suffix_start(end, count.min(end))?"),
            ("a snapshot's reads are brought forward only while the head is the snapshot plus every decision staged on it",
             "run.finish(through, history)", "Some(history)"),
            ("every staged decision records what it wrote",
             "        self.written.push_back(WrittenDecision { footprint, write, bytes });\n", ""),
            ("every staged decision records what it wrote",
             "self.written.pop_front()", "self.written.pop_back()"),
            ("the installed candidate follows every decided position and fits the available staging room",
             "if prepared.write().retained_batch_bytes() > staging_room { return Ok(None); }", ""),
            ("staging a decided candidate records its footprint and write in the conflict window",
             "footprint.as_ref().map(ReadFootprint::position)", "None"),
            ("staging a decided candidate records its footprint and write in the conflict window",
             "if let Some(request) = request { request.decide_append(); }", ""),
            ("the installed candidate follows every decided position and fits the available staging room",
             "self.is_deciding(&identity) || !self.conflicts.admit_conflict_window", "!self.conflicts.admit_conflict_window"),
            ("the installed candidate follows every decided position and fits the available staging room",
             "self.require_after_decided(context.frame.position.0)?;\n        let frame = context.frame;", "let frame = context.frame;"),
            ("the installed candidate follows every decided position and fits the available staging room",
             "self.require_after_decided(context.frame.position.0)?;\n        let Some(moved)", "let Some(moved)"),
            ("the installed candidate follows every decided position and fits the available staging room",
             "        staging_room.require(prepared.write().retained_batch_bytes())?;\n", ""),
            ("a withdrawal, a recovered or folded record, new lineage erasures and any other change to the durable head end the snapshot generation",
             "self.end_generation_and_withdraw_from(0)",
             "Vec::new()"),
            ("a fresh conflict window starts at generation zero in a fresh random incarnation",
             "incarnation,\n                generation: 0,", "incarnation: [0; 16],\n                generation: 0,"),
            ("each speculation draws a fresh random incarnation for its conflict window",
             "conflicts: ConflictWindow::new(incarnation),", "conflicts: ConflictWindow::new([0; 16]),"),
            ("a failure the writer recovers from once, after every batch behind it was answered",
             "let error = failed_behind(failed);\n            for work in later {", "for work in later {"),
            ("a prefetched key is touched where a later write meets it, and a read at the cut's time by any write",
             "if range.valid_at().is_none() || written.iter()", "if written.iter()"),
            ("a prefetched key is touched where a later write meets it, and a read at the cut's time by any write",
             "for pos in self.batch_times.keys().filter(|pos| **pos > snapshot) {",
             "for pos in self.batch_times.keys().filter(|pos| **pos > snapshot + 1) {"),
            ("a range or seek is touched by a put in its bounds or a write of an entity it holds",
             "\n                || held.iter().any(|(_, events)| events.iter().any(|event| touch.names(&event.iid)))", ""),
            ("a prefetched key is touched where a later write meets it, and a read at the cut's time by any write",
             "for (table, range) in self.counts.keys() {\n            if range.valid_at().is_none() || written", "for (table, range) in self.counts.keys() {\n            if written"),
            ("the conflict index records a write under its table, each of its rows and each receipt",
             "held.marks.record(reach, pos);", "if reach.whole { held.marks.record(reach, pos); }"),
            ("the conflict index records a write under its table, each of its rows and each receipt",
             "for header in batch.headers() { self.receipts.entry(header.iid).or_default().record(pos); }", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_resumed_home_grants_above_the_log_under_a_later_epoch(self):
        shell = "home-resume"
        for law, original, replacement in (
            ("home's sequencer grants from its last version's successor",
             "Sequencer { last }", "Sequencer { last: Version(0) }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_write_window_is_judged_at_its_grant(self):
        # RTDB.Writer.Window laws.
        shell = "write-kinds"
        for law, original, replacement in (
            ("a write whose not_before the window instant has not reached is not yet, with no decision",
             "crate::time_window::check_not_before(not_before, now)\n    {", "crate::time_window::check_not_before(not_before, Timestamp::MAX)\n    {"),
            ("SHARD-v2 §6 and R127 write decisions use grant time and validations use observed head time",
             "let decision_time = if validation { now.max(cut.system_time) } else { cut.system_time };", "let decision_time = now;"),
            ("a deadline is judged at the decision's time, expired at or past it",
             "}).fit(time) == crate::time_window::WindowFit::Late", "}).fit(sample) == crate::time_window::WindowFit::Late"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_flush_table_preparation_and_ordered_validation(self):
        naming = "a remasked flush binds its table witnesses before naming every keyring and encoding entries"
        commit = "only the matching cut, catalog, erase mark and an unexpired upload lease admit a prepared table group"
        for law, original, replacement in (
            (naming, "Some(&erase) => record.absorbing(erase)?,", "Some(_) => record,"),
            (naming, "for keys in uploaded.keys {", "for keys in uploaded.keys.into_iter().skip(1) {"),
            (naming, "FileRecords::of(uploaded.publications)?.claimed(uploaded.claim)", "FileRecords::of(uploaded.publications)?.claimed(Claim { expires: 0, ..uploaded.claim })"),
            (commit, "let files = if absorbed.is_empty()", "let files = if true"),
            (commit, "pending.tip == cut.tip && ", ""),
            (commit, "Arc::ptr_eq(&pending.meta, &cut.meta)", "true"),
            (commit, "Arc::ptr_eq(state.transactions.head().catalog(), &catalog)", "true"),
            (commit, "self.database.erasure_reader.reading().is_some_and(|read| *read.mark() == erase)", "true"),
        ):
            self.check_rejected_replacements("shard-flush-erasure", law, original, (replacement,))

    def test_held_copy_preparation_preserves_closed_units_attempt_identity_and_removal_charges(self):
        identity = "the plan and each write use the same preparation mark and its unit"
        arm = "an alternative or held copy guard blocks preparation and every erase contributes its closing units"
        take = "each prepared copy bears the attempt mark and a closed hold excludes the whole captured version"
        mark = "the preparation mark binds the member request writer epoch and durable position"
        size = "copy charges count the image and each unit and sum without wrapping"
        plan = "the plan reserves the final removal and charges each distinct key once for all its units"
        for law, original, replacement in (
            (identity, "UnitDigest::of(&mark).0", "UnitDigest::of(&[]).0"),
            (identity, "Copies::of(&request, mark)", "Copies::of(&request, Vec::new())"),
            (arm, "request.guards_held_copies()", "false"),
            (arm, "submit.selected_ops(Branch::Alternative).is_some()", "false"),
            (arm, "let closing = erases.iter().flat_map", "let closing = erases.iter().skip(1).flat_map"),
            (take, "copy.units.insert(self.mark.clone());", ""),
            (take, "copies.iter().any(|copy| self.takes_back(copy))", "copies.iter().all(|copy| self.takes_back(copy))"),
            (take, "is_held_unit(unit), self.closing.contains(unit)", "is_held_unit(unit), false"),
            (mark, ".chain_update(request.logical_sha256()?)", ""),
            (mark, ".chain_update(self.database.authority()?.epoch.0.to_be_bytes())", ""),
            (mark, ".chain_update(self.database.durable_transactions()?.head().cut().basis.position().to_be_bytes())", ""),
            (size, "held_copies_step::unit_bytes(unit.len() as u64)", "unit.len() as u64"),
            (size, "held_copies_step::copy_bytes(image as u64, units)", "held_copies_step::copy_bytes(0, units)"),
            (plan, "(0u64, 1usize)", "(0u64, 0usize)"),
            (plan, "seen.insert(copy.key()), copy_removal_subjects(&copy)", "false, copy_removal_subjects(&copy)"),
            (plan, "held_copies_step::removal_subjects(copy.units.len())", "held_copies_step::removal_subjects(0)"),
        ):
            self.check_rejected_replacements("held-copy-subject-erase", law, original, (replacement,))

    def test_held_copy_writes_and_removals_stop_at_the_first_unresolved_part(self):
        drain = "the last version drains every remaining copy with the request custody dependency before claiming success"
        refusal = "only an erased unit ends preparation without returning the refusal"
        report = "unfinished copy cleanup returns the removal failure even after reporting the due"
        remove = "each removal uses the next durable part and retires staged keys before refreshing the owed ledger and publishing"
        for law, original, replacement in (
            (drain, "held_copies_step::is_last(index, versions.len())", "false"),
            (drain, "while erasure_step::write_copy_part(", "if erasure_step::write_copy_part("),
            (drain, "waiting = left;", "waiting.clear();"),
            (drain, "part = held_copies_step::next_part(part);", ""),
            (refusal, "Err(refused) => Err(refused)", "Err(_) => Ok(None)"),
            (report, "self.database.erasure().report_due().await;\n        removed",
             "self.database.erasure().report_due().await;\n        Ok(())"),
            (remove, "self.finish_owed_erasure().await?;", ""),
            (remove, "erasure_step::resolution_part_matches(next, part)", "true"),
            (remove, "unit: open.unit, part, work", "unit: open.unit, part: 0, work"),
            (remove, "self.database.retire_staged_payload_keys().await?;", ""),
            (remove, "self.database.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await?;", ""),
            (remove, "self.refresh_ledgers_now().await?;", ""),
            (remove, "next = Some(held_copies_step::next_part(part));", "next = None;"),
        ):
            self.check_rejected_replacements("held-copy-subject-erase", law, original, (replacement,))

    def test_silent_ledger_comparison_uses_the_own_read_and_told_cut(self):
        read = "silent ledger comparison checks the newest own entry before attempting to restore the mark"
        candidate = "the silent ledger candidate uses the catalog erases with the recorded birth and the told cut"
        for law, original, replacement in (
            (read, "decision::silent_erase(self.newest_read_entry(),", "decision::silent_erase(None,"),
            (read, "self.told_entry().await?).is_none()", "self.told_entry().await?).is_some()"),
            (candidate, "head.catalog().last_erases().map(", "head.catalog().last_erases().skip(1).map("),
            (candidate, "self.born_at().await?.map(|born| born.0),", "Some(0),"),
            (candidate, "self.told_by_the_log()?, &named",
             "decision::told_before(DatabaseId::from_uuid(self.database.options.database), u64::MAX, None), &named"),
            (candidate, "self.told_by_the_log()?, &named", "self.told_by_the_log()?, &[]"),
        ):
            self.check_rejected_replacements("shard-flush-erasure", law, original, (replacement,))

    def test_flush_merges_and_applies_home_masking_marks(self):
        shell = "shard-flush-erasure"
        for law, original, replacement in (
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "rows.masking_erased(&self.meta.source_erasures(&self.erased), &self.memory)", "Ok(rows)"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "stream.require_aligned()?.own_lsn(frontier)?", "Lsn(frontier.0)"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "claim_log_tail(self.database, self.through, &keys)", "claim_log_tail(self.database, Lsn(self.frontier.0), &keys)"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "Ok((record.planned_under(&self.masked.0)?, objects))", "Ok((record, objects))"),
            ("a writer that replays the log owes its next root the erases past the oldest mark of the publications that no root names",
             "{ self.erasure_work().masked_under(&mark); }", "{ self.erasure_work().masked_under(&LedgerMark::empty()); }"),
            ("replay keeps the oldest mark of the publications that no root names, and none where one states none",
             "let masked = masked.unwrap_or_else(LedgerMark::empty);", "let Some(masked) = masked else { return };"),
            ("replay keeps the oldest mark of the publications that no root names, and none where one states none",
             "Some(held) => held.earliest(&masked),", "Some(_) => masked,"),
            ("replay keeps the oldest mark of the publications that no root names, and none where one states none",
             "let masked = publication.masked().cloned();", "let masked = self.unrooted_mark().cloned();"),
            ("a parked root takes the masking mark of the erases below it",
             "image.publish(covered, told, end,", "image.publish(covered, since_told, end,"),
            ("every new root of a writer takes the masking mark of the erases below it",
             "require_told_root(told, covered.database(), covered.through())?;\n",
             ""),
            ("an owed erase is finished before a root chooses its sketch drops",
             "self.database.erasure_work().finish_owed_erasure().await?;\n        self.database.erasure_work().refresh_ledgers_now().await?;\n        let tables",
             "self.database.erasure_work().refresh_ledgers_now().await?;\n        let tables"),
            ("masked_under merges a mark into the database's unrooted mark by its earliest",
             "Some(unrooted) => unrooted.earliest(mark),", "Some(_) => mark.clone(),"),
            ("an erase needs masking past a mark iff its newest entry is above it",
             "newest_entry > masked_through", "newest_entry > masked_through && false"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "erasure.refresh_ledgers_now().await?;\n        erasure.resolve_family_erasures().await?;",
             "erasure.resolve_family_erasures().await?;"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "erasure.refresh_ledgers_now().await?;\n        erasure.resolve_family_erasures().await?;",
             "erasure.refresh_ledgers_now().await?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_pinned_read_holds_the_floors_and_pin_cut_exists_for_every_shard_count(self):
        shell = "pin-floor"
        floor = "a flush's history floor never rises above the lowest pinned read's time (SHARD-v2 ix-interface 2)"
        horizon = "a compaction's horizon never rises above the lowest pinned read's time"
        self.check_rejected_replacements(
            shell, floor, "held_time(history.read_floor().0, lane_time.map(|time| time.0), pin, None)",
            ("held_time(history.read_floor().0, lane_time.map(|time| time.0), None, None)", "held_time(history.read_floor().0, None, pin, None)"))
        self.check_rejected_replacements(
            shell, horizon, "held_time(horizon.0, None, pin, None)", ("held_time(horizon.0, None, None, None)", "horizon.0"))
        self.check_forbidden_replacements(
            shell, "no pinned read's time raises a floor",
            "let pin = self.database.pinned_floor_time().map(|pin| pin.0);\n        // The prefix",
            ("let pin = self.database.pinned_floor_time().map(|pin| pin.0.max(horizon.0));\n        // The prefix",))
        self.check_rejected_replacements(
            shell, "a pin at one shard holds the head's time at the head and every time below it",
            "let time = if cut.basis.position() == at.0 { cut.system_time } else { Timestamp::MIN };",
            ("let time = cut.system_time;",
             "let time = if cut.basis.position() <= at.0 { cut.system_time } else { Timestamp::MIN };"))

    def test_a_new_hold_takes_the_verified_admission(self):
        self.check_rejected_replacements(
            "pin-floor", "a cursor pin takes the verified admission of a hold before its record",
            "if !admits_hold(after.0, time.unwrap_or(Timestamp::MIN).0, floor.position, read_floor.0) {",
            ("if time.unwrap_or(Timestamp::MIN) < read_floor {",
             "if !admits_hold(after.0, time.unwrap_or(Timestamp::MIN).0, 0, read_floor.0) {"))
        self.check_rejected_replacements(
            "writer-base-homes", "A named pin checks its local floor before appending the hold",
            "if !admits_hold(cut, time.0, floor.position, range.from.0) { return Err(basis_retired()); }",
            ("", "if !admits_hold(cut, time.0, 0, range.from.0) { return Err(basis_retired()); }"))

    def test_home_page_needs_the_requested_scope_the_checked_search_and_the_verified_owner(self):
        scope = "Home admits one table and window with the supplied owner hint and bounds idle evidence by applied"
        exact = "the Exact search narrows only around an admitted frame or a fully read half"
        timed = "the timed Home search propagates archive failures and aligned frame refusals"
        owner = "Home returns only a verified page from a live version under the log verifier"
        for law, original, replacement in (
            (scope, "selection.windows.len(), selection.tables.len()", "selection.windows.len(), 1"),
            (scope, "single_log_scope_owner(window, hint)?", "single_log_scope_owner(window, None)?"),
            (scope, "step::applied_top(through.0, applied.0)", "through.0"),
            (exact, "step::positions(1, end.0)", "step::positions(2, end.0)"),
            (exact, "step::middle(low, high)", "step::middle(high, low)"),
            (exact, "for at in middle..=high", "for at in middle..high"),
            (exact, "self.source.frame(&self.log, Lsn(at)).await?", "self.source.frame(&self.log, Lsn(at)).await.ok().flatten()"),
            (exact, "step::later(at, high)", "step::later(at, middle)"),
            (exact, "step::earlier(low, middle)", "step::earlier(low, high)"),
            (timed, "self.source.frame(&self.log, at).await?", "self.source.frame(&self.log, at).await.ok().flatten()"),
            (timed, "admit_aligned_frame(&frame)? else", "admit_aligned_frame(&frame).ok().flatten() else"),
            (owner, "home.check_not_undone(version.0)?;", ""),
            (owner, "Some(self.log.verifier.as_ref())", "None"),
        ):
            self.check_rejected_replacements("owner-single-log", law, original, (replacement,))

    def test_pins_carry_the_same_cursor_witness_and_refusal_into_the_checked_decisions(self):
        bounds = "only a checked feed cursor exempts a pin from the upper time bound"
        renewal = "a renewal keeps the first position only for the held time cursor and class"
        late = "a late pin retries only under a newer witness and distinguishes expiry from an earlier fence"
        refusal = "a refusal of an armed placement is definite only if the new head confirms the same key"
        basis = "a basis names this database and an admitted batch before its time is read"
        for law, original, replacement in (
            (bounds, "range.through.0, after.is_some()", "range.through.0, true"),
            (renewal, "(held.time.0, held.after)", "(held.time.0, after)"),
            (renewal, "(time.0, after), held.class == class", "(time.0, after), true"),
            (late, "let judged = meta.index().witnessed_lower();", "let judged = newest;"),
            (late, "backup_step::is_expiry(before.0, requested.0)", "true"),
            (refusal, "meta.arms_placements(transaction_key)", "false"),
            (refusal, "self.database.require_prefix()?.transactions.head().meta.pin_request_refused(transaction_key, None)",
             "meta.pin_request_refused(transaction_key, None)"),
            (refusal, "backup_step::is_definite(refused)", "true"),
            (basis, "basis.database_id() == self.database.database_id(), basis.position(), newest", "true, basis.position(), newest"),
            (basis, "basis.position(), newest)", "basis.position(), u64::MAX)"),
        ):
            self.check_rejected_replacements("pin-floor", law, original, (replacement,))

    def test_a_pin_is_judged_under_the_witness_of_its_own_record(self):
        for law, original, mutants in (
            ("a pin is judged under the witness that its record will carry",
             "let meta = self.database.head_under_next_witness()?;\n            let Some(rejection) = meta.pin_rejection(name, requested, settling)?",
             ("let meta = self.database.applied_head()?.meta;\n            let Some(rejection) = meta.pin_rejection(name, requested, settling)?",)),
            ("a feed pin that an earlier call set is not told as not applied when its next head cannot be read",
             "let next = self.database.head_under_next_witness().map_err(Anomaly::with_prior_use_unknown)?;",
             ("let next = self.database.head_under_next_witness()?;",)),
            ("a pin is judged under the witness that its record will carry",
             "let before = meta.placement_stands_until(name, requested, terms.settling);", ("let before = requested;", "let before = meta.placement_stands_until(name, expires, terms.settling);",)),
            ("a placement that its own record's witness has passed is not held, and stops no replay",
             "match judge(pin, self.pins.get(&name).copied(), refused, witnessed_lo) {",
             ("match judge(pin, self.pins.get(&name).copied(), refused, None) {",)),
            ("the next witness is the pending one, beside the folded one",
             "Some(lo) => meta.witnessed(Timestamp(lo.as_micros())), None => meta", ("_ => meta",)),
        ):
            self.check_rejected_replacements("pin-floor", law, original, mutants)

    def test_an_answer_that_appends_nothing_reads_the_log_first(self):
        shell = "pin-floor"
        window = "the window already in force is confirmed only by a writer that read the log"
        original = """self.refresh().await?;
        let writer_epoch = self.authority()?;
        if self.history_window()? == window { return Ok(()); }"""
        self.check_rejected_replacements(shell, window, original, (
            original.replace("self.refresh().await?;", ""),
            """if self.history_window()? == window { return Ok(()); }
        self.refresh().await?;
        let writer_epoch = self.authority()?;"""))
        held = """self.database.refresh().await?;
        self.database.authority()?;
        // An arming whose fence"""
        self.check_rejected_replacements(
            shell, "a held feed pin is confirmed only by a writer that read the log", held,
            (held.replace("self.database.authority()?;", ""), held.replace("self.database.refresh().await?;", "")))

    def test_every_shard_segment_drop_is_journalled_and_a_retired_database_is_driven_to_its_receipt(self):
        shell = "shard-disposal"
        journal = "a segment drop records its admitted extent before Logkeeper deletes it, and settles its keys after (SHARD-v2 R1)"
        self.check_rejected_replacements(
            shell, "the journal admits and prepares fresh live drops before recording the sender (SHARD-v2 R1)",
            "prepare().await.map_err(DropCoveredError::Evidence)?;", ("", "let _ = prepare().await;"))
        self.check_rejected_replacements(
            shell, journal, "self.require_keeper_journal(segment.into()).await", ("",))
        self.check_rejected_replacements(
            shell, "only a stored row takes over a recorded segment",
            "            self.require_keeper_journal(kept).await?;", ("let _ = self.require_keeper_journal(kept).await;",))
        self.check_rejected_replacements(
            shell, journal, "self.edit_segment_drop(log.database(), id, DropEdit::Send(extent, request))",
            ("self.edit_segment_drop(log.database(), id, DropEdit::Observe(extent))",))
        self.check_rejected_replacements(
            shell, journal, "let _ = self.edit_segment_drop(log.database(), id, DropEdit::Withdraw(generation))",
            ("",))
        self.check_rejected_replacements(
            shell, journal, "self.acknowledge_segment_drop(log, extent, acknowledgement).await.map_err(DropCoveredError::Evidence)?;",
            ("", "self.acknowledge_segment_drop(log, other_extent, acknowledgement).await.map_err(DropCoveredError::Evidence)?;"))
        self.check_rejected_replacements(
            shell, "home's drop takes the same journalled path as every shard database's (SHARD-v2 R1)",
            "ledger.drop_journalled_segment(log, &segment, end, basis, roots, unheld, || async {",
            ("log.maintenance.drop_segment(segment, coverage).await.map_err(|error| DropCoveredError::Log(rtdb_log::segment_log::write_error(error)))",))
        self.check_rejected_replacements(
            shell, "the cell disposes of an ended shard database as of any ended database, and reports Gone only for a gone one (SHARD-v2 R1)",
            "DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Pending,",
            ("DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Gone,",))
        for law, original, replacement in (
            ("an ended log hands its recorded segments to the ledger before any key goes and before the log settles",
             "        let inventory = self.take_over_installed(log, ended).await?;\n", ""),
            ("an ended log hands its recorded segments to the ledger before any key goes and before the log settles",
             "let outside = self.owes_outside_journal(log.database(), &rows).await?;", "let outside = false;"),
            ("the terminal sweep uses the current ending and the pending row for both settlement routes",
             "key_sweep::needs_sweep(whole.is_some(), pending_empty)", "key_sweep::needs_sweep(whole.is_some(), true)"),
            ("the terminal sweep uses the current ending and the pending row for both settlement routes",
             "journal_settles_log(tiled.is_some(), false, outside)", "journal_settles_log(tiled.is_some(), false, false)"),
            ("the terminal sweep uses the current ending and the pending row for both settlement routes",
             "filter(|cursor| cursor.scope == scope)", "filter(|_| true)"),
            ("failed sweeps record only dirty progress and preserve permanent refusals",
             "Err(save) => recovery_error(Some(error), save)", "Err(save) => save"),
            ("terminal pages carry prior work and read leases before claiming a fresh deadline",
             "Some(!self.retired_key_leases(log.database()).await?.pending_segments.is_empty())", "Some(false)"),
            ("terminal pages carry prior work and read leases before claiming a fresh deadline",
             "waiting, prior_work, page.saw_work, after.is_none()", "waiting, false, page.saw_work, after.is_none()"),
            ("terminal pages carry prior work and read leases before claiming a fresh deadline",
             "cursor(next, saw_work)", "cursor(next, false)"),
            ("terminal pages carry prior work and read leases before claiming a fresh deadline",
             "key_sweep::clean(verify.reconciliation_complete, verify.next_after.is_some(), verify.saw_work)", "true"),
            ("a lost log settles from its journal only without a segment outside it",
             "journal_settles_log(tiled.is_some(), recorded, outside)", "journal_settles_log(tiled.is_some(), false, outside)"),
            ("only a stored row takes over a recorded segment",
             "log.terminal_roster_page(after)", "log.terminal_roster_page(None)"),
            ("only a stored row takes over a recorded segment",
             "log.close_uninstalled(&receipt).await?;", ""),
            ("only a stored row takes over a recorded segment",
             "receipts.push(receipt);", ""),
            ("only a stored row takes over a recorded segment",
             "if next.is_none() { break; }", "break;"),
            ("a listed key of a live log is owed to its keepers before it goes",
             "let receipt = ledger.journal_listed(log, registration).await?;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_visible_segment_without_a_section_is_repaired_and_never_reads_as_empty(self):
        shell = "pin-floor"
        self.check_rejected_replacements(
            shell, "a segment visible at the cut with no section is missing, never passed over as predating it", "section_status::SectionStatus::Missing => FileSection::Missing,",
            ("section_status::SectionStatus::Missing => FileSection::Predates,",))
        self.check_rejected_replacements(
            shell, "a segment visible at the cut with no section is missing, never passed over as predating it",
            "section_status::section_status(runs.peek().is_some(), sections.last_written, key.generation)",
            ("section_status::section_status(runs.peek().is_some(), None, key.generation)",))
        self.check_rejected_replacements(
            shell, "a segment visible at the cut with no section is missing, never passed over as predating it",
            "section_status::section_status(runs.peek().is_some(), sections.last_written, key.generation)", ("section_status::section_status(runs.peek().is_some(), sections.last_written, key.generation + 1)",))
        reload = "Err(error) if repairable(&error) => Ok(None),\n        Err(error) => Err(error.into()),"
        self.check_rejected_replacements(
            shell, "only section damage or loss selects repair; other storage errors are returned", reload,
            ("Err(_) => Ok(None),", "Err(error) => Err(error.into()),"))
        self.check_rejected_replacements(
            shell, "only section damage or loss selects repair; other storage errors are returned",
            "matches!(error, StorageError::MissingObject(_) | StorageError::CorruptUnit { .. } | StorageError::InvalidRange { .. })",
            ("true", "matches!(error, StorageError::MissingObject(_))"))
        derived = "let derived = derive_section_runs(snapshot, storage, repair, trie, key, &cancellation);\n    futures::pin_mut!(derived);\n    while let Some(section) = derived.try_next().await? {\n        let selected"
        self.check_rejected_replacements(
            shell, "a missing or damaged section is derived again from the file's rows, never read as empty", derived,
            ("let derived = futures::stream::empty();\n    futures::pin_mut!(derived);\n    while let Some(section) = derived.try_next().await? {\n        let selected",))
        self.check_rejected_replacements(
            shell, "a missing or damaged section is derived again from the file's rows, never read as empty", "runs.clear();",
            ("", "return Ok(runs);"))
        self.check_forbidden_replacements(
            shell, "no empty fallback stands for a missing section", "            runs.clear();\n        }\n        FileSection::Missing => {}\n    }",
            ("            runs.clear();\n        }\n        FileSection::Missing => return Ok(runs),\n    }",))
        self.check_forbidden_replacements(
            shell, "no empty fallback stands for a missing section", "section_status::SectionStatus::Missing => FileSection::Missing,",
            ("section_status::SectionStatus::Missing => sections.runs(key).next().map(|_| FileSection::Missing).unwrap_or_else(|| FileSection::Predates),",))

    def test_a_pinned_cut_repairs_sections_with_the_definitions_at_the_cut(self):
        shell = "pin-floor"
        self.check_rejected_replacements(
            shell, "the typed registry is read at the cut asked for, not at the head's cut (SHARD-v2 ix-cut)",
            "read_with_limit(head, storage, &keys, cut, REGISTRY_READ_BYTES)",
            ("read_with_limit(head, storage, &keys, head.cut(), REGISTRY_READ_BYTES)",))
        self.check_rejected_replacements(
            shell, "each table's generation is resolved at the cut's system time", "let time = cut.system_time;",
            ("let time = head.cut().system_time;",))

    def test_a_remote_owner_stages_through_its_seat_and_home_never_calls_a_seat(self):
        # SHARD-v2 R37, R57 §7 (remote-staging): rtdb.shard.v1 is seat-to-home only, so home builds each Stage and Abandon edit of an
        # owner seated on another node, posts it to the seat's staging mail, and the seat pulls it, appends it to its own stream and
        # only then acknowledges it. Delivery is idempotent by edit; the verb answers when the owner's durable head holds the result.
        shell = "staged-remote"
        mail = "rust/crates/shard/src/multi/home/staging_mail.rs"
        self.check_rejected_replacements(
            shell, "a Stage of a part its owner already holds, by publication key and part name, appends nothing: a retry after home lost its queue lands one part (SHARD-v2 R37)",
            "if let Some(previous) = previous.filter(|part| part.commits(body.bytes())) {", ("if let Some(previous) = previous {",))

    def test_home_stage_lease_admits_renews_and_lapses_at_ordered_time(self):
        shell = "stage-leases"
        laws = [law for check in json.loads((RULES / f"{shell}.json").read_text())["checks"] for law in check.get("require", {})]
        for prefix, original, mutants in (
            ("a stage lease is admitted at the writer", "may_lease(rtdb_value::lapse::before(until, witnessed.witnessed_upper()), until.0, witnessed.lower().0)",
             ("may_lease(rtdb_value::lapse::before(until, WitnessedUpper::from_widened(witnessed.lower())), until.0, witnessed.lower().0)",
              "may_lease(rtdb_value::lapse::before(until, witnessed.witnessed_upper()), until.0, witnessed.upper().0)")),
            ("Stage append rechecks", "self.require_live_publication_time(at, lease_cutoff).await?;",
             ("self.require_live_publication_time(witnessed.upper(), lease_cutoff).await?;", "let _ = lease_cutoff;")),
            ("lapse requires a committed cut", "lapse(at.0, cutoff.0, meta.publication_order_time().0)",
             ("lapse(at.0, cutoff.0, at.0)",)),
            ("lapse requires a committed cut", "self.writes().append_sections(epoch, rtdb_history::Entry::single(&clock)?).await?;",
             ("let _ = clock;",)),
            ("timed Stage replay checks", "self.live.census_mut().advance_moment_time(at);",
             ("let _ = at;",)),
            ("the Home append cutoff", "previous.min(until)",
             ("previous.max(until)", "until")),
            ("a staged part is discarded only", "is_over(until.map(|until| until.0), witnessed.lower().0)",
             ("is_over(until.map(|until| until.0), witnessed.upper().0)",)),
            ("a staged part is discarded only", "let edit = edit.at_stage_decision(at, None)?;\n        self.writes()", ("self.writes()",)),
            ("a Stage is refused for want of room", "if !self.discard_lapsed_parts().await { return Err(full); }", ("return Err(full);",)),
            ("a key that lost a part takes no Stage", "        self.require_open_key(id, None).await?;\n", ("",)),
            ("a key that lost a part takes no Stage", "for slot in [ReleaseSlot::Abandon, ReleaseSlot::Discard] {",
             ("for slot in [ReleaseSlot::Abandon] {",)),
            ("a discarded part gives back", "            remaining, root.release_ledger().cloned(),",
             ("            root.charged_bytes(), root.release_ledger().cloned(),",)),
            ("a discarded part gives back", 'if !keys.insert(key) { return Err(invalid("The same staged part is being retired twice")); }', ("keys.insert(key);",)),
            ("each flush discards", "        self.database.discard_lapsed_parts().await;\n", ("",)),
            ("a renewal installs", "previous.lease_until.is_some_and(|held| until <= held)",
             ("previous.lease_until.is_some_and(|held| until < held)",)),
            ("no part is staged without", "part.lease_until = Some(until);\n        let empty", ("let empty",)),
            ("a closed key stays closed", "closed_for(u64::try_from(receipts.as_micros()).unwrap_or(u64::MAX))",
             ("u64::try_from(receipts.as_micros()).unwrap_or(u64::MAX)",)),
            ("a Publish takes the earliest deadline", "if earliest.is_some() && parts.values().any(|part| part.lease_until.is_none()) {",
             ("if false {", "if earliest.is_some() && parts.values().all(|part| part.lease_until.is_none()) {")),
            ("a decision is refused unless", "if !is_leg_live(adapter.publication_live_until.map(|until| until.0), census_moment.map(|at| at.0)) {",
             ("if !is_leg_live(adapter.publication_live_until.map(|until| until.0), Some(now.0)) {",
              "if census_moment.is_some() && !is_leg_live(adapter.publication_live_until.map(|until| until.0), census_moment.map(|at| at.0)) {")),
        ):
            law = next(law for law in laws if law.startswith(prefix))
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_dedicated_turn_codecs_keep_exact_grant_evidence(self):
        shell = "reservation-order"
        for law, original, mutants in (
            ('an unticketed dedicated submit reaches the same ordering check',
             'self.adapter.as_ref().map(|adapter| &adapter.turn)',
             ('self.adapter.as_ref().filter(|adapter| adapter.turn.attempt.is_some()).map(|adapter| &adapter.turn)',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'let (principal, lapse, footprint) = stock(reserved)?;', ('let (principal, lapse, footprint) = ([0; 32], 0, Vec::new());',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'let (principal, lapse, footprint) = stock(turn)?;', ('let (principal, lapse, footprint) = ([0; 32], 0, Vec::new());',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'lease_micros: positive_turn_field(redeemed.lease_micros)', ('lease_micros: redeemed.lease_micros',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'turn.principal.as_deref().and_then(fixed::<32>)', ('turn.principal.as_deref().and_then(fixed::<16>)',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'redeemed.attempt.as_deref().and_then(fixed::<32>)', ('Some([0; 32])',)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(Some(*sequence))', ('Some(*sequence)',)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(reservation.sequence)', ('reservation.sequence',)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(Some(*lease_micros))', ('Some(*lease_micros)',)),
            ('the checkpoint preserves the exact footprint of each live dedicated grant',
             'footprint: Some(turn.footprint.clone()),', ('footprint: Some(Vec::new()),',)),
            ('the checkpoint preserves the exact footprint of each live dedicated grant',
             'let footprint = Footprint::decode_all(&live.footprint)', ('let footprint = Footprint::decode_all(&[])',)),
            ('dedicated turn edits have their own continuing section and retain transaction co-ordering (P11)',
             'rtdb_value::schema::Framed::encode(edit)?', ('rtdb_value::schema::Framed::encode(record)?',)),
            ('dedicated turn edits have their own continuing section and retain transaction co-ordering (P11)',
             'if matches!(edit.event, ReservationEvent::Ended)', ('if true',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_reservations_are_ordered_by_homes_one_sequence_and_an_uncleared_domain_is_refused_before_a_hold(self):
        shell = "reservation-order"
        for law, original, mutants in (
            ("the hosted submit orders under exactly its decoded dedicated ticket",
             "let turn = order.turn?;", ("let turn = Default::default();",)),
            ("hosted submit decodes its exact dedicated ticket once",
             "turn: dedicated_turn(request.dedicated_turn.as_ref()),",
             ("turn: Ok(Turn::default()),",
              "turn: dedicated_turn(None),")),
            ("hosted submit decodes its exact dedicated ticket once",
             "typed_wire::dedicated_turn_from_wire(wire).ok_or_else(invalid)", ("Ok(typed_wire::dedicated_turn_from_wire(wire))",)),
            ("the dedicated ticket carries its exact owner sequence and lapse through both wire directions",
             "ticket.database(), ticket.sequence(), ticket.lapse().0", ("ticket.database(), ticket.sequence(), 0",)),
            ("the dedicated ticket carries its exact owner sequence and lapse through both wire directions",
             "wire.database_id.as_ref().try_into().ok()", ("Some([0; 16])",)),
            ("the dedicated ticket carries its exact owner sequence and lapse through both wire directions",
             "database, wire.sequence, wire.lapse_micros", ("database, wire.sequence, Some(0)",)),
            ("the dedicated ticket carries its exact owner sequence and lapse through both wire directions",
             "Ticket::new(id, sequence, Timestamp(lapse))", ("Ticket::new(id, sequence + 1, Timestamp(lapse))",)),
            ("the database adapter passes the turn to the writer",
             "self.writes.adapter_submit_with_fences(epoch, principal, submit, grant, visibility, turn, work, options, fences, custody_edep, write_admission, descendant_reader).await?",
             ("self.writes.adapter_submit_with_fences(epoch, principal, submit, grant, visibility, Default::default(), work, options, fences, custody_edep, write_admission, descendant_reader).await?",
              "self.writes.adapter_submit(epoch, principal, submit, grant, visibility).await?")),
            ("a decision defers to the first rival whose footprint it would change, at the earlier of the two lapses (SHARD-v2 R40)",
             ".map(|rival| self.lapse.map_or(rival.lapse, |lapse| lapse.min(rival.lapse)))",
             (".map(|rival| rival.lapse)", ".map(|rival| self.lapse.map_or(rival.lapse, |lapse| lapse.max(rival.lapse)))")),
            ("a reserve holds its turn once, keeping its first record (SHARD-v2 R40)",
             "Arc::make_mut(&mut self.reservations).insert(sequence, turn);", ("let _ = (sequence, turn);",)),
            ("an end or a lapse removes the turn (SHARD-v2 R40)",
             "Arc::make_mut(&mut self.reservations).remove(&sequence);", ("let _ = sequence;",)),
            ("a snapshot carries the live turns (SHARD-v2 R40)",
             "turns: self.reservations.iter().map(|(&sequence, turn)| proto::ReservationEntry {",
             ("turns: self.reservations.iter().take(0).map(|(&sequence, turn)| proto::ReservationEntry {",)),
            ("a snapshot restores the live turns into the reservation journal (SHARD-v2 R40)",
             "through_sequence, fence, turns, receipts, |a, b|", ("through_sequence, fence, Vec::new(), receipts, |a, b|",)),
            ("a redeemed turn that guards nothing is refused by the log and by the root alike",
             "))?.guarded()", ("))",)),
            ("a redeemed turn that guards nothing is refused by the log and by the root alike",
             ".is_ok_and(|footprint| !footprint.is_empty())", (".is_ok()",)),
            ("an N = 1 reservation is judged on the authority's own clock, never a request's (SHARD-v2 R40)",
             "let now = self.reservation_now();\n        let mut turns", ("let now = deadline;\n        let mut turns",)),
            ("an N = 1 reservation is judged on the authority's own clock, never a request's (SHARD-v2 R40)",
             "self.vouch_for_wall().await?;\n        let now", ("let now",)),
            ("The reservation clock applies the keeper lower bound",
             "seat.lapse_time(wall).max(lower)", ("Timestamp(wall).max(lower)", "seat.lapse_time(wall)")),
            ("an N = 1 check judges the attempt on the authority's own clock after ending the lapsed turns (SHARD-v2 R40)",
             "let mut book = head.meta.reservation_register().reopen_local_book(now, incarnation)?;",
             ("let mut book = head.meta.reservation_register().reopen_local_book(Timestamp::MIN, incarnation)?;",)),
            ("a requester's deadline is the book's, which only shortens the turn (SHARD-v2 R40)",
             "book.reserve(basis.database_id(), incarnation, conflict, now, deadline, limits.turn_limits())",
             ("book.reserve(basis.database_id(), incarnation, conflict, deadline, deadline, limits.turn_limits())",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "a reservation's lapse reads no wall clock: only the effects port's witnessed or keeper time (SHARD-v2 R40)",
            "pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> {",
            ("pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> { let _ = std::time::SystemTime::now();",
             "pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> { let _ = Utc::now();",
             "pub fn lapse(&mut self, now: Timestamp) -> Vec<u64> { let _ = Instant::now();"))

    def test_a_cursor_re_enrollment_supersedes_its_hold_and_is_held_on_every_owner(self):
        shell = "cursor-hold"
        for law, original, mutants in (
            ("a re-enrollment is a new enrollment with its own fixed window, judged like the first (SHARD-v2 R62)",
             "if window.expires != pin.expires {", ("if false {",)),
            ("a cursor pin is superseded only by a later enrollment of a live cursor pin",
             "held.cursor_started.is_some() && later", ("later", "held.cursor_started.is_some()")),
            ("a superseding enrollment never lowers the cut and never ends sooner",
             "reads_on(held, pin) && held.expires.0 <= pin.expires.0", ("reads_on(held, pin)", "held.expires.0 <= pin.expires.0", "true")),
            ("the superseding enrollment replaces the old hold whole",
             "Some(held) => if supersedes(held, *pin) { Ok(()) }",
             ("Some(held) => if goes_on(held, *pin) { Ok(()) }",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("inside its notice a repeat enrollment is a fresh hold, never the old grant",
             "&& rtdb_value::lapse::before(window.warn_at, witnessed_upper)", ("&& true",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_park_hand_back_resumes_today_s_writer_as_stream_zero_at_the_last_frame_s_offset(self):
        shell = "multi-replay"
        for law, original, replacement in (
            ("today's writer resumes its sequencer at the greater of the mapped head and the decided frontier",
             "recovery::resume_position(state.stream, head, Version(pipeline.decided_through()))?",
             "recovery::resume_position(state.stream, head, Version(0))?"),
            ("a grant starts at the mapped next position",
             "let first = stream.version(self.next)?;\n        self.sequencer.grant(",
             "let first = self.sequencer.last();\n        self.sequencer.grant("),
            ("a grant starts strictly beyond the taken frontier",
             "first.0 <= self.last().0", "first.0 < self.last().0"),
            ("the aligned map is home's stream at ordinal 0, and aligned_at takes the version's offset from its position",
             "Self { stream: FrameStream::Home, offset, ordinal: 0 }", "Self { stream: FrameStream::Home, offset, ordinal: 1 }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_cross_shard_transaction_shares_its_append_with_the_writes_queued_ahead_of_it(self):
        """SHARD-v2 §4 X4, X5, R56: the writes ahead are granted with it, decided below it, and appended with its Xact."""
        shell = "xact-grouped"
        for law, original, replacement in (
            ("a partial withdraw drops the decisions at a position and above and keeps those below",
             "order::withdraw_from(&mut self.in_flight, position)", "order::withdraw_from(&mut self.in_flight, 0)"),
            ("the anchored prefix uses each ordered write and the transaction's receipt namespace",
             "&mut self.in_flight, through, &mut self.durable,",
             "&mut self.in_flight, through + 1, &mut self.durable,"),
            ("the anchored prefix uses each ordered write and the transaction's receipt namespace",
             "candidate.adopt_staged(&entry.batch, Arc::clone(&entry.meta), entry.cut())?",
             "candidate.adopt_staged(&entry.batch, Arc::clone(&entry.meta), candidate.cut())?"),
            ("the anchored prefix uses each ordered write and the transaction's receipt namespace",
             "Ok((candidate, receipt, entry.write().tx_key(), tx.receipt_namespace()))",
             "Ok((candidate, receipt, entry.write().tx_key(), None))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_sequencer_s_last_only_rises(self):
        shell = "shard-completeness"
        for law, original, replacement in (
            ("the sequencer's last only rises as versions are taken",
             "self.last.0 = self.last.0.max(last.0);", "self.last = last;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_root_drops_inherited_erase_sketches_and_is_cut_again_once_overtaken(self):
        shell = "root-sketches"
        for law, original, replacement in (
            ("today's drop attempts", "pub const DROP_ATTEMPTS: usize = 4;", "pub const DROP_ATTEMPTS: usize = 1;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_staged_renewal_refuses_an_omitted_cutoff(self):
        self.check_rejected_replacements(
            "stage-leases", "a leased edit records its cutoff independently of the unbounded marker",
            "lease_cutoff_micros: self.time.and_then(|time| time.lease_cutoff).map(|cutoff| cutoff.0),",
            ("lease_cutoff_micros: None,",),
        )
        self.check_rejected_replacements(
            "stage-leases", "replay requires a strict cutoff or an explicit unbounded decision when timed",
            "(Some(at), None, Some(true)) => edit.at_stage_decision(Timestamp(at), None),",
            ("(Some(at), None, _) => edit.at_stage_decision(Timestamp(at), None),",),
        )

    def test_a_frame_payload_opens_only_at_its_version_line_address(self):
        shell = "frame-address"
        for law, original, replacement in (
            ("a frame's version is its log position plus its signed offset",
             "version_line::version(at.0, self.offset)", "version_line::version(at.0, 0)"),
            ("a version maps back to its physical position at the same signed offset",
             "version_line::position(version.0, self.offset)", "version_line::position(version.0, 0)"),
            ("the earlier cut is checked on this frame's signed line",
             "version_line::earlier_cut(publication.0, through.0, frontier.0, self.offset)",
             "version_line::earlier_cut(publication.0, publication.0, frontier.0, self.offset)"),
            ("a frame's address is its stream, its version and its ordinal, never its log position",
             "let Ok(version) = self.version(at) else { return Err(super::malformed()); };", "let version = Version(at.0);"),
            ("the unit name is the database and the address in fixed-width fields",
             '"log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}"', '"log-records/{}/{:016x}/{ordinal:08x}"'),
            ("the unit name is the database and the address in fixed-width fields",
             '"log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}"', '"log-records/{}/{stream:08x}/{:016x}"'),
            ("opening names the header's address at the frame's log position",
             "self.keys.open(coordinates.address(at)?,", "self.keys.open(FrameAddress::birth(at),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_staged_fork_filter_is_named_on_the_line_of_its_root(self):
        self.check_rejected_replacements(
            "frame-address", "the birth record of a fork is sealed on the line of its root",
            "self.line()?.address(rtdb_log::segment_log::next(Lsn(self.at))?)",
            ("Ok(rtdb_history::frame_header::FrameAddress::birth(rtdb_log::segment_log::next(Lsn(self.at))?))",),
        )
        self.check_rejected_replacements(
            "frame-address", "the puncture of a staged selection names the address it was staged at",
            "address: birth_address(fork)?, sealed", ("address: FrameAddress::birth(Lsn(fork.at + 1)), sealed",),
        )
        self.check_rejected_replacements(
            "frame-address", "a key home that does not answer never says that a selection is closed",
            "root_evidence::staged_opening(reply.map_err(|error| destroyed(error, |cause| cause.code == rtdb_blob::error::UNIT_UNREADABLE)))",
            ("Ok(false)", "root_evidence::staged_opening(reply.map_err(|error| destroyed(error, |_| true)))"),
        )
        self.check_rejected_replacements(
            "frame-address", "only an unreadable unit can settle a failed selection puncture",
            "punctured(reply, |error| error.code == rtdb_blob::error::UNIT_UNREADABLE)",
            ("Ok(())", "punctured(reply, |_| true)", "punctured(reply, |error| error.code == rtdb_blob::error::UNIT_KEY_MISSING)"),
        )
        for original, replacement in (
            ("image.owner.as_u128(), image.sealed_filter.len()", "child.as_u128(), 1"),
            ("selection(fork.parent.as_u128(), child.as_u128(), image)", "selection(fork.parent.as_u128(), fork.parent.as_u128(), image)"),
            ("lineage_of(store, owner)", "lineage_of(store, fork.parent)"),
            ("LineageId(founder.into_bytes()), owner", "LineageId(founder.into_bytes()), fork.parent"),
            ("address: fork.birth_address()?", "address: FrameAddress::birth(Lsn(fork.at))"),
        ):
            self.check_rejected_replacements(
                "frame-address", "the sealed selection belongs to the filtered child and its birth address",
                original, (replacement,),
            )

    def test_only_a_fork_at_a_point_is_sealed_above_its_log_position(self):
        shell = "frame-address"
        law = "every genesis is sealed at offset 0, but a fork's at a point, which its birth root can place above its log position, and an import's"
        for original, replacement in (
            ("            || !at_birth\n", "            || (!at_birth && fork.is_none())\n"),
            ("            || !at_birth\n", "            || (!at_birth && !is_empty_loss)\n"),
            ("let at_birth = version == lsn.0 || (placed_at_point && version > lsn.0);", "let at_birth = version <= lsn.0;"),
            # An empty-loss successor, which no point fixes a line for.
            ("birth.forked().is_some_and(|fork| fork.point().is_some())", "birth.forked().is_some()"),
            # Below its log position.
            ("(placed_at_point && version > lsn.0)", "placed_at_point"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_fork_child_of_shards_caps_at_its_root_frontier_and_starts_its_line_above_it(self):
        """SHARD-v2 R60 P1 §4: a composed fork child's cap judges inherited files on the version line, and its own line starts above."""
        line = "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)"
        replay = "a fork child's replay fixes its line from its birth root's cap (SHARD-v2 R60 P1 §4)"
        for law, original, replacement in (
            (line, "line_start(first.0, capped.map(|cap| cap.0))", "line_start(first.0, None)"),
            (replay, "head.meta.fork_line_start(rtdb_value::coord::Lsn(floor.0))?",
             "Version(floor.0)"),
        ):
            self.check_rejected_replacements("r60-birth", law, original, (replacement,))

    def test_replay_refuses_retired_records_before_folding_witnesses(self):
        guard = "        require_base_entry(entry)?;"
        self.check_rejected_replacements(
            "shard-records", "replay refuses a shard record one stream never appends before its witness folds", guard,
            ("",))

    def test_an_owner_stages_transfers_and_arms_its_own_automatic_expiry_and_sweeps_only_its_rows(self):
        self.check_forbidden_replacements(
            "shard-sweep", "no owner walks a head's expiry index to serve: the shard page planner and its scanner are deleted (SHARD-v2 R69)",
            "pub fn expiry_indexes(head: &HeadState)",
            ("pub fn sweep_expiry_page(head: &HeadState)",),
        )

    def test_a_mask_publication_settles_the_subtree_under_its_own_instance(self):
        self.check_rejected_replacements(
            "root-publication-exclusive", "HG6 every mask publication adds its own Publishing instance and settles the issuer's subtree under it (§2.10-H.16.1)",
            "        self.database.family_capture().settle_subtree(issuer, &instance).await?;\n        Ok(fence)", ("        Ok(fence)",),
        )

    def test_a_recovered_erase_re_drives_key_publication_and_its_masking_mark(self):
        law = "a recovered erase writes any missing entry and always re-drives key publication and its masking mark"
        for original, replacement in (
            ("done(self.report_refused(at, self.write_ledger_entry(publisher.ledger, publisher.epoch, at).await))", "Told::Done"),
            ("self.publish_owed(&publisher, position).await.map(drop).map_err(untold)", "Ok(())"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

    def test_the_writer_s_grant_asks_carry_no_explicit_time_and_no_lead(self):
        shell = "funded-clock-range"
        law = "the writer's grant asks carry no explicit time and no lead"
        ask = "let time = GrantedTime { predecessor: previous, request: TimeReq::Observed(floor.0), lead: None };"
        for replacement in (
            ask.replace("TimeReq::Observed(floor.0)", "TimeReq::Explicit { requested: 0, observed: floor.0 }"),
            "let lead: Option<u64> = Some(1);\n    " + ask,
        ):
            self.check_forbidden_replacements(shell, law, ask, (replacement,))
        self.check_rejected_replacements(
            shell, "one witnessed floor and the prior assignment determine every granted time", ask,
            (ask.replace("predecessor: previous", "predecessor: None"),
             ask.replace("TimeReq::Observed(floor.0)", "TimeReq::Hint { hint: 0, observed: floor.0 }"),
             ask.replace("lead: None", "lead: Some(0)")),
        )

    def test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read(self):
        shell = "funded-clock-range"
        fresh = "driver.query().write_read(cancellation).await?"
        for law, original, replacement in (
            ("the attachment seals its recorded reads at the original linearizable cut",
             "let batch = database.open_batch(read, now, options, visibility.clone())?;",
             f"let batch = batch_at(database, {fresh}, now, options, visibility.clone())?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_session_write_is_sent_under_its_one_key_with_its_not_after_and_claim(self):
        shell = "funded-clock-range"
        for law, original, replacement in (
            ("each session attempt guards its resolved operations with its claim",
             "guarded(key.clone(), resolved.claim,",
             "guarded(Vec::new(), resolved.claim,"),
            ("each session attempt guards its resolved operations with its claim",
             "resolved.ops.guarded(key.clone(), resolved.claim, fingerprint, memory)?",
             "resolved.ops.guarded(key.clone(), Claim::default(), fingerprint, memory)?"),
            ("each session attempt guards its resolved operations with its claim",
             "let outcome = submit(writer, submitting, &key, request, clocks, cancellation).await;",
             "let outcome = submit(writer, &mut Submitting::new(SubmissionKey::for_commit(None, Timestamp::MIN, None), Timestamp::MIN, None), request, clocks, cancellation).await;"),
            ("a session write resolves at a linearizable read with every table resident",
             "let at = ReadSelector::linearizable();", "let at = ReadSelector::latest();"),
            ("a session write resolves at a linearizable read with every table resident",
             "let tables = head.all_tables()?;", "let tables = Vec::new();"),
            ("the cell guards the supplied resolved effects with the admitted claim",
             "guards: vec![Guard::Unchanged(claim)],",
             "guards: Vec::new(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_claim_cannot_skip_exact_validation(self):
        check = "Self::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time, visibility, written),"
        self.check_rejected_replacements(
            "funded-clock-range", "the placed writer validates a session read at its exact claim",
            check, ("Self::Unchanged(_) => Ok(true),",),
        )

    def test_unchanged_index_range_keeps_half_open_bounds(self):
        self.check_rejected_replacements(
            "funded-clock-range", "an unchanged index range checks its half open bounds and refuses changes",
            "upper.as_deref().is_none_or(|upper| key < upper))",
            ("upper.as_deref().is_none_or(|upper| key <= upper))",),
        )

    def test_placed_claim_checks_point_erasure_valid_boundaries_and_compound_ranges(self):
        for law, original, replacement in (
            ("the placed claim uses the retained time of its exact cut",
             "let found = reads.batch_time(position)?.map(|time| time.0);",
             "let found = Some(head.system_time.0);"),
            ("the placed claim uses the retained time of its exact cut",
             "let time = recorded_time(found, position)\n                .ok_or_else(|| unknown(\"No retained batch time establishes the requested cut\"))?;",
             "let time = found.unwrap_or(i64::MIN);"),
            ("the placed claim uses the retained time of its exact cut",
             "applied.0, below_root)", "applied.0, false)"),
            ("a claimed point checks its erase and current generation before accepting",
             "rows.reads().claimed(table, *iid, *standing, cut)? else { return Ok(false); };", "rows.reads().claimed(table, *iid, *standing, cut)? else { continue; };"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "written: version.position,", "written: None,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "upper: version.valid.upper().0,", "upper: version.valid.lower().0,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "expires: version.cells.as_ref().map(rtdb_fold_persisted::persisted::stored_expiry).transpose()?.flatten(),", "expires: None,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "live_at: claim.live_at.unwrap_or(cut.system_time).0,", "live_at: claim.valid_at.unwrap_or(cut.system_time).0,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "claim.live_at.unwrap_or(cut.system_time)", "cut.system_time"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "claim.valid_at.unwrap_or(cut.system_time)", "cut.system_time"),
            ("a tracked query's claim carries the clock its statement read valid time at, and leaves lifetimes to its cut",
             "valid_at: Some(clock),", "valid_at: None,"),
            ("a tracked query's claim carries the clock its statement read valid time at, and leaves lifetimes to its cut",
             "live_at: None,", "live_at: Some(clock),"),
            ("a label-scoped query's claim carries the clock its statement runs at",
             "self.admit_query(&admitted, at, &request, now, scoped_clock)", "self.admit_query(&admitted, at, &request, now, now)"),
            ("only single byte-key columns use byte bounds",
             "if self.is_compound() { return false; }", ""),
            ("only single byte-key columns use byte bounds",
             "Family::Binary | Family::Text", "Family::Binary | Family::Text | Family::Integer"),
            ("compound and non-byte index claims check the whole table",
             "column.uses_byte_keys(&definition.schema).then(|| (column.column.clone(), lower.clone(), upper.clone()))",
             "Some((column.column.clone(), lower.clone(), upper.clone()))"),
            # claim_cut skips check_not_undone
            ("a claim cut refuses an undone basis before it takes the exact cut",
             "named_cut(reads, head, basis, meta.check_not_undone(basis.position()).err())",
             "named_cut(reads, head, basis, None)"),
            ("the placed claim uses the retained time of its exact cut",
             "claim_source(same_database, undone,", "claim_source(same_database, None::<Anomaly>,"),
        ):
            self.check_rejected_replacements("funded-clock-range", law, original, (replacement,))

    def test_a_suspended_submit_decides_on_the_suspended_kind(self):
        decision = "error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)), writer_epoch.is_some(),"
        self.check_rejected_replacements(
            "suspension", "a writer is asked again only as the verified step answers for its refusal", decision,
            (decision.replace("ConflictKind::Suspended", "ConflictKind::HeadMoved"),),
        )

    def test_a_recovery_that_goes_on_failing_is_told(self):
        for law, original, mutant in (
            ("a recovery that goes on failing is judged when an attempt begins and when it ends",
             "watcher.ended(epoch, &recovered, self.database.seat.phase.recovering());", ""),
            ("the time of a recovery counts from where the writer stops deciding",
             "phase.recover(RecoveryCause::Other);\n        self.database.note_recovery_began(None);", "phase.recover(RecoveryCause::Other);"),
            ("each act that frees space in the log says how it ended",
             "if let Some(act) = act_of(step) { database.note_space(act, done.as_ref().err()); }", ""),
            ("the answer to a write names what stops the writer or its log",
             "(status.recovery_refused(), status.space_refused()) };", "(status.recovery_refused(), None) };"),
            ("what waits for a cut names it too, a Stage, a Publish and an Abandon among them",
             "self.refused_with_reason(self.answered(asked::decided(reply, control, Submission::AfterCut), result).await)",
             "self.answered(asked::decided(reply, control, Submission::AfterCut), result).await"),
            ("an act that frees log space is judged as a recovery is, and by itself",
             "lasting::after(held.map(|held| held.failing), attempt, at)", "lasting::after(None, attempt, at)"),
            ("an act that frees log space is judged as a recovery is, and by itself",
             "space_step::keep_mark(space_step::running(&mark.activity), lasting::stands(*act, Left {",
             "space_step::keep_mark(true, lasting::stands(*act, Left {"),
            ("a retry keeps the refusal of that act until another answer supersedes it",
             "space_step::activity(previous, refused.cloned())", "space_step::activity(None, refused.cloned())"),
            ("a retry keeps the refusal of that act until another answer supersedes it",
             "acts.insert(act, mark);", "acts.remove(&act);"),
            ("a stopped watch retains the cause without scheduling its timer",
             "acts.insert(act, Mark { activity, ..mark });", ""),
            ("a stopped watch retains the cause without scheduling its timer",
             "space_step::timer_attempt(space_step::running(&mark.activity),", "space_step::timer_attempt(true,"),
            ("a stopped watch retains the cause without scheduling its timer",
             "space_step::next_due(held, space_step::running(&mark.activity),", "space_step::next_due(held, true,"),
            ("each act that frees space in the log says how it ended",
             "if let Some(act) = act_of(step) { database.begin_space(act); }", ""),
            ("a timer beside all that the writer does judges its recovery",
             "self.ask_space(self.watch.elapsed(self.clock.now()));", ""),
            ("a timer beside all that the writer does judges its recovery",
             "() = self.due() => self.ask(),", ""),
            ("every turn of the writer runs beside that timer",
             "recovery.beside(drive_exclusive(Turns::Planning, &mut desk, &mut ())).await;",
             "drive_exclusive(Turns::Planning, &mut desk, &mut ()).await;"),
            ("what stops a recovery is told by its code, over the writer that still recovers",
             "passes: may_pass(refused) }, Some(refused)", "passes: true }, Some(refused)"),
            ("what stops a recovery is told by its code, over the writer that still recovers",
             "watched.failing = after.failing;", "watched.failing = None;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_followed_runtime_requires_authenticated_home_admission(self):
        for law, original, mutants in (
            ("a follower replaces one cached bundle only after its own replica authenticates the admission",
             "let opening = follower.replica.runtime_opening()?;",
             ("let opening = self.writes.authenticated_runtime_opening().await?;",)),
            ("a live attachment checks the catalog and database before reusing its Home bundle",
             "base.opening.require_home()?;", ("let _ = base.opening.require_home();",)),
            ("a live attachment checks the catalog and database before reusing its Home bundle",
             "if !runtime_step::same_database(&current.database(), &base.opening.database()) {",
             ("if false {", "if !runtime_step::same_database(&current.database(), &current.database()) {")),
            ("a database without a recovered prefix refuses its head and is never answered as an empty one",
             "self.read_head(self.durable_transactions()?.head())",
             ("self.read_head(self.seat.phase.prefix().map_or(&TransactState::default(), |state| &state.transactions).head())",)),
            ("opening evidence comes from the authenticated replay prefix",
             "db.durable_transactions().map(|state| Arc::clone(&state.head().meta))", ("Ok(Arc::default())",)),
            ("a seat orders authenticated openings through its one runtime slot",
             "let mut runtime = self.runtime.lock().await;", ("let mut runtime = RuntimeSlot::default();",)),
            ("a follower read rejects a superseded installation generation",
             "if opening.admits_placed_family() {", ("if false {",)),
        ):
            self.check_rejected_replacements("database-runtime", law, original, mutants)

    def test_the_captured_head_has_no_placed_feed_dispatch(self):
        self.check_forbidden_replacements(
            "database-runtime", "the base captured head never calls the shard feed implementation directly",
            "pub fn state(&self) -> &HeadState { &self.0 }",
            ("pub fn state(&self) -> &HeadState {\n        rtdb_shard::placed_from(&self.0.meta);\n        &self.0\n    }",),
        )

    def test_runtime_move_floor_uses_the_captured_reader(self):
        self.check_rejected_replacements(
            "database-runtime", "a parked move resolves the floor through the reader selected at the checked source opening",
            "read.as_ref(), from_log, old, Some(&history), Version(floor.position),",
            ("&VerifiedFloorFrames, from_log, old, Some(&history), Version(floor.position),",),
        )

    def test_followed_runtime_services_do_not_expose_type_erasure(self):
        self.check_forbidden_replacements(
            "database-runtime", "exported runtime capabilities do not expose type erasure or writer state",
            "pub use crate::pipeline::FollowedServices;", ("pub use crate::pipeline::FollowedServices;\npub struct Leak(Box<dyn std::any::Any>);",),
        )

    def test_database_runtime_authentication_and_fork_dispatch(self):
        for law, original, mutants in (
            ("the placed decision comes from an admitted catalog family",
             "admits_placed_family: head.placed()",
             ("admits_placed_family: !head.admitted_schemas().is_empty()", "admits_placed_family: true")),
            ("a factory without the placed implementation refuses placed openings",
             "if self.admits_placed_family() {\n            return Err(Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,",
             ("if false {\n            return Err(Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,",)),
            ("fork decisions use the selected lifecycle pipeline",
             "let at = runtime.lifecycle.fork(ForkRequest::Position {",
             ("let at = rtdb_shard::fork(ForkRequest::Position {",)),
        ):
            self.check_rejected_replacements("database-runtime", law, original, mutants)
        for law, original, mutant in (
            ("a cold fork image uses the selected lifecycle",
             "let runtime = opener.runtime(Arc::new(database)).await?;\n                runtime.lifecycle.fork_image(",
             "let runtime = opener.runtime(Arc::new(database)).await?;\n                base.lifecycle.fork_image("),
        ):
            self.check_rejected_replacements("database-runtime", law, original, (mutant,))
        self.check_forbidden_replacements(
            "database-runtime", "cell does not select a runtime from a placement register",
            "let runtime = self.open_fork_runtime(&log, observed).await?;\n        let at = runtime.lifecycle.fork(",
            ("if observed.placement_mark().is_none() { return Ok(()); }\n        let runtime = self.open_fork_runtime(&log, observed).await?;\n        let at = runtime.lifecycle.fork(",),
        )
        self.check_forbidden_replacements(
            "database-runtime", "runtime contracts expose no downcast or writer core",
            "pub trait ReadPipeline: FloorFrameRead {",
            ("pub trait ReadPipeline: FloorFrameRead + Any {",
             "pub trait ReadPipeline: FloorFrameRead { fn core(&self) -> &mut WriterCore;"),
        )

    def test_prewarmer_cannot_infer_publication_or_transfer_debt(self):
        publication = "a synthetic opening cannot stand for an applied publication"
        branch = "a warmed prefix must match masking and the won branch"
        debt = "reuse across openings requires the publication and no inherited debt"
        for law, original, mutant in (
            (publication, "roots::journals(root.at.0, root_publish.through.0,", "roots::journals(root.at.0, root_publish.through.0 - 1,"),
            (publication, "&root.root_publish == root_publish", "root.names_root_of(root_publish)"),
            (branch, "prewarmed_root.as_ref().filter(|opening| opening.last_masking == root.last_masking)", "prewarmed_root.as_ref().filter(|_| true)"),
            (branch, "prefix.verify_branch_prefix(&self.database.db_log).await?", "true"),
            (debt, "!previous.owed().is_empty() || !root.owed.is_empty()", "!root.owed.is_empty()"),
            (debt, "!previous.owed().is_empty() || !root.owed.is_empty()", "!previous.owed().is_empty()"),
            (debt, "prefix.contains_root_publish(&root.root_publish)", "true"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_root_install_refuses_metadata_beyond_the_published_version(self):
        for original, mutant in (
            ("head.meta.head().basis.version().0, root_publish.frontier.0", "head.meta.head().basis.version().0, root_publish.through.0"),
            ("head.meta.head().system_time.0, root_publish.t_through.0", "root_publish.t_through.0, root_publish.t_through.0"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "root metadata stops at the position its publication covers", original, (mutant,),
            )

    def test_the_home_writer_feeds_its_seal_archive_before_replying(self):
        for law, original, mutants in (
            ("the Home writer keeps eligible packs through the archive feed",
             "self.archive_feed(epoch).keep_packs(log, segment, through, closed, self.birth_segment(segment)?).await",
             ("Ok(())",)),
            ("home's writer decides due packs by the shared rule (R79 §3.2)",
             "let due = authorized.due(before, stand.segment.id.0, segment_base);",
             ("let due = authorized.due(segment_base, stand.segment.id.0, segment_base);",
              "let due = authorized.due(before, stand.segment.id.0, Lsn(0));")),
            ("home's writer decides due packs by the shared rule (R79 §3.2)",
             "let before = group.before();", ("let before = group.through();",)),
        ):
            self.check_rejected_replacements("owner-seal-archive", law, original, mutants)

    def test_recovery_keeps_a_doubtful_batch_separate_from_its_diagnostic(self):
        for law, original, mutant in (
            ("only a definite segment refusal reaches the key wait or reseal projection",
             "Err(SegmentLogError::KeyUnavailable) => Self::Unsent,", "Err(SegmentLogError::KeyUnavailable) => Self::Expired,"),
            ("the log reports uncertainty before the seat sees a fence or quarantine",
             "WriteError::Unknown(_) => Self::Unknown,", "WriteError::Unknown(_) => Self::Taken,"),
            ("the seat distinguishes quarantine and both pressure signals before recovery",
             "Kind::Busy(BusyKind::LogFull) => Self::LogFull,", "Kind::Busy(BusyKind::LogFull) => Self::FlushPressure,"),
            ("the batch disposition uses the original attempt before any withdrawal and its own mapped anomaly",
             "let failure_kind = AttemptFailureKind::of(&error);", "let failure_kind = AttemptFailureKind::Absent;"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_append_time_checks_both_floors_and_the_retry_key(self):
        law = "the proposed append is floored by the serving keeper and writer census before the window and retry checks"
        for original, mutant in (
            ("append_floor(proposed.0, lower.0, writer.census_floor().0)", "append_floor(proposed.0, lower.0, lower.0)"),
            ("WindowCheck::Stamped => false,", "WindowCheck::Stamped => true,"),
            ("fits_before && match request.retry_horizon()", "true && match request.retry_horizon()"),
            ("holds_to_horizon(lower.0, assigned.0, horizon.0)", "true"),
            ("&& request.admit_key(lower, writer.pipeline.meta()).is_ok()", ""),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_catalog_opening_binds_scope_and_admission_before_interpretation(self):
        for law, original, mutants in (
            ("the verified top matches its physical catalog space and top-page name",
             "!readback::top_in_space(root.name.seq, &top.database_id, &root.name.space.bytes())",
             ("top.database_id != root.name.space.bytes()", "!is_top(&root.name)")),
            ("the version line must match the admitted database before reading the tail",
             "readback::same_digest(&page.version_line, &page.database_id)",
             ("readback::same_digest(&page.database_id, &page.database_id)",)),
            ("a present delta object must match the digest in its parent",
             "readback::same_digest(&sha256(bytes), &page.digest)",
             ("readback::same_digest(&page.digest, &page.digest)",)),
            ("every top child is checked against its own space and the local allocation cursor",
             "readback::same_digest(&page.name.space.bytes(), &self.database_id), self.next_page,",
             ("false, self.next_page,", "true, u64::MAX,")),
            ("every top child is checked against its own space and the local allocation cursor",
             ".chain(self.sketches.iter().map(|sketch| &sketch.page))", ("",)),
            ("every top child is checked against its own space and the local allocation cursor",
             "page.require_addresses()?;", ("",)),
            ("the walk receives every child family from the admitted top",
             "tables: self.tables.into_iter().map(|table| table.page).collect(),", ("tables: Vec::new(),",)),
            ("publication deltas check their top's digest and physical scope before walking its dependencies",
             "delta_bytes(pages, page)?.map(|bytes| decode_top_at(bytes, page)).transpose()",
             ("delta_bytes(pages, page)?.map(|bytes| decode_top(bytes)).transpose()",)),
            ("unadmitted placed catalog references return the typed format refusal",
             "rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED, \"Placed catalog references require placed schema admission\"",
             ("crate::errors::CORRUPT_PAGE, \"Placed catalog references require placed schema admission\"",)),
            ("checkpoint opening refuses retired families before using the composed Home interpreter",
             "if crate::catalog::placed(admitted.schemas()) { return Err(retired_layout()); }",
             ("if false { return Err(retired_layout()); }",)),
            ("checkpoint opening refuses retired families before using the composed Home interpreter",
             "let mut head = extension.open(&snapshots, inventory, frontier)?;",
             ("let mut head = crate::BaseHead.open(&snapshots, inventory, frontier)?;",)),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_adapter_erase_stays_under_the_selected_writer_through_the_pass_port(self):
        for law, original, replacement in (
            ("the adapter routes erasure under the selected writer lock",
             "self.serve_keyed(cancellation, self.handle.adapter_submit_ordered(",
             "(self.handle.adapter_submit_ordered("),
            ("the adapter answers erase status under the selected writer lock",
             "let head = self.handle.linearizable_head().await?;\n        let current = head.cut();",
             "let head = self.applied_head().await?;\n        let current = head.cut();"),
            ("the adapter answers erase status under the selected writer lock",
             "PositionHolder::Ancestor(issuer) => self.inherited_erase_status(issuer, position, ordinal, current).await,",
             "PositionHolder::Ancestor(_) => Err(error),"),
            ("the adapter answers erase status under the selected writer lock",
             "EraseStatusRead { state, held_losses, holds: None, read_at, births }),",
             "EraseStatusRead { state, held_losses, holds: None, read_at, births: Vec::new() }),"),
            ("the writer decides a typed submit under its bound epoch, or under its grant's epoch, expiry and erase rights",
             "None => TransactionOrder::Bound { epoch },",
             "None => TransactionOrder::Local,"),
            ("the serial decision checks the bound typed writer epoch",
             "self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;",
             "let _ = epoch;"),
            ("the serial decision checks the bound typed writer epoch",
             "self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;",
             "self.write_view().require_adapter_epoch(epoch)?;"),
            ("the writer decides a typed submit under its bound epoch, or under its grant's epoch, expiry and erase rights",
             "TransactionOrder::Granted { epoch, expiry: grant.expiry, erases: grant.erases }",
             "TransactionOrder::Bound { epoch }"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "work.can_use_append_witness(&p.durable, *lower, *ceiling, meta)",
             "true"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "order: work.origin.transaction(),",
             "order: TransactionOrder::Local,"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "    let mut works = queued.into_iter();\n    for decision in decisions {",
             "    let mut works = queued.into_iter();\n    for decision in decisions.into_iter().rev() {"),
            ("only a retained receipt miss requires the fresh transaction order (F1)",
             "Answer::retried(recorded, &self.current_receipts().await?)", "recorded.unchecked()"),
            ("only a retained receipt miss requires the fresh transaction order (F1)",
             "None => {\n                self.require_unfenced(request)?;\n                self.require_fresh_transaction_order(request, order).await?;\n                self.require_fresh_premises(premises)?;\n                Ok(None)",
             "None => {\n                Ok(None)"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "let submitted = self.order(attempt_request, claims, |reply| Origin::Typed {\n                epoch, grant, options: attempt, reply,",
             "let submitted = self.order(attempt_request, claims, |reply| Origin::Typed {\n                epoch: 0, grant, options: attempt, reply,"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             ".open_adapter_witnesses(database, self.tokens.as_ref(), holds, &self.answer_floor, options.is_writer_bound)).await;",
             ").await;"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "let slot = self.input.reserve().await",
             "let slot = self.control.reserve().await"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "() = self.input.closed() => return Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),",
             "() = self.input.closed() => return Err(self.unsent(asked::Asked::Write)),"),
        ):
            self.check_rejected_replacements("adapter-erase", law, original, (replacement,))

    def test_an_ended_submit_basis_cannot_preempt_original_key_settlement(self):
        queued = "the queued retry joins a deciding key before any fresh basis check"
        serial = "serial refresh precedes replay and cannot turn the basis into a pre-replay refusal"
        route = "a basis submit uses ordinary writer routing and unresolved routing preserves its key effect"
        basis_gate = ("if let Err(error) = database.require_speculative_basis(work.origin.premises()) { "
                      "work.origin.fail(error); continue; }")
        for law, original, replacement in (
            (queued, "work.observe_queue(deciding);\n        let key = work.key();",
             f"work.observe_queue(deciding);\n        {basis_gate}\n        let key = work.key();"),
            (queued, "keys.clear();\n        }",
             f"keys.clear();\n            {basis_gate}\n        }}"),
            (queued, "joined.retries.entry(key).or_default().push(work);",
             "distinct.push(work);"),
            (serial, "let refreshed = if request.validates_only()",
             "self.require_fresh_premises(premises)?;\n        let refreshed = if request.validates_only()"),
            (serial, "refreshed.map_err(Anomaly::with_prior_use_unknown)?;",
             "refreshed?;"),
            (serial, "if let Some(receipt) = self.retry_transaction(request, order, premises, None).await? {",
             "self.require_fresh_premises(premises)?;\n        if let Some(receipt) = self.retry_transaction(request, order, premises, None).await? {"),
            ("the fresh typed order checks its serving scope",
             "Box::pin(self.require_scope_in_pool(scope.epoch, scope.pool.as_deref())).await.map_err(Anomaly::with_prior_use_unknown)?;",
             "let _ = scope;"),
            ("Data binds to the ordered writer without reading the speculative snapshot",
             "let epoch = self.status.borrow().seated_epoch.ok_or_else(no_writer)?;",
             "let epoch = self.snapshot.borrow().as_ref().filter(|snapshot| snapshot.decision.is_live()).ok_or_else(no_writer)?.seat.epoch.0;"),
            (route, "match self.writer(&admitted, &name, writer_epoch, opens).await? {",
             "match self.at_writer_for(&admitted, &name, writer_epoch, true).await? {"),
            (route, "let replies = self.submit_session(request).await.map_err(WriteStatus::unappended)??;",
             "let replies = self.submit_session(request).await??;"),
            ("fresh epochs require the serving pipeline predecessor",
             "writer.pipeline.meta().index().check_structural_epochs(expected)",
             "self.durable_transactions().head().meta.index().check_structural_epochs(expected)"),
            ("an expectation holds only where each epoch that it names holds",
             "Ok(catalog && erasure && domains)",
             "Ok(erasure && catalog)"),
            ("an expectation holds only where each epoch that it names holds",
             "Self::held(entry.epoch, epoch)?",
             "true"),
            ("requiring and checking epochs give one verdict",
             "if self.holds(expected, complete_erasure)? { Ok(()) } else",
             "if self.catalog == 0 { Ok(()) } else"),
            ("requiring and checking epochs give one verdict",
             "if holds { return Ok(observed); }",
             "return Ok(observed);"),
            ("a restore and a birth advance the catalog, the erasure epoch and every domain that is held",
             "            catalog: true,\n            erasure: true,",
             "            catalog: true,\n            erasure: false,"),
            ("a restore and a birth advance the catalog, the erasure epoch and every domain that is held",
             "domains: epochs.domains.iter().map(|(name, epoch)| (name.clone(), DomainAdvance::all(epoch.shape()))).collect(),",
             "domains: BTreeMap::new(),"),
            ("each epoch that a change names goes up by the one step",
             ".or_insert_with(|| DomainEpoch::zero(advance.shape())).advance(*advance);",
             ".or_insert_with(|| DomainEpoch::zero(advance.shape()));"),
            ("each epoch that a change names goes up by the one step",
             "self.catalog = next_epoch(self.catalog, mask.catalog);",
             ""),
            ("a restore of the persisted fold advances every epoch that its head holds",
             "let mask = StructuralMask::all_of(self.head());",
             "let mask = StructuralMask::CATALOG_ONLY;"),
            ("a branch is born with every epoch of its parent's head advanced",
             "StructuralEpochHistory::inherited(structural_epochs.head().advanced_all())",
             "StructuralEpochHistory::inherited(structural_epochs.head().clone())"),
            ("a branch and a restore of the embedded engine advance every epoch of its head",
             "        state.epochs = Arc::new(self.state.epochs.advanced_all());",
             "        state.epochs = Arc::clone(&self.state.epochs);"),
            ("a branch and a restore of the embedded engine advance every epoch of its head",
             "Arc::make_mut(&mut state).epochs = Arc::new(self.state.epochs.advanced_all());",
             ""),
            ("later epoch checks cannot share the wave predecessor",
             "if index != 0 && input.premises.epochs.is_some() { break; }", ""),
            ("an ended basis preserves the typed reason with an indeterminate key effect",
             '"The speculative basis generation ended").with_prior_use_unknown()',
             '"The speculative basis generation ended")'),
            ("the Submit wire effect for an ended basis does not depend on handoff",
             "let ended_submit = verb == Verb::Submit && matches!(reason, Reason::GenerationEnded(_));",
             "let ended_submit = false;"),
            ("a submit session is spent by a refusal that leaves its request open",
             "next: (!ends).then_some(self),", "next: Some(self),"),
            ("the submit driver takes a request only with the session that the last reply gave back",
             "next = submitted.next;", "next = Some(verbs::SubmitSession::new(binding));"),
        ):
            self.check_rejected_replacements("speculative-submit-settlement", law, original, (replacement,))

    def test_import_origin_is_checked_on_both_replay_paths(self):
        origin = "the signed import names the child and the lost predecessor at the opened cut"
        for law, original, replacement in (
            ("uncovered frames check the imported origin before replay",
             "opening.check_import(at, &state)", "opening.check_import(Lsn(2), &state)"),
            ("incremental replay checks the opened origin before applying the entry",
             "opening.check_import(lsn, &state)", "opening.check_import(Lsn(2), &state)"),
            ("incremental replay checks the opened origin before applying the entry",
             "state.read_back(stored, opening.digest)", "state.read_back(stored, stored)"),
            ("replay refuses until the applied position reaches the selected end",
             "let DecodedEntry { entry, charge, .. } = opening;", "let DecodedEntry { entry, .. } = opening; let charge = 1;"),
            (origin, "digest: state.imported_digest,", "digest: Some(self.digest),"),
            (origin, "lost: meta.succeeds_loss(),", "lost: None,"),
            (origin, "time: root.root_publish.t_through.0,", "time: 0,"),
            (origin, "child: meta.head().basis.database_id(),", "child: [0; 16],"),
            (origin, "version: root.root_publish.frontier.0,", "version: 1,"),
            (origin, "birth::check(at.0, self.imported.as_deref(),", "birth::check(at.0, None,"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (replacement,))
        self.check_rejected_replacements(
            "inherited-restore", "restore compares the predecessor with the selected imported image",
            "imported.predecessor().into_bytes(), imported.birth_version().0, imported.root_publish.t_through.0,",
            ("predecessor, imported.birth_version().0, imported.root_publish.t_through.0,",
             "imported.predecessor().into_bytes(), imported.birth_version().0, point.cut.system_time.0,"),
        )
        self.check_rejected_replacements(
            "inherited-restore", "a rebuilt root names no archived run", "&meta.rebuilt()", ("meta",))
        self.check_rejected_replacements(
            "inherited-restore", "a rebuilt root is written only for the database whose rows its coverage counts",
            "self.covered.database() != owner || meta.head().basis.database != owner",
            ("meta.head().basis.database != owner", "self.covered.database() != owner", "false"))
        for law, original, mutants in (
            ('a rebuild counts every file that the catalog and the archive list, and the live index',
             'for run in reader.resolve_cold_files(table, None).await? { sources.add(&run)?; }',
             ('',)),
            ('a rebuild counts every file that the catalog and the archive list, and the live index',
             'held: held.unwrap_or(0), tally',
             ('held: 0, tally',)),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'answer(selected, filed, filed && still_live(event))',
             ('answer(selected, filed, false)', 'answer(true, filed, filed && still_live(event))')),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'let kept = at_cut(row)?.and_then(',
             ('let kept = row.and_then(',)),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'judged(&event, selected, file).map(|()| event)',
             ('Ok(event)', 'judged(&event, true, file).map(|()| event)')),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'let account = sources.settle(&scope)?;',
             ('let account = RebuildAccount::over(0);',)),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             '            Err(why) => return sources.leave(file, &why),\n        };\n        match &by_row',
             ('            Err(_) => return Ok(()),\n        };\n        match &by_row',)),
            ('a rebuild records missing versions only after matching file counts',
             'let matches_count = rebuild_count(held, rows.row_count());',
             ('let matches_count = true;',)),
            ('a rebuild records missing versions only after matching file counts',
             'holds_every_row(matches_count, closed)', ('holds_every_row(true, closed)',)),
            ('rebuilt coverage uses each table report and the first missing batch time',
             'rebuild_gap(oldest.0, self.missing.get(table).copied())',
             ('rebuild_gap(oldest.0, Some(None))', 'None')),
            ('rebuilt coverage uses each table report and the first missing batch time',
             'find_map(|at| missing_time(*at, self.times.contains(at)))',
             ('find_map(|at| missing_time(*at, !self.times.contains(at)))',)),
            ("a rebuilt file closes the account of its table's sources",
             'let closed = account.closes(u64::from(rows.row_count()));',
             ('let closed = true;',)),
            ("a rebuilt file closes the account of its table's sources",
             'holds_every_row(matches_count, closed)', ('holds_every_row(matches_count, true)',)),
            ('a rebuild asks the mask only about a version its own file lacks through the cut',
             '2 * (size_of::<RowVersion>() + 1)', ('size_of::<RowVersion>()',)),
            ('a rebuild asks the mask only about a version its own file lacks through the cut',
             'rebuild_row(header.position.map(|position| position.transaction.0), self.cut.0)',
             ('rebuild_row(header.position.map(|position| position.transaction.0), 0)',)),
            ('a rebuild asks the mask only about a version its own file lacks through the cut',
             'asks_file(owed, || written.contains(&header.version()))',
             ('asks_file(true, || written.contains(&header.version()))', 'Some(true)')),
            ('a rebuild asks the mask only about a version its own file lacks through the cut',
             'oldest_lacking(at, file, ||', ('oldest_lacking(at, Some(true), ||',)),
            ('a rebuild asks the mask only about a version its own file lacks through the cut',
             'memory)?, EventMask::Erase,', ('memory)?, EventMask::Retain,',)),
            ('a read and a count of what it leaves out share one decision',
             'trie.clip_event(event).ok_or(RebuildReason::Capped)?',
             ('trie.clip_event(event).ok_or(RebuildReason::Above)?',)),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, mutants)

    def test_retained_segment_uses_the_same_stand_and_successor(self):
        for original, mutant in (
            ("selection::select(at.0, &self.segment, &self.tail, |segment| segment.genesis.base.0)?",
             "selection::select(at.0, &self.segment, &[], |segment| segment.genesis.base.0)?"),
            ("selection::select(at.0, &self.segment, &self.tail, |segment| segment.genesis.base.0)?",
             "selection::select(at.0, &self.segment, &self.tail, |_| self.segment.genesis.base.0)?"),
            ("Some((segment, end.map(Lsn)))", "Some((segment, None))"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "the stand passes exact bases and keeps the selected segment and immediate successor",
                original, (mutant,),
            )

    def test_retained_replay_requires_every_evidenced_position(self):
        for original, mutant in (
            ("Span::Through(n) => self.records_for_replay(from..=Lsn(n)),", "Span::Through(_) => self.probe_for_replay(from),"),
            ("reading.span(newest)", "reading.span(Some(1))"),
            ("reading.trimmed(trimmed.0, records.head().map(|seen| seen.0))", "reading.trimmed(trimmed.0, None)"),
            ("reading = next;", "reading = Reading::of(target.0);"),
            ("reading.settle(records.head().map(|seen| seen.0), newest)", "reading.settle(None, newest)"),
            ("reading = reading.take(lsn.0, frame).ok_or_else(gap)?;",
             "reading = reading.take(reading.from(), frame).ok_or_else(gap)?;"),
            ("Err(ScanError::Gap) => return Err(gap()),", "Err(ScanError::Gap) => break,"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "retained replay requires the entire evidenced range and sealed predecessors",
                original, (mutant,),
            )
        for original, mutant in (
            ("let active = sealed_end.is_none();", "let active = true;"),
            ("head: page.committed, active, records", "head: page.committed, active: true, records"),
            ("head: Lsn(committed), active, records", "head: Lsn(committed), active: false, records"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "the page carries the serving stand across the read", original, (mutant,),
            )
        for original, mutant in (
            ("this.head.map(|seen| seen.0)", "None"),
            ("expected.0, probe, next.active", "expected.0, true, next.active"),
            ("expected.0, probe, next.active", "expected.0, probe, true"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "only a probe can finish below the requested position", original, (mutant,),
            )
        self.check_rejected_replacements(
            "multi-replay", "extension errors stop only at the requested occurrence",
            "expected.0, at.0, ScanError::Read(error), ScanError::Regressed, ScanError::Gap,",
            ("at.0, at.0, ScanError::Read(error), ScanError::Regressed, ScanError::Gap,",
             "expected.0, at.0, ScanError::Gap, ScanError::Regressed, ScanError::Read(error),",
             "expected.0, at.0, ScanError::Read(error), ScanError::Gap, ScanError::Regressed,"),
        )
        ordered = "replay_order::deliver(current.floor.0, current.head.0, end.0, expected.0, at.0, bytes)"
        self.check_rejected_replacements(
            "multi-replay", "the shared scan validates each position against its page and selected end",
            ordered, (ordered.replace("expected.0", "at.0"),),
        )

    def test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results(self):
        cursor = "Delivery::Record(payload, next) => (payload, next.map(Lsn)),"
        for shell, law, original, replacement in (
            ("multi-replay", "each scan iteration resumes at the stored cursor until the inclusive end",
             "replay_order::page_limit(expected.0, end.0, PAGE_SIZE)",
             "replay_order::page_limit(start.0, end.0, PAGE_SIZE)"),
            ("multi-replay", "each scan iteration resumes at the stored cursor until the inclusive end",
             "replay_order::page_limit(expected.0, end.0, PAGE_SIZE)",
             "replay_order::page_limit(expected.0, end.0, usize::MAX)"),
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "resume(state.head.0, end.0, !state.records.is_empty())", "resume(state.head.0, end.0, false)"),
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "Resume::Verify => (Some(state.head), state.head)", "Resume::Verify => (None, state.head)"),
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "Resume::Advance(from) => (None, Lsn(from))", "Resume::Advance(from) => (None, state.head)"),
            ("multi-replay", "the shared scan validates each position against its page and selected end",
             cursor, cursor.replace("next.map(Lsn)", "None")),
            ("multi-replay", "resuming rechecks the applied record before extending the prefix",
             "if let Some(at) = verify.take() {", "if let None = verify.take() {"),
            ("multi-replay", "resuming rechecks the applied record before extending the prefix",
             "state.tail = Some(digest);\n                            state.stand_on", "state.tail = None;\n                            state.stand_on"),
            ("multi-replay", "replay uses the applied-record comparison",
             "anchor::readback(self.head.0, lsn.0", "anchor::readback(self.head.0, self.head.0"),
            ("multi-replay", "replay uses the applied-record comparison",
             "self.entry_sections.last() == Some(&entry.sections)", "true"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "if self.replayed_anchor(db_log, self.head, &bytes)?.is_none()", "if false"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "resume(self.head.0, head.0, false)", "resume(self.head.0, self.head.0, false)"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "db_log.unchanged_tail(self.head, self.log_floor)", "db_log.unchanged_tail(self.head, self.floor)"),
            ("multi-replay", "the unchanged head reads exactly one record and checks its page coordinates",
             "self.page(None, at, 1, commitment::OpeningPurpose::Read)", "self.page(None, at, PAGE_SIZE, commitment::OpeningPurpose::Read)"),
            ("multi-replay", "the page carries the serving stand across the read",
             "tail.advance(segment.id, from, &page).map_err(log_error)?;", ""),
            ("multi-replay", "the page carries the serving stand across the read",
             "tail.advance(segment.id, from, &page)", "tail.advance(page.segment, from, &page)"),
            ("multi-replay", "each scan iteration resumes at the stored cursor until the inclusive end",
             "read(stood, expected, limit)", "read(None, expected, limit)"),
            ("multi-replay", "the unchanged head reads exactly one record and checks its page coordinates",
             "floor.0, self.floor.0, self.head.0, self.records", "floor.0, floor.0, self.head.0, self.records"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "if end.is_none()", "if true"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "Ok(None) => (),", "Ok(None) => return Ok(None),"),
            ("multi-replay", "branch reuse requires matching the observed position and digest",
             "self.replayed_anchor(db_log, lsn, &bytes).map(|digest| digest.is_some())", "Ok(true)"),
            ("suspension", "the scan rejects pruned records and gaps and returns the first matching position",
             "let (at, bytes) = record.map_err(FindTxError::Scan)?;", "let Ok((at, bytes)) = record else { break };"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_adapter_retry_cannot_ignore_a_recorded_frame(self):
        law = "a recorded retry denies a frame and needs a clear scan from its stored attempt"
        self.check_rejected_replacements(
            "adapter-erase", law, "requested: fingerprint()?,", ("requested: original,",),
        )
        expired = "judge_step::ReceiptStep::KeyExpired => Err(Refusal::KeyExpired),"
        self.check_rejected_replacements(
            "adapter-erase", law, expired, ("judge_step::ReceiptStep::KeyExpired => {}",),
        )
        redacted = "judge_step::ReceiptState::Redacted { position: position.0 }"
        self.check_rejected_replacements(
            "adapter-erase", law, redacted, ("judge_step::ReceiptState::Absent",),
        )
        self.check_rejected_replacements(
            "adapter-erase", "the receipt-missing path checks the retry and records the attempt before transacting",
            "retry_key: submit.retry_key.clone(),\n            fingerprint,\n            outcome,",
            ("retry_key: Vec::new(),\n            fingerprint,\n            outcome,",),
        )

    def test_floor_retry_and_hold_sources_keep_their_evidence(self):
        retry = "only a distinct unpublished raise and an in-place roll permit one retry after an unreadable root"
        source = "the live hold comes from the current local log and its observed head"
        window = "a capped hold reads the matching checkpoint at zero floor and propagates missing evidence errors"
        report = "the clamp report only includes binding pins and needs a witness at the reported version"
        for law, original, mutant in (
            (retry, "if !raise_step::roll_past_cut(cut, raised)", "if !raise_step::roll_past_cut(cut, None)"),
            (retry, "finish_raised_floor(writer_epoch).await?;", "finish_raised_floor(writer_epoch).await;"),
            (source, "placed, self.db_log.seat()", "false, self.db_log.seat()"),
            (source, "self.reaction_history_at(log, &observed, None)", "Ok(None)"),
            (window, "cap.map(|v| v.0)", "None"),
            (window, "index.reaction_cut(roots, Version(end)).await?", "index.reaction_cut(roots, Version(end)).await.ok().flatten()"),
            (window, "checkpoint, Version(end), Version(0)", "checkpoint, Version(end), head.meta.floor_version()"),
            (report, "raise_step::pin_report(at, requested, clamp)", "raise_step::pin_report(at, requested, at)"),
            (report, "PinReport::Below => {}", "PinReport::Below => witnessed = true,"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_floor_raise_carries_the_clamp_through_publication_and_collection(self):
        admission = "the request is checked before clamping and the folded position rules out a second append"
        collection = "collection and answer retirement follow the observed effective floor"
        completion = "completion reads the first surviving batch and both independent floor witnesses"
        holds = "every source contributes to the same minimum including reactions and linked births"
        for law, original, mutant in (
            (admission, "if !raise_step::within_head(requested,", "if !raise_step::within_head(0,"),
            (admission, "raise_end(requested, clamp.map(|clamp| clamp.at))", "requested"),
            (admission, "if needs_record(raised_to, in_force,", "if needs_record(requested, in_force,"),
            (admission, "HistoryFloorRaised { position: Version(raised_to)", "HistoryFloorRaised { position: Version(requested)"),
            (admission, "finish_ordered_raise(writer_epoch, raised_to)", "finish_ordered_raise(writer_epoch, requested)"),
            (collection, "self.end_passed_answers(floor.position)", "self.end_passed_answers(raised_to)"),
            (collection, "history.collected_before, raised_to, floor.position", "history.collected_before, raised_to, raised_to"),
            (completion, "raised.time).await?", "raised.time).await.unwrap_or(None)"),
            (completion, "unfinished(expected, in_force, recorded)", "unfinished(expected, in_force, Some(in_force))"),
            ("the retention snapshot receives the observed reaction hold and window",
             "held_lane(after, through, window)", "held_lane(None, through, window)"),
            (holds, "hold(FloorHolder::Hold, after.0)", "hold(FloorHolder::Hold, u64::MAX)"),
            (holds, "hold(FloorHolder::ForkBirth, at);", "continue;"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_pending_fork_retention_uses_the_admitted_catalog_version(self):
        for law, original, mutants in (
            ("a pending fork clamps the version floor at its exact registered catalog's frontier",
             "logkeeper_contract::Lsn(pinned.at.0), pinned.root,",
             ("logkeeper_contract::Lsn(0), pinned.root,", "logkeeper_contract::Lsn(pinned.at.0), [0; 32],")),
            ("the selected fork version comes from the exact publication",
             "hold(FloorHolder::ForkBirth, root.root_publish.frontier.0);",
             ("hold(FloorHolder::ForkBirth, pinned.at.0);", "hold(FloorHolder::ForkBirth, root.through.0);")),
            ("the selected fork version comes from the exact publication",
             "let (_, root) = registered.image(self.store.as_ref()).await?;",
             ("let Ok((_, root)) = registered.image(self.store.as_ref()).await else { continue };",)),
            ("the pin record preserves the existing physical coordinate on disk",
             "at: self.pin.at.0, root: self.pin.root }.encode()",
             ("at: 0, root: self.pin.root }.encode()",)),
            ("a registered root opens its exact digest-bound catalog",
             "let image = object_at(store, self.database, self.through, named).await?;",
             ("let image = object_at(store, self.database, self.through, RootNamed::Catalog(self.digest)).await?;",)),
            ("a registered root opens its exact digest-bound catalog",
             "stands_as((root.root_publish.through.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))",
             ("root.root_publish.through == self.identity().0",)),
        ):
            self.check_rejected_replacements("floor-raise", law, original, mutants)

    def test_archive_certified_ranges_return_lsn_endpoints(self):
        self.check_rejected_replacements(
            "owner-seal-archive", "certified archive ranges preserve physical endpoints",
            "pub async fn certified_ranges(&self) -> Result<(Lsn, Vec<(Lsn, Lsn)>)>",
            ("pub async fn certified_ranges(&self) -> Result<(Version, Vec<(Version, Version)>)>",),
        )

    def test_multi_recovery_rejects_a_substituted_catalog_or_fold_digest(self):
        shell = "multi-replay"
        for comparison in (
            "!super::readback::names_publication(root.name.seq, root_publish.through.0, &root.digest, &root_publish.root)",
            "!head.catalog().matches_publication(root_publish).map_err(|error| refused(&error))?",
        ):
            self.check_rejected_replacements(
                shell, "open checks the published catalog and fold digests after installation",
                comparison, ("false",),
            )
        self.check_rejected_replacements(
            shell, "catalog comparison recomputes both digests from the same top page",
            "        Ok(crate::catalog::readback::same_image(&top, &fold, &publish.root, &publish.fold)",
            ("        Ok(crate::catalog::readback::same_image(&top, &fold, &top, &publish.fold)", "        Ok(crate::catalog::readback::same_image(&top, &fold, &publish.root, &fold)"),
        )

    def test_multi_replay_resume_checks_digest_epoch_and_payload(self):
        law = "replay uses the applied-record comparison"
        for original, mutant in (
            ("self.epoch.0, self.tail, Sha256::digest(bytes).into()", "self.epoch.0, None, Sha256::digest(bytes).into()"),
            ("Sha256::digest(bytes).into()", "[0; 32]"),
            ("                entry.epoch.0,\n", "                self.epoch.0,\n"),
            ("self.records.last() == Some(&entry.record)", "true"),
            ("db_log.decode(lsn, bytes)?", "db_log.decode(self.head, bytes)?"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_root_chain_requires_exact_resident_digests(self):
        for law, original, mutant in (
            ("a conflicting reread refuses before the tail digest changes",
             "self.index_frame(self.head, exact)?;", "let _ = self.index_frame(self.head, exact);"),
            ("a conflicting reread refuses before the tail digest changes",
             "if !self.resident_frames.bind(at.0, &digest)", "if false"),
            ("a conflicting reread refuses before the tail digest changes",
             "self.resident_frames.bind(at.0, &digest)", "self.resident_frames.bind(self.head.0, &digest)"),
            ("a trim keeps each suffix at the verified new base",
             "self.resident_frames.trim(floor.0);", "self.resident_frames.trim(self.head.0);"),
            ("each root read uses the exact inclusive digest window",
             "self.resident_frames.read(first.0, last.0)", "self.resident_frames.read(last.0, last.0)"),
            ("takeover propagates a digest conflict before advancing",
             ".retained_frame_batch(segment, at, Some(end))", ".retained_frame_batch(segment, at, None)"),
            ("takeover propagates a digest conflict before advancing",
             ".index_retained_batch(&packet, at, through)?", ".index_retained_batch(&packet, at, through).ok().flatten()"),
            ("takeover binds this database's verified batch at its signed positions",
             "through > self.head || witness.genesis.db.db.0.to_be_bytes()", "false || witness.genesis.db.db.0.to_be_bytes()"),
            ("takeover binds this database's verified batch at its signed positions",
             "seal.previous_last.0, seal.last.0, packet.frames()", "first.0 - 1, seal.last.0, packet.frames()"),
            ("takeover binds this database's verified batch at its signed positions",
             "|frame| frame.opening.header.digest()", "|_| [0; 32]"),
            ("takeover binds this database's verified batch at its signed positions",
             "Backfill::Conflict(at) => Err(log_record_regressed(Lsn(at)))", "Backfill::Conflict(_) => Ok(None)"),
            ("a missing digest window reads the entire range from the log",
             "state.frame_digests(from, target)", "state.frame_digests(from, from)"),
            ("a missing digest window reads the entire range from the log",
             "chain.extended(target.0, &frames, chain_link)", "chain.extended(from.0, &frames, chain_link)"),
            ("a missing digest window reads the entire range from the log",
             "chain.extended(target.0, &frames, chain_link)", "chain.extended(target.0, &[], chain_link)"),
            ("a published chain takes its digest and its position from one record",
             "FrameChain::anchored(publish.chain, publish.through.0)", "FrameChain::anchored(publish.chain, publish.frontier.0)"),
            ("a state starts from its opened root's chain or from the seed at its birth",
             "Some(root) => Some(published_chain(&root.root_publish)),", "Some(_) => None,"),
            ("a publication is applied only over the chain it names at its cut",
             ".is_some_and(|chain| chain.names(through.0, &publish.chain))", ".is_none_or(|chain| chain.names(through.0, &publish.chain))"),
            ("a publication is applied only over the chain it names at its cut",
             "tip, chain: self.chain, consumed }", "tip, chain: None, consumed }"),
            ("an imported birth supplies its image's admissions and chain to the frames its first root covers",
             "first.entry.check_import(first.at, &birth)?;", ""),
            ("a restore from a cold head links its frame to the chain of the root or image it parked at",
             "(None, Some(imported)) => rtdb_tx::replay::published_chain(&imported.root_publish),", ""),
            ("an image suffix extends the chain its publications are checked against",
             "state.index_frame(at, digest)?;", ""),
        ):
            self.check_rejected_replacements("root-chain", law, original, (mutant,))

    def test_publication_requires_checked_application_before_receipt_release(self):
        publication = "committed receipts are projected and acknowledged after successful application"
        installation = "coordinate and control failures propagate through the same publication result"
        prefix = "the applied head and every staged receipt match before retiring the ordered prefix"
        capture = "one captured transaction state retains the new evidence and the writer policy"
        for law, original, mutant in (
            (installation, "} else if !holds_rows {", "} else if false {"),
            (publication, "if let Err(error) = indexed.and_then(|()| state.stand_on_acknowledged(&packets)) {", "if false {"),
            (publication, "state.index_frame(at, exact)", "Ok(())"),
            (publication, "&mut state, &self.database.db_log, &mut frames,", "&mut state, &self.database.db_log, &mut [],"),
            (publication, "\n                            occupant.withdraw();", "drop(occupant);"),
            (publication, "Ok(()) => owned.installed(),\n            Err(error) => {\n                if let Some(occupant) = occupant { occupant.withdraw(); }",
             "Ok(()) => owned.installed(),\n            Err(error) => {\n                drop(occupant);"),
            (publication, "(Some(Box::pin(self.database.write_view().keep_full_evidence_packs(writer_epoch, &stand.segment, through)).await?), None)",
             "(None, None)"),
            (publication, "receipts.len() == group_size", "!receipts.is_empty()"),
            (publication, "live.writer.writer_epoch.epoch, writer_epoch.epoch,", "writer_epoch.epoch, writer_epoch.epoch,"),
            (publication, "live.writer.acknowledged, state.head,", "state.head, state.head,"),
            (publication, "allow_promotion, witnessed_only, live.serves(),", "allow_promotion, true, live.serves(),"),
            (publication, "receipts.len() == group_size, witnessed_only)", "receipts.len() == group_size, true)"),
            (publication, "if state.head != through {", "if state.head < through {"),
            (publication, "let transactions = TransactState::captured(state)?;", "let transactions = state.transactions.clone();"),
            (publication, "publication.install(&mut writer.pipeline, stream, through, runtime)", "Ok(Vec::new())"),
            (publication, "self.withdraw_writer();\n                return Err(error);", "return Err(error);"),
            (installation, "pipeline.acknowledge_applied(stream.version(through)?, transactions, receipts, runtime)",
             "Ok(receipts)"),
            (installation, "let version = stream.version(through)?;", "let version = Version(through.0);"),
            (installation, "for anchor in anchors { anchor.apply(pipeline)?; }", ""),
            (installation, "let receipts = pipeline.acknowledge(version.0)?;", "let receipts = Vec::new();"),
            (installation, "forward(before, pipeline.durable_position())", "forward(before, before)"),
            (installation, "let before = pipeline.durable_position();", "let before = 0;"),
            (capture, "state.replace_head(captured)?;", ""),
            (capture, "|head, held| head.keeping_successors_of(held).keeping_witness_of(held)", "|head, _| head"),
            (capture, "self.legal_erasure_bound = previous.legal_erasure_bound;", ""),
            (prefix, "promotion::pair(&self.in_flight, writes, InFlight::opening)", "Some(Vec::new())"),
            (prefix, "self.durable.cut() != state.transactions.cut()", "false"),
            (prefix, "self.durable.head().snapshot().tx_basis() != state.transactions.head().snapshot().tx_basis()", "false"),
            (prefix, "&mut self.in_flight, &receipts, through,", "&mut self.in_flight, &[], through,"),
            (prefix, "let next = applied.succeeding_writer(&self.durable);", "let next = applied;"),
            (prefix, "through, &mut self.durable, next,", "through, &mut self.durable.clone(), next,"),
            (prefix, "state.head().applied_version(), state.cut(),", "through, state.cut(),"),
            (prefix, "state.cut(), state.head().snapshot().tx_basis()", "state.cut(), None"),
            (prefix, "InFlight::opening, |decided, receipt| decided == receipt,", "InFlight::opening, |_, _| true,"),
            (prefix, "if drained.len() >= 16 {", "if false {"),
            (prefix, "*meta = Arc::new(meta.witnessed(lo));", ""),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_multi_writer_requires_won_authority_and_a_settled_cut(self):
        shell = "multi-replay"
        for original, mutant in (
            ("\n            || observed.head.version < installed.version", ""),
            ("observed.opened_by(writer.as_ref()).ok_or(Refusal::Fenced)?;", "Named::learn(true, observed.writer_epoch, None, 0, true);"),
            ("OnceLock::from((log.clone(), named.epoch()))", "OnceLock::from((log.clone(), observed.writer_epoch))"),
        ):
            self.check_rejected_replacements(shell, "a writer observes its exact won head before opening", original, (mutant,))
        law = "promotion derives the staged interval and reobserves authority after opening"
        for original, mutant in (
            ("*id == self.ready.segment && *end >= self.ready.through", "*end >= self.ready.through"),
            ("*end >= self.ready.through => *end", "true => *end"),
            ("self.handle.matches_observed_head(&current, successor_epoch.0)", "true"),
            ("self.handle.watch_applied().position() < parked_cut", "false"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        settled = "crate::acknowledged::settled(state.head, writer.acknowledged, writer.next, writer.pipeline.in_flight()).then_some(epoch)"
        self.check_rejected_replacements(
            shell, "a root cut waits for the acknowledged fold with no queued work", settled,
            ("true.then_some(epoch)", settled.replace("writer.pipeline.in_flight()", "0"), settled.replace("writer.next", "next(state.head)?")),
        )

    def test_writer_activation_requires_catch_up_ledger_refresh_and_epoch_validation(self):
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "self.database.hold_birth_erases(cold)?;", ("", "self.database.hold_birth_erases(cold).ok();"),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "let start = opened_from(&log, &oldest, &root)?;", ("", "let start = opened_from(&log, &segment, &root)?;"),
        )
        catch_up = "self.database.catch_up(through).await?;"
        refresh = "self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;"
        leave = "self.database.leave_settled_rows(cold).await?;\n            "
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check", catch_up,
            ("", "self.database.start_writer(writer_epoch, serving, census_fence, first, birth_at).await?;\n        " + catch_up),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "self.database.require_replay_from(opened)?;", ("", "self.database.require_replay_from(opened).ok();"),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check", "} else {\n            " + leave + refresh,
            ("} else {\n" + leave, "} else {\n            " + refresh, "} else {\n            " + leave + refresh.replace("await?;", "await.ok();")),
        )
        silent = "put_silent_mark_back(writer_epoch).await {\n            "
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check", silent + refresh,
            (silent, silent + refresh.replace("await?;", "await.ok();")),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "if self.database.require_prefix()?.epoch > writer_epoch.epoch {", ("if false {",),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            ".and_then(|replayed| claim.opens(start)?.serving(replayed))", (".and_then(|_| claim.reset())",),
        )

    def test_suspension_checks_the_wake_read_and_both_write_guards(self):
        wake = ("            Act::Seat { head: (version, place), standing, waits } => {\n"
                "                seat_grant(&standing, kind, &self.pool, &self.cell)?;")
        self.check_rejected_replacements(
            "suspension", "wake reads admission after the head and before the seal", wake,
            ("let standing = Standing::default();",
             wake.replace("seat_grant(&standing, kind, &self.pool, &self.cell)?;", "")),
        )
        for law, answer in (
            ("transaction admission requires erase only operations", "request: &GuardedWrite) -> Result<Admission> {\n"),
            ("a write admitted from a prepared decision requires erase only operations too", ") -> Result<(Admission, bool)> {\n"),
        ):
            admission = answer + "        self.database.require_admitted(transact_kind(request))?;\n"
            self.check_rejected_replacements(
                "suspension", law, admission,
                # A constant Write kind blocks erasure on a suspended database; no check at all admits writes.
                (admission.replace("transact_kind(request)", "RequestKind::Write"), answer),
            )
        classify = ("let erase_only = request.otherwise.is_empty() && "
                    "rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref());\n"
                    "    if erase_only { RequestKind::Erasure } else { RequestKind::Write }")
        shared = "rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref())"
        self.check_rejected_replacements(
            "suspension", "the erasure transaction kind requires erase-only operations", classify,
            # (a) any submit containing an erase classifies as erasure, which lets its writes through;
            (classify.replace(shared, "submit.all_ops().any(|op| matches!(op, rtdb_typed::submit::Mutation::Erase(_)))"),
             # (b) an erase-only submit classifies as a write, which blocks erasure;
             classify.replace("if erase_only { RequestKind::Erasure }", "if erase_only { RequestKind::Write }"),
             # an otherwise branch would pass as erasure;
             classify.replace("request.otherwise.is_empty() && ", ""),
             # the writer classifies by a predicate of its own, which diverges from the wake's (the conditions, the
             # empty submit and the alternative branch are bound on the shared function itself).
             classify.replace(shared, "!submit.ops.is_empty() && submit.all_adds().next().is_none() && "
                                      "submit.all_ops().all(|op| matches!(op, rtdb_typed::submit::Mutation::Erase(_)))")),
        )
        default = "let Some((_, submit)) = request.adapter_submit() else { return RequestKind::Write };"
        self.check_rejected_replacements(
            "suspension", "transaction admission is the write kind", default,
            (default.replace("RequestKind::Write", "RequestKind::Erasure"),),
        )
        self.check_rejected_replacements(
            "suspension", "transaction admission is the write kind",
            "if erase_only { RequestKind::Erasure } else { RequestKind::Write }",
            ("if erase_only { RequestKind::Erasure } else { RequestKind::Erasure }",),
        )
        branches = "self.ops.iter().chain(self.alternative.iter().flat_map(|alternative| &alternative.on_false))"
        self.check_rejected_replacements(
            "suspension", "a suspended transaction checks both operation branches", branches,
            ("self.ops.iter()", "self.alternative.iter().flat_map(|alternative| &alternative.on_false)"),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended transaction checks both operation branches",
            "Some(Condition::Adds(group)) => group.adds(),",
            ("Some(Condition::Adds(_)) => &[],",),
        )
        binding = "self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        match self.database.role()"
        self.check_rejected_replacements(
            "suspension", "an adapter binding admits the erasure kind and reads no submit", binding,
            # A Write binding refuses every submit on a suspended database, erasure included; no check skips quarantine.
            (binding.replace("RequestKind::Erasure", "RequestKind::Write"),
             binding.replace("self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        ", "")),
        )
        append = ("            crate::pipeline::suspension::require_append_admitted(self.admission, &self.db_log, &write.entry.record, "
                  "write.sections())\n                .map_err(AttemptError::BeforeAppend)?;")
        self.check_rejected_replacements(
            "suspension", "the append admission judges each write of a group", append, ("",),
        )
        self.check_rejected_replacements(
            "suspension", "both commit paths enforce the append backstop",
            "self.land(writer_epoch, writes).await.map(",
            ("self.append_unjudged(writer_epoch, writes).await.map(",),
        )
        filter_record = "let erasure = !commits_beyond_erasure(record, sections, log.record_facts())?"
        self.check_rejected_replacements(
            "suspension", "the append backstop rejects records that commit more than an erase",
            filter_record, ("let erasure = true", filter_record.replace("record, sections,", "record, &[],")),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scan supplies the transaction classifier and treats a gap as unread",
            "commits_beyond_erasure(record, sections, facts)?", ("false",),
        )
        self.check_rejected_replacements(
            "suspension", "the new writer uses its sampled admission",
            "database.open_writer_with_grant(won, grant).await?;",
            ("database.open_writer(won).await?;",),
        )
        self.check_forbidden_replacements(
            "suspension", "seated writers expose no admit_writes mutator",
            "    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }",
            ("    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }\n"
             "    pub fn admit_writes() {}",),
        )

    def test_prepared_fork_replays_before_parent_suspension_refusal(self):
        source = (ROOT / "rust/crates/cell/src/lifecycle/seats/fork.rs").read_text()
        reopen = "        if let Some((root, basis)) = self.prepared_fork_image(child, fork, selection.as_ref()).await? {"
        parent = (
            "        let parent_log = self.log(parent);\n"
            "        let (observed, moving) = self.forkable_parent(parent, &parent_log, version).await?;"
        )
        start = source.index(reopen, source.index("pub async fn prepare_fork("))
        end = source.index(parent, start)
        replay = source[start:end].rstrip()
        self.check_rejected_replacements(
            "suspension", "replay verifies its admitted staged cut and settles create-only birth before checking fresh parent admission",
            source[start:end] + parent,
            (f"{parent}\n\n{replay}",),
        )

    def test_a_list_of_forks_misses_none(self):
        for law, original, mutant in (
            ("a fork judges its parent again once its edge is open, so a list of the parent's forks misses none",
             "Act::Judge(edge) => match self.forkable_parent(parent, parent_log, version).await {\n",
             "Act::Judge(edge) => match Ok::<(), Anomaly>(()) {\n"),
            ("a fork judges its parent again once its edge is open, so a list of the parent's forks misses none",
             "                    Ok(()) => Told::Recorded(edge),\n", "                    _ => Told::Recorded(edge),\n"),
            ("every judgment of a fork's parent refuses a cut that a restore took back",
             "        if let Some(mark) = observed.undone_restore(&log.db, version)? {\n            return Err(Anomaly::cut_undone(",
             "        if let Some(mark) = observed.undone_restore(&log.db, version)?.filter(|_| false) {\n            return Err(Anomaly::cut_undone("),
            ("the judgment of a fork's parent reads its head afresh and refuses a suspended one",
             "        let moving = self.require_fork_parent(log, &observed, version, None).await?;",
             "        let moving = false;"),
            ("a fork in one step refuses an ended parent unless its sealed cut is retained",
             "        if ended && !self.retained_terminal_cut(&log, parent, &observed.head, Version(cut_position)).await? {",
             "        if false {"),
            ("the successor of a loss is refused once the lost database has ended",
             "        if matches!(&observed.head.value, Head::End { .. }) {\n            return Err(Anomaly::gone(format!(\"{lost} has ended\")));\n        }\n",
             ""),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "BirthPlan::Forked { parent, .. } => Some(self.arm_fork_edge(parent.db(), db, false).await?),",
             "BirthPlan::Forked { .. } => None,"),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "BirthPlan::LossSuccessor { lost, .. } => Some(self.arm_fork_edge(lost.db(), db, true).await?),",
             "BirthPlan::LossSuccessor { .. } => None,"),
            ("a list of forks reads the parent's head before its lineage register",
             "        let Some(head) = self.heads.head_view(parent).await? else { return Ok(None) };\n"
             "        let recorded = self.heads.recorded_forks(parent).await?;\n",
             "        let recorded = self.heads.recorded_forks(parent).await?;\n"
             "        let Some(head) = self.heads.head_view(parent).await? else { return Ok(None) };\n"),
            ("only a committed suspension pauses the forks of a parent",
             "Service::Suspending { .. } | Service::Resuming { .. }, .. } => ParentStands::Serving,",
             "Service::Suspending { .. } | Service::Resuming { .. }, .. } => ParentStands::Suspended,"),
            ("a list of forks reads the edges and the pending link before the children",
             "        Some(edit) => { under_way.insert(edit.child); }\n",
             "        Some(_) => {}\n"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_suspension_routes_retries_and_retires_the_observed_head(self):
        for law, original, replacement in (
            ("a retained retry outcome is returned before the lifecycle request drives again",
             "ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),",
             "ReceiptAdmissionStep::Replay(_) => return Err(unavailable()),"),
            ("the adapter renders every fresh or retained typed cell outcome for the requested verb",
             "let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;\n                match self.desk.admit(caller, &key, now, cell_req).await {\n                    Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),",
             "let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;\n                match self.desk.admit(caller, &key, now, cell_req).await {\n                    Ok(_) => Err(unavailable()),"),
            ("a matching Resume retry reuses its selected keeper decision",
             "if selected.order != order {",
             "if false {"),
            ("the suspend retry uses its register decision after reserving the key",
             "ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),",
             "ReceiptAdmissionStep::Replay(_) => {},"),
            ("a terminal seal checks admission after rereading the head",
             "} = standing {\n        return Err(identity.refusal(cut, pool, cell));",
             "} = standing {\n        return Ok(());"),
            ("either parked checkpoint retains a local undropped segment",
             "*chain == checkpoint.chain", "true"),
            ("either parked checkpoint retains a local undropped segment",
             "if key_step::undecided(missing.is_some(), latest.told()) {", "if false {"),
            ("either parked checkpoint retains a local undropped segment",
             "return Err(SegmentRetirementProbe::unresolved_refusal(&latest, missing.as_ref()));", "Ok(None)"),
            ("a verified park selects Resume before seating the exact successor",
             "resume_run::begin(selected.cut.head_version, selected.successor_epoch, found, looks)",
             "resume_run::begin(selected.cut.head_version, selected.cut.head_version, found, looks)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        # A cell directory read that woke its database, or bound a lifecycle route, before dispatch would refuse a
        # suspended database's evidence; one that dropped its typed writer epoch would read outside its binding.
        for verb in ("heads", "seals_after", "restore_chain", "fork_filter_opening", "feed_position", "pool_watch",
                     "pool_head_replay", "serving_scope", "confirm_scopes"):
            dispatch = (f"let backend = self.directory(&admitted, body.writer_epoch)?;\n"
                        f"        self.released(run(&admitted, verbs::{verb}(")
            self.check_rejected_replacements(
                "suspension", "Directory reads go directly to their evidence route", dispatch,
                ("let _ = self.lifecycle(&admitted);\n        " + dispatch, dispatch.replace("body.writer_epoch", "None")))
        grant_roots = "Ok(Response::new(verbs::grant_roots(heads, &body)?))"
        self.check_rejected_replacements(
            "suspension", "Directory reads go directly to their evidence route", grant_roots,
            ("self.lifecycle(&call)?;\n        " + grant_roots, "Ok(Response::new(verbs::grant_roots(&self.directory(&call, None)?, &body)?))"))
        # A data directory read that checked a writer scope first would refuse a suspended database's evidence.
        scope = "self.unbound(&admitted, body.writer_epoch).bound_scope().await.map_err(pre)?;\n        "
        dispatch = "let backend = self.heads(&admitted, body.writer_epoch)?;\n        let answer = run_until(&admitted, self.0.monotonic.as_ref(), deadline, verbs::sealed_changes("
        self.check_rejected_replacements(
            "suspension", "data directory reads go directly to their evidence route", dispatch, (scope + dispatch,))
        for verb, law in (
            ("RetainedFootprint", "data directory reads go directly to their evidence route"),
            ("LogicalCensus", "the logical census opens evidence independently of the serving epoch"),
        ):
            dispatch = f"self.released_directory(Verb::{verb}, request,"
            self.check_rejected_replacements(
                "suspension", law, dispatch, (scope + dispatch, dispatch.replace("request,", "request, body.writer_epoch,")))
        dispatch = "self.unary_directory(Verb::PendingRowDues, request, epoch,"
        self.check_rejected_replacements(
            "suspension", "pending row dues opens evidence at the admitted epoch", dispatch,
            (scope + dispatch, dispatch.replace("epoch", "Some(1)")))
        self.check_rejected_replacements(
            "suspension", "the directory executor opens the evidence route directly",
            "let heads = self.heads(&admitted, epoch)?;",
            ("self.at_writer(&admitted, &body.database, epoch).await?;\n        let heads = self.heads(&admitted, epoch)?;",))
        capabilities = (
            "Ok(Response::new(advertised_capabilities(self.supports_owner_feeds(), "
            "self.family_member_routing().is_some(), self.supports_owner_counters())))"
        )
        self.check_rejected_replacements(
            "suspension", "data directory reads go directly to their evidence route",
            ("let _controls = self.admit_controls(&admitted, request.metadata(), false)?;\n"
             "        Ok(Response::new(advertised_capabilities("),
            (("let _controls = self.admit_controls(&admitted, request.metadata(), false)?;\n"
              "        self.heads(&Admitted::of(&request)?, None)?;\n"
              "        Ok(Response::new(advertised_capabilities("),),
        )
        manifest = RULES / "suspension.json"
        forbid_check = next(
            check for check in json.loads(manifest.read_text())["checks"]
            if "the adapter does not persist or decode wire-encoded retry receipts" in check.get("forbid", {})
        )
        relative, = forbid_check["paths"]
        source = (ROOT / relative).read_text()
        anchor = "fn render_terminal_replay("
        self.assertEqual(source.count(anchor), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / relative
            target.parent.mkdir(parents=True)
            trial = root / "suspension.json"
            trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": forbid_check["forbid"]}]}))
            target.write_text(source)
            self.assertEqual(check_shell(SourceTree(root), trial), [])
            target.write_text(source.replace(anchor, "let _ = decode_reply; " + anchor, 1))
            failures = check_shell(SourceTree(root), trial)
            self.assertEqual(len(failures), 1, failures)
            self.assertIn("forbidden the adapter does not persist or decode wire-encoded retry receipts", failures[0])

    def test_suspension_requires_verified_parks_and_fresh_resume_epochs(self):
        for law, original, replacement in (
            ("one keeper Park seal installs the selected suspension at its parked cut",
             "let standing = standing.suspend_at(identity, cut, fence_sealed)?;\n                    Ok(Some(",
             "let standing = standing.clone();\n                    Ok(Some("),
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "SuspendWriter::Retired => return Err(", "SuspendWriter::Retired => drop("),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "let (cut, fence_sealed) = self.suspension_cut(db, before, parked, None).await?;",
             "let (cut, fence_sealed) = (parked.suspended_at(Version(at)), None);"),
            ("suspend returns the original fence selected by the Park seal",
             "        self.settle_or_withdraw(db, &tenancy, Some(&identity)).await?;\n        let (version, _, current) = self.heads.read_standing(db).await?;\n        require_live(db, &current)?;\n"
             "        if let Standing::Live { service: Service::Suspended { identity: held, fence: cut,",
             "        let (version, _, current) = self.heads.read_standing(db).await?;\n        require_live(db, &current)?;\n"
             "        if let Standing::Live { service: Service::Suspended { identity: held, fence: cut,"),
            ("what another caller left on the head is ended before a Suspend, a Restore or a Drop reads it",
             "match self.finish_left_resume(db, tenancy).await {", "match Ok::<(), Anomaly>(()) {"),
            ("a Suspend and a Drop withdraw a Resume that nobody can finish, only while no writer was seated under it",
             "        match self.withdraw_left_resume(db, suspend).await {", "        match Ok::<bool, Anomaly>(false) {"),
            ("a Suspend and a Drop withdraw a Resume that nobody can finish, only while no writer was seated under it",
             "version, writer_epoch, false), Left::Seat) { return Ok(false); }", "version, writer_epoch, false), Left::Seat) {}"),
            ("a Suspend takes over the suspension of the Resume that it withdraws in the same write, as the verified step says",
             "Withdrawal::TakenOver => suspend.cloned(),", "Withdrawal::TakenOver => None,"),
            ("a Resume under another key finishes the pending one and is answered by it when the verified rule says so",
             "if view.standing.is_resuming_for_another(&order) {", "if false {"),
            ("a Resume under another key finishes the pending one and is answered by it when the verified rule says so",
             "|| completed.answers(db, suspension, expected_cut) =>", "=>"),
            ("the selected suspension begins and completes at the same parked cut",
             "suspending.step(StandingEvent::CompleteSuspend { identity, cut, fence_sealed }).map_err(StandingRefusal::into_anomaly)",
             "Ok(suspending)"),
            ("only the exact previous suspended cut advances erase verification and keeps the original fence",
             "erase_step(cut.parked(), held, expected_head.parked(), next_cut.parked(), writer_epoch, non_erase_at)",
             "erase_step(cut.parked(), held, cut.parked(), next_cut.parked(), writer_epoch, non_erase_at)"),
            ("only the exact previous suspended cut advances erase verification and keeps the original fence",
             "verified_through: next.verified,", "verified_through: next_cut.head_position,"),
            ("either parked checkpoint retains a local undropped segment",
             "let genesis = checkpoint.genesis();\n        if !genesis.db.same_database(",
             "let CheckpointEvidence::Sealed { genesis, .. } = &checkpoint.evidence else { return Ok(None) };\n        if !genesis.db.same_database("),
            ("a verified park selects Resume before seating the exact successor",
             "let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, *fence, fence_sealed.as_ref()).await?;",
             "let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, SuspensionCut { head_version: view.version, ..*fence }, fence_sealed.as_ref()).await?;"),
            ("one keeper Park seal installs the selected suspension at its parked cut",
             "let (cut, fence_sealed) = self.suspension_cut(db, &current, cut, settled.as_ref()).await?;",
             "let (cut, fence_sealed) = (cut.suspended_at(Version(cut.head_position)), None);"),
            ("the version of a suspended cut is the one that the signed frame at it states",
             "let version = frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())?;", "let version = Version(at.0);"),
            ("a suspended cut at log position zero is refused unless its version is zero too",
             "if line.version(at)? != Version(0) { return Err(unsealed()); }", ""),
            ("suspend returns the original fence selected by the Park seal",
             "if held == *identity => Some((cut, sealed)),",
             "if held == *identity => Some((cut, None)),"),
            ("the pass over older segments carries out each step for the segment that the step names",
             "&retirements, uuid(span.segment), span.base, span.end,",
             "&retirements, uuid(span.segment), span.base, u64::MAX,"),
            ("the pass over older segments carries out each step for the segment that the step names",
             "                self.walk.descend();\n",
             ""),
            ("a description that nobody could read is told apart from one that nobody has",
             "return Ok(Told::Described(Description::Unread));",
             "return Ok(Told::Described(Description::Absent));"),
            ("a description that nobody could read is told apart from one that nobody has",
             "Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => None,",
             "Err(_) => None,"),
            ("a segment counts as gone only when its drop or its tombstone was confirmed",
             "Told::Went(self.send(span).await? == DropDisposition::Dropped)",
             "Told::Went(self.send(span).await? != DropDisposition::Pending)"),
            ("a segment counts as gone only when its drop or its tombstone was confirmed",
             "Told::Went(followed == DropDisposition::Dropped)",
             "Told::Went(true)"),
            ("the journal's rows reach the pass as they were read, oldest first",
             "base: record.extent.base, end: record.extent.end }",
             "base: record.extent.base, end: record.extent.base }"),
            ("the journal's rows reach the pass as they were read, oldest first",
             "settled: record.state.deadline().is_some(),",
             "settled: true,"),
            ("the walk calls a segment purged only on its tombstone",
             "SegmentRetirementProbe::Unresolved { .. } => Below::Unresolved(span),",
             "SegmentRetirementProbe::Unresolved { .. } => Below::Gone { span, opened: false },"),
            ("a key's state reaches the pass as the homes told it",
             "SegmentKeyState::Missing => JournalledKey::Missing,",
             "SegmentKeyState::Missing => JournalledKey::Destroyed,"),
            ("dropping covered segments honours suspension retention",
             "drop_covered(coverage, through,",
             "drop_covered(coverage, Lsn(u64::MAX),"),
            ("dropping covered segments honours suspension retention",
             "drop_through(published_reference.is_some(), &boundaries, drop_limit.0)",
             "drop_through(published_reference.is_some(), &boundaries, u64::MAX)"),
            ("dropping covered segments honours suspension retention",
             "ledger.drop_journalled_segment(log, &segment, end, basis, roots, unheld, || async {",
             "let _ = &segment;"),
            ("a suspended scan starts at or above the fence",
             "read_frontier::read_after(self.database.drop_limit()?.0, fence.at.0)", "self.database.drop_limit()?.0"),
            ("dropping segments checks both root coverage and the release limit",
             "drop_step::DropPass::begin(nexts, coverage.through.0, through.0)", "drop_step::DropPass::begin(nexts, coverage.through.0, u64::MAX)"),
            ("the first non erase remains sticky and prevents resume",
             "non_erase_at: next.non_erase,", "non_erase_at: non_erase_at,"),
            ("the first non erase remains sticky and prevents resume",
             "ResumeStep::NonErase(position) => return Err(StandingRefusal::NonEraseObserved { position }),",
             "ResumeStep::NonErase(_) => *retired_through,"),
            ("a non erasure increments the incident metric and names its position",
             'self.database.options.incidents.record(rtdb_observe::Incident::new(\n                    crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,\n                    crate::errors::SUSPENSION_NON_ERASE_RECORD.name,\n                    format!("The record at {} commits more than erasure under a suspension", lsn.0),\n                ).with_database(self.database.options.database.to_string()));', ""),
            ("the cold restore refuses a head changed since admission",
             "self.begin_restore(log, registers, expected, retry, scope.predecessor_epoch)",
             "self.begin_restore(log, registers, log.head().await?.version, retry, scope.predecessor_epoch)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "standing", "a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
            " && selected.verified_through == *verified_through;",
            (";",),
        )
        self.check_rejected_replacements(
            "standing", "a resume completes only with a writer epoch above the retired ones",
            "if successor_epoch != selected.successor_epoch {",
            ("if successor_epoch < selected.successor_epoch {",),
        )

    def test_suspension_scan_retries_gaps_without_releasing_an_unread_range(self):
        for law, original, replacement in (
            ("a suspended scan starts at or above the fence",
             "read_frontier::read_after(self.database.drop_limit()?.0, fence.at.0)", "self.database.drop_limit()?.0"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        for law, original, replacement in (
            ("a suspended scan succeeds only through its requested end", "Ok(Some(read)) => Scan::Through(read)", "Ok(_) => Scan::Through(end)"),
            ("a suspended scan succeeds only through its requested end", "Scan::Unavailable,", "Scan::Through(end),"),
            ("a suspended scan succeeds only through its requested end", 'Scan::Breach(error.context.get("position").and_then(|at| at.as_u64()))', "Scan::Breach(None)"),
            ("a suspended scan succeeds only through its requested end", "assess_scan(scan, end, through.0)", "assess_scan(scan, after, end)"),
            ("a rolled segment is released only when its reading found erasure",
             "read_frontier::release(reading,", "read_frontier::release(Some(SuspendedReading::Erasure),"),
            ("only a covered range skips the suspended scan",
             "read_frontier::needs_scan(from.0, through.0)", "false"),
            ("a writer extends the release cut without regression",
             "self.database.seat.segments_read = frontier;", "self.database.seat.segments_read = through.0;"),
            ("a rolled segment that a suspended writer keeps is judged against the deadline of an open erase",
             "self.database.write_view().page_kept_records(through).await", "Ok(())"),
            ("a park over an unread suspended tail is judged against the deadline of an open erase",
             "                self.page_kept_records(end).await?;\n", ""),
            ("kept suspended records raise their incident through the reclaim port on keeper time",
             "        self.database.options.reclaim.page_kept_suspension(&time, self.database.options.database, end.0, erase_by).await;\n", ""),
            ("a park refuses a suspended tail it could not read",
             "read_frontier::park(self.read_suspended(end).await?)", "read_frontier::park(None)"),
            ("a park refuses a suspended tail it could not read",
             "Park::Seal(position) => Ok(position),", "Park::Seal(_) => Ok(None),"),
            ("a park refuses a suspended tail it could not read",
             "                Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,", "                return Ok(None);\n                Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,"),
            ("a drop reads the rolled segments of a suspended writer before it takes the release limit",
             "        self.database.seat_lifecycle().release_read_segments().await?;\n", ""),
            ("a park reads its suspended tail through the end it cuts",
             "self.database.write_view().non_erase_through(end).await?;", "None;"),
            ("an erase park records what its writer read past the fence",
             "non_erase_at: parked.non_erase_at,", "non_erase_at: None,"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_suspension_reads_the_same_router_change_as_the_retry_tag(self):
        law = "router retries and erase admission read the same change"
        for original, replacement in (
            ("RouterChange::Activate { .. } => ChangeKind::Activate,", "RouterChange::Activate { .. } => ChangeKind::Taint,"),
            ("RouterChange::Retire { .. } => ChangeKind::Retire,", "RouterChange::Retire { .. } => ChangeKind::Stage,"),
            ("routers_step::router_erases(self.kind())", "routers_step::router_erases(ChangeKind::Retire)"),
            ("routers_step::request_tag(self.kind())", "routers_step::request_tag(ChangeKind::Activate)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "only resolution held copies and erasing router changes have the kernel erasure kind"
        for original, replacement in (
            ("Self::Write(_) => RequestKind::Write,", "Self::Write(_) => RequestKind::Erasure,"),
            ("Self::Resolve(_) | Self::HeldCopies(_) => RequestKind::Erasure,", "Self::Resolve(_) | Self::HeldCopies(_) => RequestKind::Write,"),
            ("if router.erases() => RequestKind::Erasure", "if !router.erases() => RequestKind::Erasure"),
            ("Self::RouterCalibration(_) => RequestKind::Write", "Self::RouterCalibration(_) => RequestKind::Erasure"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_suspension_keeps_the_kind_of_every_recorded_effect(self):
        law = "the append guard checks the exact recorded effect kind"
        for kind in ("Put", "Delete", "DeletePlaced", "Erase", "EraseIid", "EraseVersions", "FamilyErase",
                     "RowsOwed", "CountGroup", "CensusIndex", "FoldExpired", "Place", "HeldCopies",
                     "BindingPremise", "LineageAttach"):
            substitute = "Erase" if kind != "Erase" else "Put"
            self.check_rejected_replacements(
                "suspension", law, f"=> EffectKind::{kind},", (f"=> EffectKind::{substitute},",),
            )
        self.check_rejected_replacements(
            "suspension", law, "self.kind().commits_beyond_erasure()", ("false",),
        )

    def test_suspension_checks_bound_calls_but_allows_erases_and_tallies(self):
        for law, original, replacement in (
            ("reads check the writer scope after capturing each chunk",
             "let snapshot = reading.monotonic.now();\n                let scope = reading.check_read_scope(speculative, Some(snapshot)).await;",
             "let scope = reading.check_read_scope(speculative, None).await;"),
            ("reads check the writer scope after capturing each chunk",
             "authority_step::after_scope(failure, scope)", "authority_step::after_scope(failure, Ok(()))"),
            ("reads check the writer scope after capturing each chunk",
             "authority_step::after_scope(chunk, scope)", "authority_step::after_scope(chunk, Ok(()))"),
            ("reads check the writer scope after capturing each chunk",
             "\n    async fn read(&self, request: DecodedRead) -> std::result::Result<AdapterRead, CheckedReadFailure> {",
             "\n    pub(crate) async fn read(&self, request: DecodedRead) -> std::result::Result<AdapterRead, CheckedReadFailure> {"),
            ("a read publishes its delivery view only for a page that passed its checked read",
             "let read = match reading.checked_read_outcome(request).await {",
             "let read = match reading.read(request).await {"),
            ("a read publishes its delivery view only for a page that passed its checked read",
             "                    if page.is_ok() {\n",
             "                    if true {\n"),
            ("changes check the writer scope before polling and after capturing the page",
             "async fn interest_scope_after_snapshot(&self, snapshot: bijection_effects::Tick)",
             "async fn interest_scope_after_snapshot(&self, snapshot: std::time::Instant)"),
            ("changes check the writer scope before polling and after capturing the page",
             "let release = match request.interests.authorities_released(|call| call.interest_release_after_snapshot(snapshot)).await {",
             "let release = match request.interests.authorities_released(|call| async move { call.answer_release().await }).await {"),
            ("erases check the writer scope before dispatch",
             "self.bound_scope().await?;\n        self.erase_status_bound(request).await",
             "self.erase_status_bound(request).await"),
            ("typed erases carry the serving scope into ordered admission",
             "if let Err(reason) = self.check_reader_authority().await {\n            return unsettled(reason);",
             "if false {\n            unreachable!();"),
            ("typed erases carry the serving scope into ordered admission",
             "authority_step::submission_epochs(self.writer_epoch, writer.epoch.0, basis_generation.is_some())",
             "authority_step::submission_epochs(self.writer_epoch, writer.epoch.0, false)"),
            ("typed erases carry the serving scope into ordered admission",
             "epoch: current,\n                pool:",
             "epoch: self.writer_epoch.unwrap(),\n                pool:"),
            ("a transaction's metadata commits beyond erasure",
             "if tx.metadata().has_non_staging_edits() || tx.custody_edep().is_some() {\n        return true;", "if false {\n        return true;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_an_exchange_that_claims_to_have_appended_nothing_has_no_append(self):
        for law, original, replacement in (
            ("an append mark is only ever set, and one exchange's copies share it",
             "self.0.store(true, std::sync::atomic::Ordering::SeqCst)", "self.0.store(false, std::sync::atomic::Ordering::SeqCst)"),
            ("deciding an append marks the exchange that carries the request",
             "adapter.append.decide();", "let _ = &adapter.append;"),
            ("a moved decision is checked over the last decision in flight",
             "Arc::clone(durable.catalog()), Arc::clone(self.predecessor_meta())", "Arc::clone(durable.catalog()), Arc::clone(&durable.meta)"),
            ("an append candidate marks its request before it exists",
             "if let Some(request) = request { request.decide_append(); }", ""),
            ("a transaction's candidate names the write it orders",
             "self.unpublished(identity, frame, prepared, None, caller)", "self.unpublished(identity, frame, prepared, None, None)"),
            ("an exchange claims that it appended nothing only after its answer, uncancelled and unmarked",
             "!self.cancellation.is_cancelled() && !append.is_decided()", "!append.is_decided()"),
        ):
            self.check_rejected_replacements("appended-nothing", law, original, (replacement,))

    def test_a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights(self):
        law = "every possible erasure in a granted transaction requires erase rights before seat classification"
        self.check_rejected_replacements(
            "suspension", law, "if !super::grant::scope_step::grant_covers(request.uses_erasure(), erases) {",
            ("if transact_kind(request) == RequestKind::Erasure && !erases {", "if false {"),
        )
        self.check_rejected_replacements(
            "suspension", law, "Ok(transact_kind(request))", ("Ok(RequestKind::Erasure)",),
        )
        for source_law, original, replacement in (
            # The grant's rights are ignored: a grant without erase rights erases.
            ("a serial grant checks the scope using its erase rights",
             "self.require_scope_admitting(epoch, None, granted_kind(request, erases)?).await",
             "self.require_scope_admitting(epoch, None, granted_kind(request, true)?).await"),
            # The granted order checks the write kind's scope: a suspension blocks the granted erasure.
            ("a serial grant checks the scope using its erase rights",
             "Box::pin(self.require_granted_scope(request, epoch, erases)).await.map_err(Anomaly::with_prior_use_unknown)?;",
             "self.require_scope(epoch).await?;"),
            # The adapter's grant is dropped on the way to the decision, or a serving grant erases.
            ("a typed submission carries its grant to ordered admission", "grant: grant.as_ref(),", "grant: None,"),
            ("a typed submission carries its grant to ordered admission",
             "TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: false },",
             "TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: true },"),
        ):
            self.check_rejected_replacements("suspension", source_law, original, (replacement,))
        refusal = "a refusal reports the suspended scope and its optional fence"
        self.check_rejected_replacements(
            "suspension", refusal, "match self.suspension_evidence() {", ("match self.suspension_evidence().filter(|(_, fence)| fence.is_some()) {",),
        )
        self.check_rejected_replacements(
            "suspension", refusal, "*scope.database_id.0.as_bytes(), scope.writer_epoch",
            ("*scope.database_id.0.as_bytes(), 0", "*rtdb_log::log_address::database(db).as_bytes(), scope.writer_epoch"),
        )
        self.check_rejected_replacements(
            "suspension", refusal, "fence.map(|fence| (fence.version.0, fence.time_micros))",
            ("None", "fence.map(|fence| (fence.at.0, fence.time_micros))", "fence.map(|fence| (fence.version.0, None))"),
        )
        self.check_rejected_replacements(
            "suspension", "the default seat uses the initial grant", "Self::initial()",
            ("Self::Serving { retired_through: 1 }",),
        )
        verdict = "match scope_verdict(writer_epoch, current_epoch, self.retired_through(), self.is_suspended(), kind == RequestKind::Erasure) {"
        self.check_rejected_replacements(
            "suspension", "the retired floor and exact epoch are checked before suspended admission",
            "ScopeVerdict::Suspended => return self.require_unsuspended(db),",
            ("ScopeVerdict::Suspended => return Ok(()),",),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scope admits the erasure kind on its epoch alone", verdict,
            # Erasure still refused while suspended (the defect), its epoch unchecked, or every kind let through.
            (verdict.replace("kind == RequestKind::Erasure", "false"),
             verdict.replace("(writer_epoch,", "(current_epoch,"),
             verdict.replace("self.is_suspended(),", "false,")),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scope admits the erasure kind on its epoch alone",
            "self.require_scope_for(db, current_epoch, writer_epoch, RequestKind::Write)",
            ("self.require_scope_for(db, current_epoch, writer_epoch, RequestKind::Erasure)",),
        )
        self.check_rejected_replacements(
            "suspension", "an ungranted scope check is the write kind",
            "self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Write).await",
            # Every scoped call, a write's included, would pass a suspended scope.
            ("self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Erasure).await",),
        )
        for original, replacement in (
            ("authority_step::submission_epochs(self.writer_epoch, writer.epoch.0, basis_generation.is_some())",
             "authority_step::submission_epochs(None, writer.epoch.0, basis_generation.is_some())"),
            ("erases: cap.rights().contains(Right::Erase),", "erases: cap.rights().contains(Right::Write),"),
            # or the grant's expiry would not be the capability's.
            ("expiry: rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros()),",
             "expiry: rtdb_value::timestamp::Timestamp(i64::MAX),"),
        ):
            self.check_rejected_replacements(
                "suspension", "a capability supplies its explicit erase right and expiry at writer order", original, (replacement,))

    def test_an_erasure_s_own_puts_are_classified_by_origin_and_a_client_put_never_is(self):
        law = "an erasure's own puts are classified by their origin and a client put never is"
        for original, replacement in (
            # A client put on a suspended database classified as erasure-derived: a submit with any erase derives;
            ("if !submission.erased_only() { return None; }",
             "if !submission.kept_ops().iter().any(|op| matches!(op, Mutation::Erase(_))) { return None; }"),
            # or any submit derives.
            ("if !submission.erased_only() { return None; }", "let _ = submission.erased_only();"),
            # Held copies derived without a hold.
            ("if submission.kept_ops().iter().any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some())) {", "if true {"),
            ("tables.extend(crate::record_effect::held_tables());", ""),
            # Every put in an erase-only record is derived, whatever its table.
            ("Effect::Put { table, .. } => derived.contains(table),", "Effect::Put { .. } => true,"),
            # A member's resolution and a removal of unfinished copies post the changes of the rows that they erase. A record of
            # copies ahead of their erase derives those. Any other order of the database derives nothing.
            ("HeldCopiesStep::Removed { .. }, .. } => Some(posted_changes(effects)),", "HeldCopiesStep::Removed { .. }, .. } => None,"),
            ("Effect::HeldCopies { step: HeldCopiesStep::Written { .. }, .. } => Some(crate::record_effect::held_tables()),", ""),
            ("            _ => None,\n        }),\n    };", "            _ => Some(posted_changes(effects)),\n        }),\n    };"),
            # The defect: no put is ever derived, so the backstop refuses the erase's change entries and held copies.
            ("effect.commits_beyond_erasure() && !derives(effect)",
             "effect.commits_beyond_erasure()"),
            # A router state write is erase work only when it taints the very model this record erases.
            ("taint && matched", "taint"),
            ("taint && matched", "matched"),
            (".filter(|effect| !router_taint(effect))", ".filter(|_| true)"),
            # An undecodable request would not fail closed.
            ("let submission = tx.decoded_request().ok().and_then(|request| request.submission());",
             "let submission = tx.decoded_request().ok().map_or(Some(&ERASE), |request| request.submission());"),
            # A cross-shard share bypasses the classification.
            ("beyond |= tx_commits_beyond_erasure(&tx);", "let _ = tx;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "the scan classifies resolved writes history windows and restores",
            "Some(EntryBatch::Application(tx)) => tx_commits_beyond_erasure(&tx),",
            ("Some(EntryBatch::Application(_)) => false,",),
        )
        for original, replacement in (
            # The scan would call a staged part or a client's turn clean.
            ("is_some_and(|edit| !edit.only_expires_releases())", "is_some_and(|_| false)"),
            ("Record::Reservation(turn) => turn_commits_beyond_erasure(&turn.event),", "Record::Reservation(_) => false,"),
            # The defect: a suspended database could not record a lapse, so it never finished an erasure purge.
            ("Record::Reservation(turn) => turn_commits_beyond_erasure(&turn.event),", "Record::Reservation(_) => true,"),
            ("if batch_beyond || record_beyond || structural {", "if batch_beyond || structural {"),
        ):
            self.check_rejected_replacements(
                "suspension", "the scan classifies resolved writes history windows and restores", original, (replacement,))
        # An older server would seal the record as more than erasure, and nothing clears that mark.
        self.check_rejected_replacements(
            "suspension", "a record that an older server counts as more than erasure is refused until every server reads it as erasure",
            "commits_beyond_erasure_to_an_older_server(record, sections)?", ("false",),
        )
        self.check_rejected_replacements(
            "suspension", "no gate over a pool tells what every server reads, so a suspended writer leaves lapses",
            "const LAPSES_COUNT_AS_ERASURE_EVERYWHERE: bool = false;", ("const LAPSES_COUNT_AS_ERASURE_EVERYWHERE: bool = true;",),
        )
        self.check_rejected_replacements(
            "suspension", "of the turn events only a lapse is recorded under a suspension",
            "ReservationEvent::Lapsed => false,", ("ReservationEvent::Lapsed | ReservationEvent::Ended => false,",),
        )

    def test_a_suspended_database_held_for_erase_answers_suspended_never_not_here(self):
        law = "a suspended database held for erase answers suspended, never NotHere"
        for original, replacement in (
            # The defect: a held erase-only seat answers any other use as not held, which ingress maps to NotHere;

            # the refusal is swallowed on its way out of the holding;
            ("Ok(Some(InUse { residency: self.me.clone(), db_id, attachment: entered? }))",
             "Ok(entered.ok().map(|attachment| InUse { residency: self.me.clone(), db_id, attachment }))"),
            # or the seat forgets that it is erase-only.
            ("erase_only_refusal(seated.grant, &self.log().database(db.0).db)", "None::<Anomaly>"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "request admission preserves the suspended refusal for every use except erasure",
            "return attachment.erase_only.clone().map(Err),", ("return None,",),
        )
        law = "ingress answers a held erase-only seat's suspended refusal, never NotHere"
        for original, replacement in (
            ("if let Some(target) = local()? { return Ok(target); }", "if let Some(target) = local().ok().flatten() { return Ok(target); }"),
            ("self.residency.wake_until(db_id, wake, budget).await?", "self.residency.wake_until(db_id, wake, budget).await.map_err(|_| unavailable())?"),
            ("hold: hold.ok_or_else(unavailable)?,", "hold: self.residency.use_holding_for(db_id, WakeKind::Demand).ok().flatten().ok_or_else(unavailable)?,"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_a_suspended_submit_exchange_wakes_for_erasure_only_on_an_erase_only_first_submit(self):
        law = "a suspended submit exchange wakes for erasure only on an erase-only first submit"
        for original, replacement in (
            # A write submit wakes a suspended database: every session opens as one that only erases;
            ("match self.writer(&admitted, &name, writer_epoch, opens).await? {",
             "match self.writer(&admitted, &name, writer_epoch, WriterVerb::Submit { writes: false }).await? {"),
            # or an erase status bound to a writer epoch wakes for erasure, or one under the database's own authority
            # does not.
            ("verb: WriterVerb::EraseStatus { at_epoch: decoded.writer_epoch.is_some() },",
             "verb: WriterVerb::EraseStatus { at_epoch: false },"),
            ("verb: WriterVerb::EraseStatus { at_epoch: decoded.writer_epoch.is_some() },",
             "verb: WriterVerb::EraseStatus { at_epoch: true },"),
            # The session binds a later submit's database, or the submit read ahead is lost, here or on the relay.
            ("let (name, writer_epoch) = (first.database.clone(), asked.copied());",
             "let (name, writer_epoch) = (String::new(), asked.copied());"),
            ("let (name, writer_epoch) = (first.database.clone(), asked.copied());",
             "let (name, writer_epoch) = (first.database.clone(), None);"),
            ("let mut pending = Some((first_decoded, first_charge, first_digest));", "let mut pending = None;"),
            ("let forwarded = async_stream::stream! {\n            yield first;",
             "let forwarded = async_stream::stream! {\n            let _ = first;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "a writer is asked again only as the verified step answers for its refusal"
        for original, replacement in (
            # Any refusal, or a call at a writer epoch, wakes for erasure;
            ("error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)), writer_epoch.is_some(),",
             "true, writer_epoch.is_some(),"),
            ("error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)), writer_epoch.is_some(),",
             "error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)), false,"),
            # or the refusal stands even for an erase-only submit.
            ("target = ingress.writer(name, admitted.principal(), admitted.origin(), purpose).await;", "let _ = purpose;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "the wake and the writer classify erasure from the same decoded first frame"
        for original, replacement in (
            # The defect: the wake requires a primary mutation the writer does not, so an erase-only alternative with no
            # primary mutation is erasure at the writer and never wakes a parked suspended database;
            ("let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) };",
             "let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) || first.mutations.is_empty() };"),
            # or reads the frame some other way than the writer's lowering.
            ("let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;",
             "let first_decoded = DecodedSubmit::decode(&SubmitRequest::default(), first_wire_bytes, admitted.memory())?;"),
            ("let mut pending = Some((first_decoded, first_charge, first_digest));",
             "let mut pending = Some((DecodedSubmit::decode(&SubmitRequest::default(), first_wire_bytes)?, first_charge, first_digest));"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "the writer lowers a submit's branches as the wake lowers them",
            "let (ops, alternative) = lower_branches(request, &rows)?;\n    Ok(SubmitTransaction {",
            # The writer lowers its own branches, which may diverge from the ones the wake classifies.
            ("let (ops, alternative) = (lower_mutations(&request.mutations, &rows)?, None);\n    Ok(SubmitTransaction {",),
        )
        self.check_rejected_replacements(
            "suspension", "the writer lowers a submit's branches as the wake lowers them",
            "tx::erases_only(&self.ops, self.alternative.as_ref())",
            ("!self.ops.is_empty() && self.ops.iter().all(|op| matches!(op, tx::Mutation::Erase(_)))",),
        )
        self.check_rejected_replacements(
            "suspension", "the hosted writer orders the same transaction that the suspended wake can classify",
            "let mut submit = transaction.bind(writer.db_log);",
            ("let mut submit = transaction.bind(rtdb_value::coord::LogId::from_bytes([0; 32]));",),
        )

    def test_scoped_delivery_checks_the_captured_page_with_the_conservative_lease(self):
        for shell, law, original, replacement in (
            ("suspension", "reads check the writer scope after capturing each chunk",
             "ReadScope::Captured(at) => self.bound_scope_after_snapshot(at).await", "ReadScope::Captured(_) => self.bound_scope().await"),
            ("suspension", "changes check the writer scope before polling and after capturing the page",
             "let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;\n"
             "        let snapshot = self.opened.monotonic.now();\n"
             "        let release = match request.interests.authorities_released(|call| call.interest_release_after_snapshot(snapshot)).await {",
             "let snapshot = self.opened.monotonic.now();\n"
             "        let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;\n"
             "        let release = match request.interests.authorities_released(|call| call.interest_release_after_snapshot(snapshot)).await {"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "let admission = self.seat.admission.suspension;",
             "let admission = WriterAdmission::Serving { retired_through: 0 };"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "seat.head_epoch().await", "cached_head(log).await"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "scope_step::pool_allowed(pool.map(|name| name == log.db.pool.name.as_str()))", "true"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "owns_head.then(|| seat.stand().fence_seen())", "Some(false)"),
            ("suspension", "the scope epoch is the seat's own only while it holds or owns the head",
             "Ok((authority::named_epoch(self.epoch.0, recorded.0, owns_head), owns_head))", "Ok((self.epoch.0, owns_head))"),
            ("restorable-floor", "reconciliation requires both the follower and a regional tombstone",
             "self.observed_drop(segment, key, port)", "Ok(Some(self.regional_segment_drop(segment)))"),
            ("restorable-floor", "reconciliation requires both the follower and a regional tombstone",
             "if matches!(port, key_step::Port::Pending) { return Ok(None); }", ""),
            ("suspension", "a retirement probe samples the exact key after its description attempt",
             "bound: segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()),", "bound: true,"),
            ("suspension", "a retirement probe samples the exact key after its description attempt",
             "let key = self.segment_key_state(db, id).await;", "let key = SegmentKeyState::Absent;"),
            ("seat-roll", "the segment lease checks monotonic elapsed time and both fence signals",
             "judge.clock.holds(&lease, stand.segment.db(), judge.quiet, holder_rate_ppm)", "true"),
            ("seat-roll", "the segment lease checks monotonic elapsed time and both fence signals",
             "judge.clock.holds(&lease, stand.segment.db(), judge.quiet, holder_rate_ppm)", "judge.clock.holds(&lease, stand.segment.db(), judge.quiet, 0)"),
            ("seat-roll", "only a quorum-acknowledged nonempty append publishes its send time",
             "*last = Some(HeadLease::latest(last.take(), next));", "*last = Some(next);"),
            ("seat-roll", "the lease start is read for this append before the append is handed to the writer",
             "let start = self.lease_clock.as_ref().map_or_else(LeaseStart::none, |judge| judge.clock.start());\n"
             "        let outcome = observed(&stand, writer.append_with_ceiling(at, records, max_wall_us, start));",
             "let outcome = observed(&stand, writer.append_with_ceiling(at, records, max_wall_us, start));\n"
             "        let start = self.lease_clock.as_ref().map_or_else(LeaseStart::none, |judge| judge.clock.start());"),
            ("seat-roll", "a seat stores the votes of its last acknowledged append before it takes the capability",
             "self.store_votes(&stand).await;\n        let writer", "let writer"),
            ("seat-roll", "a seat stores the votes of its last acknowledged append before it takes the capability",
             "self.store_votes(&stand).await;\n        let mut backoff", "let mut backoff"),
            ("seat-roll", "a seat stores the votes of its last acknowledged append before it takes the capability",
             "        self.keep_votes().await;\n        held.take()", "        held.take()"),
            ("seat-roll", "a park and a move store the seat's votes before their fence",
             "seat.writer.keep_votes().await;\n            seat.stand().mark_fenced();", "seat.stand().mark_fenced();"),
            ("seat-roll", "a park and a move store the seat's votes before their fence",
             "seat.writer.keep_votes().await;\n            // Until", "// Until"),
            ("seat-roll", "a repeated handoff never says of the earlier one that it did not apply",
             'if earlier { error.with_prior_use_unknown() } else { error }',
             'error'),
            ("seat-roll", "a repeated handoff never says of the earlier one that it did not apply",
             '            || self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen());\n        self.hand_off_epoch',
             ';\n        self.hand_off_epoch'),
            ("seat-roll", "a repeated handoff never says of the earlier one that it did not apply",
             'if from < epoch { refused.with_prior_use_unknown() } else { refused }',
             'refused'),
            ("seat-roll", "an adapter handoff stores the seat's votes before its fence",
             "seat.writer.keep_votes().await;\n", "\n"),
            ("seat-roll", "a takeover asks the keepers for their open votes once, before it seals over the segment",
             "log.keep_open_votes(&decided.value).await;\n", "\n"),
            ("seat-roll", "a quarantine successor asks the keepers for their open votes before it seals over the segment",
             "log.keep_open_votes(&head.value).await;\n", "\n"),
            ("seat-roll", "a fence waits a bounded time for its votes and never fails on them",
             "_ = self.monotonic.sleep(FENCE_WAIT) => {", "_ = std::future::pending::<()>() => {"),
            ("seat-roll", "only a quorum-acknowledged nonempty append publishes its send time",
             "stand.keep_votes(&verified);", ""),
            ("seat-roll", "only a quorum-acknowledged nonempty append publishes its send time",
             "capacity.acknowledge(&round, database, submits)", "capacity.acknowledge(&round, 0, submits)"),
            ("scoped-delivery", "a park invalidates the segment lease before sending its voluntary fence",
             "seat.stand().mark_fenced();\n            let fenced = ",
             "let fenced = "),
            ("scoped-delivery", "a park invalidates the segment lease before sending its voluntary fence",
             "seat.stand().mark_fenced();\n"
             "            let fenced = RecoveredEnd::of(seat.log.verifier.as_ref(), &seat.segment(),\n"
             "                seat.log.fence(&seat.segment()).await.map_err(write_anomaly)?)?;",
             "let fenced = RecoveredEnd::of(seat.log.verifier.as_ref(), &seat.segment(),\n"
             "                seat.log.fence(&seat.segment()).await.map_err(write_anomaly)?)?;\n"
             "            seat.stand().mark_fenced();"),
            ("scoped-delivery", "a move invalidates the segment lease before sending its voluntary fence",
             "seat.stand().mark_fenced();\n            let (end, chain)", "let (end, chain)"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published epoch refusal first",
             "peer_read_index(admitted.origin().relayed, &request_metadata, &request)?;", "None;"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published epoch refusal first",
             "request.describes || request.records_all_place_series()", "request.describes"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published epoch refusal first",
             "if let Some(status) = epoch_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {",
             "if let Some(status) = None {"),
            ("scoped-delivery", "the first grant binds its checked view and the opening page keeps the announced ceiling",
             "read_handoff(first_view.as_ref(), read_reply_kind(&first))", "read_handoff(None, read_reply_kind(&first))"),
            ("scoped-delivery", "the first grant binds its checked view and the opening page keeps the announced ceiling",
             "opening_ceiling(opening, announced.ceiling_us())", "opening_ceiling(opening, None)"),
            ("scoped-delivery", "the first grant binds its checked view and the opening page keeps the announced ceiling",
             "page.witnessed_hi_micros = Some(hi),", "page.witnessed_hi_micros = Some(0),"),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "read_handoff(view, read_reply_kind(&reply))", "read_handoff(view, ReplyKind::Refusal)"),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "service.release_page(&admitted, &release, &egress, grant, &announced).await?;\n                        trace_page(&service, &database, &reply);",
             "trace_page(&service, &database, &reply);"),
            ("certified-read-index", "certified delivery checks live database access before handing off pages",
             "self.check_read(admitted, call.database())?;\n        handoff(", "handoff("),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "service.release_page(&admitted, &release, &egress, grant, &announced).await?;\n                // With zero",
             "// With zero"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_dedicated_turn_stock_order_and_checkpoint_controls(self):
        for law, original, mutants in (
            ("a dedicated grant charges its exact lease and every turn without a recorded end before recording the redemption (P11)",
             "limits.require_stock(LiveCharge { lease_micros: grant.lease_micros }, &live)",
             ("limits.require_stock(LiveCharge { lease_micros: grant.lease_micros }, &[])",
              "limits.require_stock(LiveCharge { lease_micros: 1 }, &live)")),
            ("a local ordering snapshot is kept when its book or redemptions are present even without placement",
             "self.through_sequence == 0 && self.reservation_fence.is_none()", ("self.reservations.is_empty()",)),
            ("a local ordering snapshot is kept when its book or redemptions are present even without placement",
             "through_sequence: Some(self.through_sequence),", ("through_sequence: Some(0),",)),
            ("a fresh single-log grant reads its own database policy after deciding replay",
             "self.require_dedicated_turn()?;", ("",)),
            ("a fresh single-log grant reads its own database policy after deciding replay",
             "let limits = self.reservation_limits().await?", ("let limits = None",)),
            ("a snapshot carries the live turns (SHARD-v2 R40)",
             "turns: self.reservations.iter().map(|(&sequence, turn)| proto::ReservationEntry {",
             ("turns: self.reservations.iter().take(0).map(|(&sequence, turn)| proto::ReservationEntry {",)),
            ("a snapshot restores the live turns into the reservation journal (SHARD-v2 R40)",
             "through_sequence, fence, turns, receipts, |a, b|", ("through_sequence, fence, Vec::new(), receipts, |a, b|",)),
            ("checkpointed redemptions restore their full charge and only a recorded end frees the stock",
             "turn.lease_micros = Some(lease_micros);", ("",)),
            ("checkpointed redemptions restore their full charge and only a recorded end frees the stock",
             "self.reservations().map(move |(_, turn)| LiveCharge", ("self.reservations().filter(move |(_, turn)| turn.lapse > now.0).map(move |(_, turn)| LiveCharge",)),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "listed::every(snapshot.redemptions, ", ("listed::every(Vec::new(), ",)),
            ("a requester's deadline is the book's, which only shortens the turn (SHARD-v2 R40)",
             "book.reserve(basis.database_id(), incarnation, conflict, now, deadline, limits.turn_limits())",
             ("book.reserve(basis.database_id(), incarnation, conflict, deadline, deadline, limits.turn_limits())",)),
        ):
            self.check_rejected_replacements("reservation-order", law, original, mutants)

    def test_hosted_reservation_evidence_comes_from_the_deciding_conflict(self):
        shell = "reservation-order"
        for law, original, replacement in (
            ("checkpointed redemptions restore their full charge and only a recorded end frees the stock",
             "turn.lease_micros = Some(lease_micros);", ""),
            ("A conflict decided below an erase the head reflects records only a widened footprint",
             "if head.reflects_erase_above(deciding.predecessor) { conflict.widened() } else { conflict }", "conflict"),
            ("A widened footprint holds every table and every section the original depends on",
             "TableName::new(&section.table.schema, &section.table.table)))", "None))"),
            ("A widened footprint holds every table and every section the original depends on",
             "BTreeSet::from_iter(sections));", "BTreeSet::from_iter(sections.into_iter().take(1)));"),
            ("A census interval stands beside no other dependency, whether it is built or decoded",
             "if !census_alone(&projections) {", "if false {"),
            ("A census interval stands beside no other dependency, whether it is built or decoded",
             'assert!(census_alone(&self.projections), "a place census takes no other dependency");', ""),
            ("A census interval stands beside no other dependency, whether it is built or decoded",
             "            self.add(projection);\n", "            self.projections.push(projection);\n"),
            ("A decode checks that a census interval stands beside no other dependency",
             'serde(deserialize_with = "super::decode_projections", bound(', "serde(bound("),
            ("A census beside another dependency is found wherever it stands",
             "if projections[i].sections.is_census() {", "if false {"),
            ("A widened footprint holds every table and every section the original depends on",
             "rows.chain(entries).collect()", "rows.collect()"),
            ("Redemption records the lapsed turns before its grant",
             "unrecorded.into_iter().map(lapsed).collect();", "unrecorded.into_iter().take(1).map(lapsed).collect();"),
            ("Every stored turn that ended is recorded, however many",
             "for turns in turns.chunks(group) {", "if let Some(turns) = turns.chunks(group).next() {"),
            ("A turn has ended at its lapse or under a later restore",
             "!standing::stands(*sequence, turn.lapse, now, incarnation)).map(", "turn.lapse <= now.0).map("),
            ("A head checkpoint opens past every lapsed turn",
             "}?;\n        self.database.record_lapsed_turns(writer_epoch).await", "}"),
            ("A quiet writer replaces a root that holds a lapsed turn",
             "if flushed.is_none() && self.database.root_holds_lapsed_turn()? {", "if false {"),
            ("checkpointed redemptions restore their full charge and only a recorded end frees the stock",
             "self.reservations().map(move |(_, turn)| LiveCharge", "self.reservations().filter(move |(_, turn)| turn.lapse > now.0).map(move |(_, turn)| LiveCharge"),
            ("the local order compares the candidate before taking the grant and discards a deferred candidate",
             "order_local_candidate(&candidate, check, &reads, &head, buffers)).await?;",
             "let _ = order_local_candidate(&candidate, check, &reads, &head, buffers)).await;"),
            ("the local order compares the candidate before taking the grant and discards a deferred candidate",
             ("drop(reads);\n"
              "                let admission = admission.finish_staged(candidate.write().retained_batch_bytes())?;"), "drop(reads);"),
            ("the reservation lapse is exclusive at the candidate's ordered time",
             "candidate.cut().system_time >= lapse", "candidate.cut().system_time > lapse"),
            ("the local decision checks the turn and judges the candidate before taking the grant",
             "            checked.as_ref(),\n            &kernel,", "            None,\n            &kernel,"),
            ("the local decision checks the turn and judges the candidate before taking the grant",
             "let mut planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read)?",
             "let mut planned = stage_ordered(writer, decision, other_grant, writer_epoch, stream, family_mask_read)?"),
            ("the local grant ends in the same frame and bounds its append",
             "write.admit_before = Some(ticket.lapse());", ""),
            ("a deferred hosted submission orders again after progress or the blocking lapse",
             "result = applied.local_changed() => if result.is_err() { return Err(expired) },", ""),
            ("withdrawing a published tail ends its speculative generation",
             "self.next_generation();\n        order::withdraw_from(&mut self.in_flight, position)", "order::withdraw_from(&mut self.in_flight, position)"),
            ("a ticket of an earlier single-log incarnation returns the restore refusal",
             "match ticket_status(history, ticket.sequence())", "match ticket_status(history, u64::MAX)"),
            ("a ticket of an earlier single-log incarnation returns the restore refusal",
             "TicketHistory::Local(match head.meta.restore_coverage(head.ordering_position())",
             "TicketHistory::Local(match head.meta.restore_coverage(basis.position())"),
            ("a ticket of an earlier single-log incarnation returns the restore refusal",
             "RestoreCoverage::Last(mark) => Some((mark.at, mark)),", "RestoreCoverage::Last(_) => None,"),
            ("a ticket of an earlier single-log incarnation returns the restore refusal",
             "TicketCheck::Disabled => return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled)),",
             "TicketCheck::Disabled => return Ok(()),"),
            ("a conflict from a prior incarnation cannot replay its reservation grant",
             "if conflict.incarnation() != incarnation || ", "if "),
            ("a conflict from a prior incarnation cannot replay its reservation grant",
             "rtdb_tx::transact::reservation_restored(basis.database_id(), mark.at, mark.position, Some(mark.cap.0)),",
             "rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket),"),
            ("a hosted Submit compares its retained receipt before fresh ticket admission",
             "self.database.require_keyed_turn(turn)?;", ""),
            ("a fresh Publish is prepared only under an admitted order and turn",
             "self.require_keyed_turn(&turn).map_err(Anomaly::with_prior_use_unknown)?;", ""),
            ("the single-log book considers only current-incarnation reservations",
             "if standing::stands(sequence, live.lapse, now, incarnation)", "if live.lapse > now.0"),
            ("a local conflict receipt follows the durable redemption append after a first-grant lookup",
             "self.writes().append_group(writer, records).await?;", "let _ = records;"),
            ("a local conflict receipt follows the durable redemption append after a first-grant lookup",
             "match reservations.redemption_state(deciding, conflict.principal()) {", "match RedemptionState::Fresh {"),
            ("a single-log redemption is judged by the one rule home shares: the same attempt of the same caller replays its original grant and any other caller is refused (SHARD-v2 R40)",
             "RedemptionState::Replay(receipt) => return Ok(receipt.grant(basis.database_id())),", "RedemptionState::Replay(_) => {}"),
            ("a single-log redemption is judged by the one rule home shares: the same attempt of the same caller replays its original grant and any other caller is refused (SHARD-v2 R40)",
             "RedemptionState::Refused => return Err(Anomaly::from_code(", "RedemptionState::Refused => return Ok(receipt.grant(basis.database_id())), RedemptionState::Fresh => return Err(Anomaly::from_code("),
            ("the deciding frame supplies only the exact failed guard of its submission",
             "submit.all_guards().nth(*guard).cloned()", "submit.all_guards().next().cloned()"),
            ("the deciding frame supplies only the exact failed guard of its submission",
             "Decision::Answer(Receipt { reservation_guard, ..receipt })", "Decision::Answer(receipt)"),
            ("Publish redeems the assembled conflict through the same path as Submit",
             "let reserve_dedicated_turn_before = request.reserve_dedicated_turn_before_micros.map(Timestamp);", "let reserve_dedicated_turn_before = None;"),
            ("Publish redeems the assembled conflict through the same path as Submit",
             "self.add_conflict_reservation(writer.epoch.0, principal, &retry_key, &receipt, within, reserve_dedicated_turn_before, &mut result).await", "Ok::<(), Reason>(())"),
            ("Submit redeems its deciding conflict through the common hosted path",
             "self.add_conflict_reservation(epoch, principal, &retry_key, &receipt, within, reserve_dedicated_turn_before, &mut reply).await\n            .map_err(WriteRefused::settled)?;", ""),
            ("the hosted conflict returns a ticket only from a durable redemption",
             "let turn = attachment.redeem_adapter_conflict(epoch, evidence, deadline, &self.cancellation)",
             "let turn = arbitrary_grant(epoch, evidence, deadline, &self.cancellation)"),
            ("the hosted conflict returns a ticket only from a durable redemption",
             "lease_micros: turn.lease_micros,", "lease_micros: 0,"),
            ("hosted conflict evidence comes only from the actual unrecorded refusal and its deciding guard",
             "receipt.reservation_guard.as_ref()?", "return None;"),
            ("hosted conflict evidence comes only from the actual unrecorded refusal and its deciding guard",
             "head.reservation_incarnation(receipt.basis)?", "head.incarnation()"),
            ("a hosted conflict seal binds the authenticated answer dependency and effective authority",
             "witness.check_context(evidence.database, evidence.incarnation, scope)?;", ""),
            ("a hosted conflict seal binds the authenticated answer dependency and effective authority",
             "issuer.seal_read_token::<ReservationConflictToken>(&payload)?", "payload"),
            ("a reservation opens the deciding conflict only under its original authority and a retained predecessor",
             "evidence.principal != principal", "false"),
            ("a reservation opens the deciding conflict only under its original authority and a retained predecessor",
             "!retained.contains(&evidence.position)", "false"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "Arc::make_mut(&mut self.reservation_redemptions).insert(conflict, receipt)", "None::<ReservationRedemption>"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "self.reservation_redemptions.get(conflict)", "None"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "listed::every(snapshot.redemptions, ", "listed::every(Vec::new(), "),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "conflict.predecessor >= closed || turns.contains_key(&receipt.sequence);", "conflict.predecessor >= closed;"),
            ("A grant that a root could not carry is refused",
             "if next.snapshot_bytes() > MAX_SNAPSHOT_BYTES {", "if false {"),
            ("a new root passes a page name whose unit no key opens",
             "Err(error) if store.holds_another_unit(&key, &error).await? =>", "Err(error) if false =>"),
            ("Every root is read back before a page of it is stored",
             "    catalog.require_openable()?;\n    let mut candidate", "    let mut candidate"),
            ("Every root is read back before a page of it is stored",
             "    catalog.require_openable()?;\n    match write_candidate(", "    match write_candidate("),
            ("The writer folds its records before it appends them",
             "judged = judged.fold_reservation(record)?;", "let _ = record;"),
            ("the redemption rule replays the recorded caller's original grant, refuses any other caller and is fresh only for an identity never redeemed (SHARD-v2 R40)", "Ticket::new(database, self.sequence, lapse)", "Ticket::new(database, 0, lapse)"),
            ("the redemption rule replays the recorded caller's original grant, refuses any other caller and is fresh only for an identity never redeemed (SHARD-v2 R40)", "attempt: *attempt }, principal: *principal,", "attempt: *attempt }, principal: [0; 32],"),
            ("the redemption rule replays the recorded caller's original grant, refuses any other caller and is fresh only for an identity never redeemed (SHARD-v2 R40)", "receipt.is_none() && self.redeemed_by_another_attempt(conflict, principal);", "false;"),
            ("the redemption rule replays the recorded caller's original grant, refuses any other caller and is fresh only for an identity never redeemed (SHARD-v2 R40)", ".any(|(_, receipt)| receipt.principal == Some(principal))", ".any(|_| false)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_reservation_base_seam_preserves_the_journal_and_wire(self):
        shell = "reservation-order"
        for law, original, mutants in (
            ("the reservation book resumes above its supplied issued floor and installs the restore fence (SHARD-v2 R40, R60 §3 and V9′)",
             "book.resume_above(issued_floor.max(self.through_sequence));", ("book.resume_above(0);",)),
            ("replay folds a base Reservation only beyond the installed checkpoint (seam decision 4)",
             "self.transactions.fold_control(|meta| meta.fold_reservation(record))?;",
             ("let _ = record;",)),
            ("acknowledged Reservation records advance the base journal (seam decision 4)",
             "Record::Reservation(record) => Some(Anchor::Reservation(record.clone())),",
             ("Record::Reservation(_) => None,",)),
            ("the old outer Reservation tag 59 refuses before decoding (P11)",
             "if tag == 59 {", ("if tag == 61 {",)),
            ("the base checkpoint refuses the old placed layout even at version zero (seam decision 17 Q1)",
             "snapshots.section(\"rtdb.fold.ShardPlacementSnapshot\")",
             ("snapshots.section(\"rtdb.fold.ReservationEntry\")",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_restore_fences_every_earlier_reservation_and_a_successor_names_its_predecessor(self):
        """SHARD-v2 R60 §3, "Reservation book": no fold, the incarnation rule holds at every N; each law with its mutants."""
        shell = "reservation-order"
        for law, original, mutants in (
            ("a ticket of an earlier single-log incarnation returns the restore refusal",
             "TicketStatus::Restored(mark) => Err(rtdb_tx::transact::reservation_restored(",
             ("TicketStatus::Restored(mark) => Err(rtdb_value::error::Anomaly::cut_undone(",)),
            ("a ticket of the database this one succeeded is refused reservation-succeeded naming the successor and the cut (SHARD-v2 R60 §3)",
             "TicketStatus::Succeeded(succession) => Err(rtdb_tx::transact::reservation_succeeded(succession)),",
             ("TicketStatus::Succeeded(_) => Ok(()),",)),
            ("a ticket of the database this one succeeded is refused reservation-succeeded naming the successor and the cut (SHARD-v2 R60 §3)",
             "let history = if ticket.database() == basis.database_id()", ("let history = if ticket.database() != basis.database_id()",)),
            ("a ticket of the database this one succeeded is refused reservation-succeeded naming the successor and the cut (SHARD-v2 R60 §3)",
             "let cut = meta.shared_ancestor_through(other)?;", ("let cut = 0;",)),
            ("a placed database's restore lapses every live turn and fences every sequence it could have issued, at the restore itself (SHARD-v2 R60 §3)",
             "Arc::make_mut(&mut self.reservations).clear();", ("",)),
            ("a placed database's restore lapses every live turn and fences every sequence it could have issued, at the restore itself (SHARD-v2 R60 §3)",
             "let issued = issued_floor", ("let issued = 0u64",)),
            ("a turn issued before a restore whose record lands after it is never live, its conflict still consumed (SHARD-v2 R60 §3)",
             "self.reservation_fence.map(|fence| fence.through) }", ("None }",)),
            ("the restore fence round-trips a root and the rebuilt book refuses below it (SHARD-v2 R60 §3)",
             "if let Some(fence) = self.reservation_fence {\n            book.fence(fence);",
             ("if let Some(fence) = self.reservation_fence {\n            let _ = fence;",)),
            ("the restore fence round-trips a root and the rebuilt book refuses below it (SHARD-v2 R60 §3)",
             "let fence = book.fenced_through();", ("let fence = None;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_shared_admission_refuses_fresh_dedicated_turn_requests(self):
        shell = "reservation-order"
        self.check_rejected_replacements(
            shell, "Submit carries the dedicated authority requirement for either a ticket or a grant request (P11)",
            "require_dedicated_turn: super::publication_step::requires_turn(turn.attempt.is_some(), reserve_dedicated_turn_before.is_some()),",
            ("require_dedicated_turn: super::publication_step::requires_turn(turn.attempt.is_some(), false),",
             "require_dedicated_turn: super::publication_step::requires_turn(false, reserve_dedicated_turn_before.is_some()),"),
        )
        self.check_rejected_replacements(
            shell, "Publish forwards the dedicated authority requirement for either a ticket or a grant request (P11)",
            "let require_turn_support = requires_turn(turn.attempt.is_some(), reserve_dedicated_turn_before.is_some());",
            ("let require_turn_support = turn.attempt.is_some();",
             "let require_turn_support = reserve_dedicated_turn_before.is_some();"),
        )
        self.check_rejected_replacements(
            shell, "a dedicated turn admission checks the current writer epoch (P11)",
            "if let TransactionOrder::Bound { epoch } = order {\n            self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;\n        }",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "only mounted dedicated ordering admits a turn offer (P11)",
            "if matches!(self.options.reservation_policy, crate::ReservationPolicy::Fixed(Some(_))) {",
            ("if true {",),
        )

    def test_a_ticket_redeems_once_at_home_and_a_staged_publish_takes_its_turn(self):
        shell = "reservation-order"
        for law, original, mutants in (

            ("a hosted Publish orders under exactly its decoded dedicated ticket (SHARD-v2 R40)",
             "dedicated_turn(request.dedicated_turn.as_ref())",
             ("dedicated_turn(None)",)),
            ("a hosted Publish orders under exactly its decoded dedicated ticket (SHARD-v2 R40)",
             "visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, self.descendant_reader.clone(), &self.cancellation,", ("visibility, Default::default(), require_turn_support, custody_edep, write_admission, generation_lease, self.descendant_reader.clone(), &self.cancellation,",)),
            ("the database adapter passes a Publish's turn to the writer (SHARD-v2 R40)",
             "publish_publication_with_edep(admission, requirement, id, manifest, terminal.cloned(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader)",
             ("publish_publication_with_edep(admission, requirement, id, manifest, terminal.cloned(), within, visibility, Default::default(), require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader)",)),
            ("the writer queues a Publish with its turn and orders it again after a deferral (SHARD-v2 R40)",
             "turn: turn.clone(), require_turn_support, custody_edep, write_admission: write_admission.clone(),\n                generation_lease: generation_lease.clone(), adoption: probes.evidence(),\n                looked_up: Arc::clone(&looked_up), reply,", ("turn: Default::default(), require_turn_support, custody_edep, write_admission: write_admission.clone(),\n                generation_lease: generation_lease.clone(), adoption: probes.evidence(),\n                looked_up: Arc::clone(&looked_up), reply,",)),
            ("the writer queues a Publish with its turn and orders it again after a deferral (SHARD-v2 R40)",
             "Err(error) => self.reorder(&mut reordering, &mut applied, error).await?,",
             ("Err(error) => return Err(error),",)),
            ("the writer decides a Publish under the turn it queued (SHARD-v2 R40)",
             "db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, adoption, Some(looked_up))",
             ("db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, Default::default(), require_turn_support, custody_edep, write_admission, generation_lease, adoption, Some(looked_up))",)),
            ("a single-log Publish is decided under its turn, as a submission is (SHARD-v2 R40)",
             ".await\n            .with_turn(turn);", (".await;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r123_cutover_preserves_source_observations(self):
        for shell, law, original, mutants in (
            ('edep-mask-hit', 'R103 owner archive evidence includes the admission mask as well as the versioned register',
             'head.owner_read_evidence().edep_at(Version(version))', ('Ok(head.state().meta.index().edep_at(Version(version)))',)),
            ('edep-pinned-cover', 'CO-EDEP refusal exposes both the joined cover and each registry contribution',
             "ReadRefusal { reason, cover, placed, registry_covers, work }", ("ReadRefusal { reason, cover: None, registry_covers: Default::default(), work }",)),
            ('registry-discovery-edep', 'R103 a registry observation updates the individual dependency and the refusal maximum',
             'evidence.cover = joined;', ('',)),
            ('registry-discovery-edep', 'R103 a registry observation updates the individual dependency and the refusal maximum',
             'evidence.registry_covers.insert(owner, owner_join);', ('',)),
            ('registry-discovery-edep', 'R103 refusal metadata carries every observed owner and preserves relayed observations',
             'for owner in &refusal.registry_owners {', ('for owner in std::iter::empty() {',)),
            ('registry-discovery-edep', 'R103 refusal metadata carries every observed owner and preserves relayed observations',
             'refusal.registry_owners = evidence.registry_covers.into_iter().map(|(owner, dependency)|', ('refusal.registry_owners = std::iter::empty().map(|(owner, dependency)|',)),
            ('registry-discovery-edep', 'R103 Changes discovery refusals use the same read evidence encoder',
             'has_read_evidence(evidence.cover.is_some(), evidence.registry_covers.len())', ('has_read_evidence(evidence.cover.is_some(), 0)',)),
            ('registry-discovery-edep', 'R103 Changes discovery refusals use the same read evidence encoder',
             'attach_read_evidence(&mut refusal, evidence)', ('Ok(())',)),
            ('read-reply-edep', 'R103 the typed refusal declares its dependency with presence',
             'repeated RegistryOwnerEvidence registry_owners = 135;', ('',)),
            ('read-reply-edep', 'R103 every typed page and its witnesses carry the observed maximum',
             "edep_evidence,\n        audit: None,\n        epochs: None,\n        clock_bounds: None,\n        witnessed_lo_micros: read.witnessed_lo.map(|lower| lower.0),\n        witnessed_hi_micros: None,\n        signed_cut: None,\n        order_time_micros: read.order_time.map(|time| time.as_micros()),\n    })", ("edep_evidence: None,\n        audit: None,\n        epochs: None,\n        clock_bounds: None,\n        witnessed_lo_micros: read.witnessed_lo.map(|lower| lower.0),\n        witnessed_hi_micros: None,\n        signed_cut: None,\n        order_time_micros: read.order_time.map(|time| time.as_micros()),\n    })",)),
            ('read-reply-edep', 'R103 every typed page and its witnesses carry the observed maximum',
             'set_witness_edep(&mut wire, edep_evidence.as_ref());', ('',)),
            ('read-reply-edep', 'R103 status refusals preserve the serving peer and local maxima',
             'local.cover = local.cover.max(Some(dependency));', ('local.cover = Some(dependency);',)),
            ('read-reply-edep', 'R103 census status and page carry the admitted maximum',
             'edep::encode(custody_edep, edep::Opening::SingleLog, page.cut.basis.position())', ('Ok(None)',)),
            ('read-reply-edep', 'R103 a relayed point read requires and carries its peer maximum',
             'observe_refusal_edep_and_owners(&report, refusal)?;', ('',)),
            ('read-reply-edep', 'R103 a relayed point read requires and carries its peer maximum',
             'observe_wire_edep(report, refusal.admitted_edep())?;', ('',)),
            ('read-reply-edep', 'R103 a relayed point read requires and carries its peer maximum',
             'report.observe_registry_cover(owner.told_owner().map_err(pre)?, version).map_err(pre)?;',
             ('report.observe_registry_cover(owner.told_owner().map_err(pre)?, None).map_err(pre)?;',)),
            ('read-reply-edep', 'R103 a refused point read has already observed its cut and mask',
             'work.observe_cover(evidence.edep_at(version)?)?;', ('',)),
            ('read-reply-edep', 'R103 embedded point reads and refusals observe the same retained register and mask',
             ("if !queries.is_empty() {\n"
              "                report.observe_cover(state.custody_edep)?;"), ("if !queries.is_empty() {",)),
            ('read-reply-edep', 'R103 embedded point reads and refusals observe the same retained register and mask',
             'report.observe_cover(family.mask_cover(id)?)?;\n            }\n            (family.closed_units(id),', ('}\n            (family.closed_units(id),',)),
            ('read-reply-edep', 'R103 embedded census pages and refusals use the same report',
             'Ok(ObservedPage { page, order_time: self.order_time(), custody_edep: report.evidence().cover })', ('Ok(ObservedPage { page, order_time: self.order_time(), custody_edep: None })',)),
            ('read-reply-edep', 'R103 owner archives emit the observed maximum even when it is zero',
             'edep_evidence: edep::encode(dependency, edep::Opening::SingleLog, version).map_err(archive_refusal)?,',
             ('edep_evidence: None,', 'edep_evidence: edep::encode(dependency, edep::Opening::CriticalPlaced, version).map_err(archive_refusal)?,')),
            ('read-reply-edep', 'R103 an overtaking committed mask is observed before the refusal',
             "report.observe_cover(masks.admitted_custody_edeps().max())?;", ("",)),
            ('edep-restore-head-stamp', 'R123b a parked restore appends only with an admitted stamp',
             'if order == RestoreOrder::Stamp && let Some(cover) = custody_edep {', ('if order == RestoreOrder::Stamp { let cover = 0;',)),
            ('edep-restore-head-stamp', 'an awake restore appends its marker only where the order goes back, with the ordered cut',
             'history.ordered_restore(selected.cut().version(), false, true)?', ('history.ordered_restore(Version(floor.position), false, true)?',)),
            ('edep-restore-head-stamp', 'an awake restore names the ordered cut in its marker',
             'rewind_run::Point::Back { position, .. } => position,\n            };\n            let point', ('rewind_run::Point::Back { position, .. } => position.saturating_sub(1),\n            };\n            let point',)),
            ('edep-restore-head-stamp', 'a parked restore appends its marker only where the order goes back, with the ordered cut',
             'if order == RestoreOrder::Nothing { Ok(RestoreStep::Unchanged) } else { Err(unrooted_restore()) }',
             ('Ok(RestoreStep::Unchanged)',)),
            ('edep-restore-head-stamp', 'a parked restore appends its marker only where the order goes back, with the ordered cut',
             'position, cap: cap_time,', ('position: position.saturating_sub(1), cap: cap_time,',)),
            ('edep-restore-head-stamp', 'both restore routes order against the head that they meet',
             'order_step::ordered(cut.0, self.restore_head()?.0, custody, rooted)',
             ('order_step::ordered(cut.0, self.restore_head()?.0, custody, true)',)),
            ('edep-restore-head-stamp', 'R123b a parked restore appends only with an admitted stamp',
             'admission, Version(to.position), time, cover).await;', ('time, Default::default(), admission).await?;',)),
            ('edep-restore-head-stamp', 'R123b the Beacon joins the cover at the new version without rewinding',
             'with_stamped_restore_head(frame_version, cover, is_unwritten_birth)', ('with_stamped_restore_head(marker.cut, cover, is_unwritten_birth)',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_retained_lookahead_and_exact_replay_release(self):
        lookahead = "open chooses a root only after reading the bounded retained frames"
        release = "replay refuses until the applied position reaches the selected end"
        for law, original, mutant in (
            (lookahead, "RetainedEnd::Extension { at, .. } => Some(at.0)", "RetainedEnd::Extension { .. } => None"),
            (lookahead, "checkpoint::prepare(&mut decoded, predecessor.0, end.0, extension, |frame|",
             "checkpoint::prepare(&mut decoded, predecessor.0, end.0, None, |frame|"),
            (lookahead, "if opened.interrupted { retained_end } else { RetainedEnd::Complete }", "RetainedEnd::Complete"),
            (release, "return state.finish_read(end, verify.is_some());", "return state.finish_read(end, false);"),
            (release, "let anchor = checkpoint.as_ref().map(|(_, _, _, publication)| publication.0);",
             "let anchor = None;"),
            (release, "if let RetainedEnd::Extension { at, kind } = retained_end {\n"
             "            return Err(ReplayError::extension(state, at, end, kind, anchor));",
             "if let RetainedEnd::Extension { at, kind } = retained_end {\n"
             "            return Err(ReplayError::extension(state, at, end, kind, None));"),
            (release, "state.finish_read(end, false)", "Ok(state)"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_a_trimmed_replay_requires_a_root_or_the_adjacent_fork_basis(self):
        law = "a trimmed prefix needs a published root or a fork basis at its floor"
        for original, mutants in (
            ("at: Lsn(image.anchor)", ("at: end",)),
            ("decoded.first().filter(|first| first.at == floor)", ("decoded.first()",)),
            ("rtdb_value::counter::follows(floor.0, fork.catalog().through.0)", ("true",)),
            ("if root.is_none() && forked.is_none() && floor != Lsn(1) {",
             ("if root.is_none() && floor != Lsn(1) {", "if false {")),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_r87_checked_cutover_finishes_roots_and_floor(self):
        for shell, law, original, mutant in (
            ("reader-refuses-below-cutover-floor", "The sealed read floor includes the checked reader boundary",
             "pinned_floor = RestorableFloor { position, time_micros: None };", "let _ = position;"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_single_log_writer_uses_its_own_maintenance_and_census(self):
        for law, original, mutants in (
            ("A single log's retirement owner comes from its published job root (S3-R9 R6)",
             "self.job_root().map_or(RetirementOwner::Unavailable(HOME_OWNER), RetirementOwner::Local)",
             ("RetirementOwner::Unavailable(HOME_OWNER)",)),
        ):
            self.check_rejected_replacements("writer-base-homes", law, original, mutants)

    def test_r87_owner_page_mark_mutants(self):
        for law, original, mutants in (
            ("the aligned writer resumes at or above the durable Mark floor",
             "self.database.seat.witnessed.resume(replayed.witnessed, replayed.witnessed_bound());",
             ("", "self.database.seat.witnessed.resume(replayed.witnessed, None);")),
        ):
            self.check_rejected_replacements("owner-page-mark", law, original, mutants)

    def test_a_refused_fork_leaves_the_shared_edge_to_the_attempt_that_opened_it(self):
        for law, original, mutants in (
            ("a parked database's fork and loss successor are judged once its root is loaded, and a refusal leaves the shared edge open",
             "let selection = self.fork_cut(registered.at_checkpoint(&parent)?, from, ceiling).await?;",
             (("let selection = match self.fork_cut(registered.at_checkpoint(&parent)?, from, ceiling).await {\n"
               "            Ok(selection) => selection,\n"
               "            Err(error) => { rtdb_lineage::lineage::close_fork_edge(store, registered.database(), child).await?; return Err(error); }\n"
               "        };"),)),
            ("a parked database's fork and loss successor are judged once its root is loaded, and a refusal leaves the shared edge open",
             ("if rtdb_reclaim_ledger::collection::CollectionRecords::new(store).is_disposed(parent).await?\n"
              "            || !rtdb"),
             ("if !rtdb",)),
            ("a failed birth closes only the edge its own attempt opened",
             ("edge.child.0,\n"
              "            edge.attempt,"),
             (("edge.child.0,\n"
               "            Uuid::nil(),"),)),
            ("a failed birth closes only the edge its own attempt opened",
             ("edge.attempt,\n"
              "            None,"),
             (("edge.attempt,\n"
               "            Some(rtdb_value::timestamp::Timestamp(i64::MAX)),"),)),
            ("a retry finds a fork born only through the register of the child",
             ("}\n"
              "        let buffers = self.databases.opener().buffers();\n"
              "        let Some(cold) = rtdb_fold_persisted::durable_roots::born_object("),
             (("}\n"
               "        let buffers = self.databases.opener().buffers();\n"
               "        let Some(cold) = rtdb_fold_persisted::durable_roots::birth_object("),)),
            ("a failed birth closes only the edge its own attempt opened",
             "Ok(_) => { let _ = self.registers.timers().clear(&edge.marker).await; }",
             ("Ok(_) => {}",)),
        ):
            self.check_rejected_replacements("shard-lifecycle-guard", law, original, mutants)

    def test_a_loaded_mirror_is_exact_only_at_the_position_it_opened(self):
        for law, original, mutants in (
            ("writer activation follows replay and an epoch check",
             "through: through.0, preloaded: ledgers_preloaded, founder,",
             ("through: opened.0, preloaded: ledgers_preloaded, founder,",
              "through: through.0, preloaded: ledgers_preloaded, founder: true,",)),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_a_decision_is_staged_right_after_its_lookup(self):
        shell = "decision-lookup"
        for law, original, mutants in (
            ("a slot is vacant only where a lookup of the view found nothing in it",
             "            Some(stored) => Self::Taken(stored),\n",
             ("            Some(stored) if !stored.is_redacted() => Self::Taken(stored),\n            Some(_) => Self::Vacant(Vacant { anchor, namespace, key: key.clone(), view: PhantomData }),\n",)),
            ("a slot is vacant only where a lookup of the view found nothing in it",
             "find_receipt_at(view.reads, anchor, key, namespace)?", ("find_receipt_at(view.reads, Place::Home, key, namespace)?",)),
            ("a vacant slot belongs to one view", "    view: PhantomData<fn(&'v ()) -> &'v ()>,", ("    view: PhantomData<&'v ()>,",)),
            ("a vacant slot is compared with the slot that the record writes", "self.anchor == tx.anchor(),",
             ("true,",)),
            ("a vacant slot is compared with the slot that the record writes", "tx.receipt.key.as_bytes(), tx.receipt_namespace",
             ("self.key.as_bytes(), tx.receipt_namespace", "tx.receipt.key.as_bytes(), self.namespace")),
            ("taking a slot preserves every retained row and yields none only for a vacancy",
             "vacant_step::taken_receipt(self)", ("None",)),
            ("taking a slot preserves every retained row and yields none only for a vacancy",
             "vacant_step::Lookup<R, Vacant<'v>>", ("vacant_step::Lookup<R, ()>",)),
            ("the retained slot yields the exact stored reply including a denial",
             "Lookup::Taken(stored) => Some(stored)", ("Lookup::Taken(_) => None",)),
            ("only a test assumes a vacant slot", "    #[cfg(test)]\n    pub(in crate::transact) fn assumed(", ("    pub(in crate::transact) fn assumed(",)),
            ("a decision is staged over the head and the reads that its lookup used",
             "            let looked_up = vacant.spend(&tx).ok_or_else(invalid_record)?;\n", ("",)),
            ("a decision is staged over the head and the reads that its lookup used",
             "    fn decide<'v>(self, view: &View<'v>) -> Result<super::decide::Decision<'v>>;",
             ("    fn decide<'v>(self, view: &View<'_>) -> Result<super::decide::Decision<'v>>;",
              "    fn decide<'v>(self, view: &View<'v>) -> Result<super::decide::Decision<'static>>;")),
            ("a decision is staged over the head and the reads that its lookup used", "    let result = decide.decide(&view);",
             ("    let result = decide.decide(&view);\n    let head = newer;",)),
            ("a decision is staged over the head and the reads that its lookup used",
             "stage_record(head, &tx, route, memory, &reads)?;", ("stage_record(other, &tx, route, memory, &reads)?;",)),
            ("receipt advancement keeps the exact interval, erasure masks and residual key count",
             "reads.bring_forward(touched, &staged, cut, masks, admission).map(|keys| keys.len())",
             ("reads.bring_forward(touched, &staged, cut, masks, admission).map(|_| 0)",
              "reads.bring_forward(touched, &staged, cut, &LineageErasures::default(), admission).map(|keys| keys.len())")),
            ("the receipt conflict check covers every header and whole table writes",
             "batch.headers().iter().any(|event| event.iid == receipt_iid)",
             ("batch.headers().iter().take(1).any(|event| event.iid == receipt_iid)",)),
            ("the advanced lookup uses the judged candidate and its exact predecessor",
             "window_step::allow_rebind(self.judge_window(premise, reads), || {",
             ("window_step::allow_rebind(Ok(WindowVerdict::Clean), || {",)),
            ("the placement scan checks every candidate table against each retained write",
             "candidate_tables.keys().any(|table| {", ("candidate_tables.keys().take(1).any(|table| {",)),
            ("the placement scan checks every candidate table against each retained write",
             "window_step::non_home(decision.write.tables().get(table).map(|written| written.placement().is_home()))",
             ("window_step::non_home(None)",)),
            ("a moved decision keeps its missed lookup only if no later record wrote its receipt",
             "|| Self::has_receipt_iid_conflict(history.clone(), &table, iid),", ("|| false,",)),
            ("a moved decision keeps its missed lookup only if no later record wrote its receipt",
             "batch.header(0).map(|event| event.iid)", ("batch.header(1).map(|event| event.iid)",)),
            ("a moved decision keeps its missed lookup only if no later record wrote its receipt",
             "self.footprint_index.has_non_home_after(premise.mark.position),", ("false,",)),
            ("a moved decision keeps its missed lookup only if no later record wrote its receipt",
             "self.footprint_index.receipt_iid_touched_after(iid, premise.mark.position),", ("false,",)),
            ("a moved lookup is advanced only while it still finds nothing", "        receipt.visible().is_none()\n", ("        true\n",)),
            ("a wave member's receipt was written by no record after its snapshot",
             "        if let Some(iid) = receipt_iid && self.receipt_iid_touched_after(iid, snapshot) {\n            return false;\n        }\n", ("",)),
            ("a wave member's key is in no decision in flight and no earlier member, and its receipt is untouched",
             "if self.is_deciding(&identity) || wave_identities.contains(&identity) { return None; }", ("if self.is_deciding(&identity) { return None; }",)),
            ("a decision's append takes the position of the candidate that was staged, with no wait between",
             "    let at = writer.next;\n    let automatic", ("    let at = writer.next;\n    settle(stream).await;\n    let automatic",)),
            ("a decision's append takes the position of the candidate that was staged, with no wait between",
             "    let version = Version(candidate.cut().basis.position());\n    let next", ("    let version = grant.version;\n    let next",)),
            ("a wave member is looked up at the acknowledged head before it is validated",
             "                self.database.retry_transaction(request, input.order, input.premises, Some(prepared)).await,\n                Ok(None)\n",
             ("                self.database.retry_transaction(request, input.order, input.premises, Some(prepared)).await,\n                Ok(_)\n",)),
            ("a moved candidate is judged only after its key was looked up at the acknowledged head",
             "                if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n                    return Ok(Some(Planned::Answer(Unsent::Current(receipt))));\n                }\n",
             ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("a lookup and a test are the only makers of a vacant slot", "impl Vacant<'_> {\n",
             ("impl Vacant<'_> {\n    pub(crate) fn of(anchor: Place, namespace: Option<[u8; 32]>, key: RetryIdentity) -> Self {\n"
              "        Self { anchor, namespace, key, view: PhantomData }\n    }\n\n",)),
            ("a candidate comes from a decision at the head or from one of the two moves",
             "        self.unpublished(identity, context.frame, prepared, Some(footprint), Some(request)).map(Some)",
             ("        if kept { return self.unpublished(identity, context.frame, prepared, None, None).map(Some); }\n"
              "        self.unpublished(identity, context.frame, prepared, Some(footprint), Some(request)).map(Some)",)),
            ("a candidate is staged only by stage_ordered", "    admission.charge(charge)?;\n    Ok(Some(candidate))",
             ("    pipeline.stage_decided(candidate)?;",)),
            ("one call stages a candidate", "    let decision = writer.pipeline.stage_decided(candidate)?;",
             ("    let first = writer.pipeline.stage_decided(candidate)?;\n    let decision = writer.pipeline.stage_decided(first)?;",)),
            ("only a wave finishes a parallel move", "    admission.charge(charge)?;\n    Ok(Some(candidate))",
             ("    pipeline.finalize_parallel_rebound(identity, frame, payload, request)",)),
            ("only the grouped decision judges a moved candidate", "fn build_repair(",
             ("fn again() -> Result<Option<UnpublishedDecision>> { try_resolve_preresolved(pipeline) }\n\nfn build_repair(",)),
            ("no other module moves a decision", "    let decision = writer.pipeline.stage_decided(candidate)?;",
             ("    let decision = writer.pipeline.judge_preresolved(resolved, reads)?;",)),
            ("only the speculative head dispatches a decision", "    let decision = writer.pipeline.stage_decided(candidate)?;",
             ("    let decision = dispatch_request(&head, memory, reads, request, context, facts)?;",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
