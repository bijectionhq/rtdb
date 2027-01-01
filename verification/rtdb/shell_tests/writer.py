"""Mutation controls for the writer shells (spec/writer.allium)."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class WriterShellTests(ShellCase):
    def test_restore_refusal_and_replay_follow_the_same_retry(self):
        for law, original, mutants in (
            ("only a final refusal asks to give up the restore",
             "Told::Final(true), _) =>", ("Told::Final(_), _) =>",)),
            ("only a final refusal asks to give up the restore",
             "Ask::GiveUp, RestoreRun", ("Ask::Recorded, RestoreRun",)),
            ("the restore statement supplies its suspension basis to the refusal decision",
             "matches!(self.basis, RestoreBasis::Suspension { .. }), refusal", ("true, refusal",)),
            ("passing refusals stay open and fixed cut refusals require suspension",
             "RestoreRefusal::Passing => false", ("RestoreRefusal::Passing => true",)),
            ("passing refusals stay open and fixed cut refusals require suspension",
             "RestoreRefusal::NoCut => {\n            under_suspension", ("RestoreRefusal::NoCut => {\n            true",)),
            ("the order port releases only its own retry after recording a final refusal",
             "Ask::GiveUp => self.give_up().await", ("Ask::GiveUp => Told::Done",)),
            ("the order port releases only its own retry after recording a final refusal",
             "self.order.statement.refused_for_good(refusal)", ("true",)),
            ("the order port releases only its own retry after recording a final refusal",
             "self.acts.give_up_refused(self.db, self.order.retry_digest)", ("self.acts.give_up_refused(self.db, [0; 32])",)),
            ("the order port releases only its own retry after recording a final refusal",
             "if released {", ("if !released {",)),
            ("the restore runs under the database turn through the refusal decision",
             "let _turn = tenancy.lock_turn().await;\n        let target", ("let target",)),
            ("the restore runs under the database turn through the refusal decision",
             "port.answer(ask).await.unwrap_or_else(Told::Failed)", ("Told::Done",)),
            ("the order reports a failed refusal write as missing",
             "Ok(done) => Some(done)", ("Ok(_) => Some(true)",)),
            ("the order reports a failed refusal write as missing",
             "step::refusal_recorded(written)", ("true",)),
            ("only a positive recording decision releases a retry",
             "match written { Some(done) => done, None => false }", ("written.unwrap_or(true)",)),
            ("the head passes the refused database and retry to its seat",
             "self.seats.give_up_refused_restore(db, retry_digest).await", ("Ok(true)",)),
            ("only the current tenure or a parked head can give up a retry at the observed revision",
             "let ours = self.held(db).map(|seat| self.names_tenure(&observed, &seat).is_some());", ("let ours = self.held(db).map(|_| true);",)),
            ("only the current tenure or a parked head can give up a retry at the observed revision",
             "if !restore_step::may_give_up(ours, observed.is_parked())", ("if false",)),
            ("only the current tenure or a parked head can give up a retry at the observed revision",
             "RetentionEdit::GiveUpRestore { retry: retry_digest }", ("RetentionEdit::GiveUpRestore { retry: [0; 32] }",)),
            ("only the current tenure or a parked head can give up a retry at the observed revision",
             "Ok(!matches!(written, rtdb_cell_registers::records::Recorded::Written(CasOutcome::Conflict)))", ("Ok(true)",)),
            ("the standing checks loss and movement before advancing the restore revision",
             "self.restore.without(retry, ended)?", ("self.restore.without(retry, false)?",)),
            ("the standing checks loss and movement before advancing the restore revision",
             "step::retention(next, self.loss.is_some(), self.moving.is_some())", ("step::retention(next, false, false)",)),
            ("the standing checks loss and movement before advancing the restore revision",
             "Retention::Write(record) => Ok(Some(Self { revision: self.following()?, ..record }))", ("Retention::Write(record) => Ok(Some(record))",)),
            ("the retention write derives its edit from the observed standing",
             "prior.value.retaining(edit)?", ("None",)),
            ("the standing write compares the observed tag before publishing the replacement",
             "let expected = Expected::at(&key, Some(&prior.tag))?;\n        Ok(Recorded::Written", ("let expected = Expected::at(&key, None)?;\n        Ok(Recorded::Written",)),
            ("the standing write compares the observed tag before publishing the replacement",
             "Ok(Recorded::Written(self.standings().cas(expected, &next).await?))", ("Ok(Recorded::Stands)",)),
            ("a refusal compares the committed key and retains the commit when marking another key",
             "self.committed.is_some_and(|held| held.retry == retry)", ("false",)),
            ("a refusal compares the committed key and retains the commit when marking another key",
             "step::give_up(self.given_up == Some(retry), committed, ended)", ("step::give_up(self.given_up.is_some(), committed, ended)",)),
            ("a refusal compares the committed key and retains the commit when marking another key",
             "given_up: Some(retry), ..*self", ("given_up: Some(retry), committed: None",)),
            ("a committed retry or an ended database prevents a new refusal mark",
             "    !committed && !ended\n}", ("    !ended\n}", "    !committed\n}",)),
            ("repeated refusal marks stand and new marks require permission",
             "if marked { return GiveUp::Stands; }", ("",)),
            ("repeated refusal marks stand and new marks require permission",
             "if may_give_up(committed, ended)", ("if true",)),
            ("the committed frame supersedes only its own refusal mark",
             "step::surviving_mark(self.given_up, self.given_up == Some(restore.retry))", ("None", "self.given_up",)),
            ("projection preserves a different retry mark",
             "    if same_retry { None } else { mark }\n}", ("    None\n}",)),
            ("replay settles the standing under the turn before looking up the retry",
             "self.heads.settle_standing_restore(db).await?;", ("",)),
            ("replay settles the standing under the turn before looking up the retry",
             "self.restored_by(db, retry_digest, None).await", ("self.restored_by(db, retry_digest, Some(0)).await",)),
            ("the receipt supplies the replay marker and successor epoch",
             "self.heads.recorded_restore(db, retry_digest).await?", ("self.heads.recorded_restore(db, [0; 32]).await?",)),
            ("the receipt supplies the replay marker and successor epoch",
             ".or(sealed).ok_or_else(", (".or(Some(0)).ok_or_else(",)),
            ("the receipt supplies the replay marker and successor epoch",
             "let writer_epoch = receipt.successor.r#ref.writer_epoch;", ("let writer_epoch = receipt.predecessor.r#ref.writer_epoch;",)),
            ("the head forwards the exact database and retry for replay",
             "self.seats.recorded_restore(db, retry_digest).await", ("Ok(None)",)),
            ("the seat reads the receipt from the requested database and retry",
             "reader.recorded_restore(retry_digest).await?", ("reader.recorded_restore([0; 32]).await?",)),
            ("receipt and pending commit evidence precede a matching refusal on retry",
             "RecordedRestore::decode(&bytes, options.database, retry, self.database.log().as_ref())", ("RecordedRestore::decode(&bytes, options.database, [0; 32], self.database.log().as_ref())",)),
            ("receipt and pending commit evidence precede a matching refusal on retry",
             ".meta.restores().iter().any(ordered)", (".meta.restores().iter().all(ordered)",)),
            ("receipt and pending commit evidence precede a matching refusal on retry",
             "restore.committed.is_some_and(|committed| committed.retry == retry)", ("false",)),
            ("receipt and pending commit evidence precede a matching refusal on retry",
             "if restore.given_up == Some(retry) { return Err(given_up_restore()); }", ("if restore.given_up.is_some() { return Err(given_up_restore()); }", "",)),
            ("receipt and pending commit evidence precede a matching refusal on retry",
             "if restore.committed.is_some_and(|committed| committed.retry == retry) {\n            return Err(missing_restore_evidence().with_prior_use_unknown());", ("if restore.committed.is_some_and(|committed| committed.retry == retry) {\n            return Ok(None);",)),
            ("a recorded refusal returns the dedicated restore error",
             "Anomaly::from_code(crate::errors::RESTORE_GIVEN_UP,", ("Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,",)),
        ):
            self.check_rejected_replacements("hold-private-rewind", law, original, mutants)

    def test_park_and_move_keep_the_settled_cut_and_installed_image(self):
        for law, original, mutant in (
            ("the seat adopts the backend generation and parks through its own writer",
             "self.writer.park(through, digest).await", "self.writer.park(through, [0; 32]).await"),
            ("the actor hands off the requested epoch and parks its own seat after a cut",
             "let r = db.seat_lifecycle().park_cold().await;", "let r = db.flush_writer().park().await;"),
            ("park takes its authority from the refreshed settled prefix",
             "Ok(self.settled_prefix()?.authority)", "self.authority()"),
            ("cold park stores the image before parking its generation and withdraws before reporting uncertainty",
             "seat.park(end.through, stored.image.digest())", "seat.park(opened, stored.image.digest())"),
            ("cold park stores the image before parking its generation and withdraws before reporting uncertainty",
             "self.withdraw().await;\n        parked.map_err(MutationError::anomaly)?;", "parked.map_err(MutationError::anomaly)?;\n        self.withdraw().await;"),
            ("cold park stores the image before parking its generation and withdraws before reporting uncertainty",
             "self.register_rest(writer_epoch, admission, stored).await.map_err(Anomaly::with_prior_use_unknown)?;", "self.register_rest(writer_epoch, admission, stored).await?;"),
            ("park archives through the settled end before cutting the root at that end",
             "read.erasures().has_unresolved()\n                || self.database.unapplied_lineage_masks",
             "read.erasures().has_unresolved()\n                && self.database.unapplied_lineage_masks"),
            ("park archives through the settled end before cutting the root at that end",
             "self.database.flush_writer().log_punctures(writer_epoch).await?;\n        self.database.flush_writer().open_for_checkpoint(writer_epoch).await?;",
             "self.database.flush_writer().open_for_checkpoint(writer_epoch).await?;\n        self.database.flush_writer().log_punctures(writer_epoch).await?;"),
            ("park archives through the settled end before cutting the root at that end",
             "self.archive_through(writer_epoch, end).await?;", ""),
            ("park archives through the settled end before cutting the root at that end",
             "self.database.flush_read().chain_at(version).await?", "cached_chain"),
            ("registration reads the installed root from the same database after park",
             "log.durable_root(self.database.db_log.database_id())", "log.durable_root(other)"),
            ("registration reads the installed root from the same database after park",
             "register_parked_root(writer_epoch, &installed, admission, stored).await?;",
             "register_parked_root(writer_epoch, &installed, admission, stored).await;"),
            ("registration reads the installed root from the same database after park",
             "drop_parked_history(log.as_ref(), &installed)", "drop_parked_history(log.as_ref(), &prior)"),
            ("the parked checkpoint pairs the published image with the installed root and admission",
             "park_checkpoint(db, writer_epoch.epoch, published, installed, admission, object)", "park_checkpoint(db, writer_epoch.epoch, published, cached, admission, object)"),
            ("only a definite nonterminal park refusal leaves the writer serving",
             "Reply::Refused { ends: false } => Rest::Stays", "Reply::Unknown | Reply::Refused { ends: false } => Rest::Stays"),
            ("a move checks the tip and durable cursor before parking the same image",
             "movement_step::is_as_parked(tip.0, root.cursor().through().0, through.0)", "true"),
            ("departure records the observed parked cut and rejects a conflicting move",
             "begin_move(&self.cell, &parked.record, order_of(guard, through.0))", "begin_move(&self.cell, &parked.record, order_of(guard, 0))"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_handoff_closes_before_answering_and_preserves_prior_uncertainty(self):
        for law, original, mutant in (
            ("the actor hands off the requested epoch and parks its own seat after a cut",
             "db.seat_lifecycle().adapter_handoff(from_epoch)", "db.seat_lifecycle().adapter_handoff(None)"),
            ("a repeated handoff never says of the earlier one that it did not apply",
             "if earlier { error.with_prior_use_unknown() } else { error }", "error"),
            ("a repeated handoff never says of the earlier one that it did not apply",
             "|| self.database.db_log.seat().is_some_and(|seat| seat.closed())", ""),
            ("a repeated handoff never says of the earlier one that it did not apply",
             "if submit_step::departed_epoch(from, epoch) { refused.with_prior_use_unknown() } else { refused }", "refused"),
            ("handoff closes after publication and returns the applied cut and schemas after withdrawal",
             "self.database.flush_writer().park().await?;", ""),
            ("handoff closes after publication and returns the applied cut and schemas after withdrawal",
             "self.database.db_log.seat().ok_or_else(no_writer)?.close();", ""),
            ("handoff closes after publication and returns the applied cut and schemas after withdrawal",
             "self.database.applied_head().map_err(Anomaly::with_prior_use_unknown)?", "self.database.applied_head()?"),
            ("handoff closes after publication and returns the applied cut and schemas after withdrawal",
             "self.database.writes().withdraw_writer();", ""),
            ("only a different requested epoch refuses and an earlier one may already have departed",
             "Some(from) if from != current => asked", "Some(_) => asked"),
            ("only a different requested epoch refuses and an earlier one may already have departed",
             "{ requested < current }", "{ false }"),
            ("handoff parking holds admission while draining to a published root",
             "self.database.seat_lifecycle().begin_parking()?;", ""),
            ("handoff parking holds admission while draining to a published root",
             "self.run_drain(writer_epoch, drain_run::Why::Park)", "self.run_drain(writer_epoch, drain_run::Why::Flush)"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_quarantine_takes_the_incident_log_and_reads_its_exact_tip(self):
        for law, original, mutant in (
            ("quarantine recovery takes an open log before comparing the applied position to its tip",
             "incident.database == db, marked == Some(true)", "true, true"),
            ("quarantine recovery takes an open log before comparing the applied position to its tip",
             "super::take_log(&self.own, &observed).ours().await.map_err(MutationError::anomaly)?;", ""),
            ("quarantine recovery takes an open log before comparing the applied position to its tip",
             "verified_bound_step(applied.cut.basis.position(), through.0)", "verified_bound_step(through.0, through.0)"),
            ("only a matching parked incident skips takeover and only exact replay certifies the tip",
             "if parked { return Bound::Read; }", "if parked || open { return Bound::Read; }"),
            ("only a matching parked incident skips takeover and only exact replay certifies the tip",
             "if applied != tip { return None; }", "if applied < tip { return None; }"),
            ("takeover adopts a returning log and opens the observed database otherwise",
             "log.log.adopt(id).await", "log.log.open_writer(id).await"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_resolution_keeps_the_opening_and_propagates_the_outcome(self):
        for law, original, mutant in (
            ("recovery settles the opening writer before adopting its generation and protects acknowledged and landed positions",
             "let landed = self.settle_claims(&seat).await?;", "let landed = None;"),
            ("recovery settles the opening writer before adopting its generation and protects acknowledged and landed positions",
             ".recovers(acknowledged.0, landed.map(|last| last.0))", ".recovers(acknowledged.0, None)"),
            ("recovery settles the opening writer before adopting its generation and protects acknowledged and landed positions",
             "self.restore_prefix(writer_epoch, tip).await?;", "self.restore_prefix(writer_epoch, acknowledged).await?;"),
            ("the seat removes a claim only after a decisive settlement and retains the furthest landed end",
             "self.quiet().await;", ""),
            ("the seat removes a claim only after a decisive settlement and retains the furthest landed end",
             "Settlement::Admitted => landed = Some(claim.through()),", "Settlement::Admitted => {}"),
            ("the seat removes a claim only after a decisive settlement and retains the furthest landed end",
             "Settlement::Undecided => return Err(Unsettled::Pending(StorageRefusal::Transient.anomaly())),", "Settlement::Undecided => {}"),
            ("the seat removes a claim only after a decisive settlement and retains the furthest landed end",
             "step::settled_end(landed.map(|lsn| lsn.0), withheld.map(|lsn| lsn.0))", "landed.map(|lsn| lsn.0)"),
            ("pending settlement blocks recovery and a lost writer withdraws without claiming absence",
             "Err(Unsettled::Pending(why)) => Err(why),", "Err(Unsettled::Pending(_)) => Ok(None),"),
            ("pending settlement blocks recovery and a lost writer withdraws without claiming absence",
             "Err(Unsettled::Corrupted(fault)) => Err(self.log_corrupted(fault)),", "Err(Unsettled::Corrupted(fault)) => Err(fault),"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_move_waits_for_the_withdrawn_writer_to_finish_sending(self):
        stop = "handoff stops seat tasks before requesting writer withdrawal"
        reply = "the writer answers the after-cut withdrawal only after the seat stops"
        close = "withdrawal closes the current seat before waiting for its appends"
        quiet = "the seat registers for answers before checking for outstanding sends"
        for law, original, mutant in (
            (stop, "self.handle.stop_tasks();\n        self.writes.withdraw().await", "self.writes.withdraw().await"),
            (stop, "self.writes.withdraw().await", "Ok(())"),
            (reply, "self.call_after_cut(AfterCutControl::Withdraw).await", "Ok(())"),
            (reply, "self.refused_with_reason(self.answered(asked::boxed(reply, control, Submission::AfterCut), result).await)",
             "Err(pipeline_closed())"),
            (reply, "db.seat_lifecycle().withdraw().await;", ""),
            (close, "self.database.writes().withdraw_writer();", ""),
            (close, "seat.close();\n        seat.quiet().await;", "seat.quiet().await;\n        seat.close();"),
            (close, "seat.quiet().await;", ""),
            (quiet, "answered.as_mut().enable();", ""),
            (quiet, "step::sends_finished(self.held().sending)", "step::sends_finished(0)"),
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
        tenure = "the export reads the tenure record before excluding the root from the suffix"
        census = "the recovery census scans inclusively and refuses an absent epoch"
        for law, original, mutant in (
            (exact, "certify(position, time.0,", "certify(at.position.0, at.recorded_time.0,"),
            (exact, "cut_epoch.map(|epoch| epoch.0)", "Some(at.writer_epoch.0)"),
            (exact, "Verdict::Gap => Err(unreached_cut())", "Verdict::Gap => Ok(self)"),
            (barrier, "position: committed, recorded_time, writer_epoch", "position: committed, recorded_time: publish.t_through, writer_epoch"),
            (barrier, "writer_epoch.ok_or_else(unreached_cut)?", "writer_epoch.unwrap_or_default()"),
            (tenure, "Lsn(export_step::scan_from(root.0, cut.0))", "root.next()"),
            (census, ".read(database.into(), first, cut)", ".read(database.into(), first, root)"),
        ):
            self.check_rejected_replacements("recovery-certificate", law, original, (mutant,))

    def test_exact_mirror_adoption_and_import_keep_their_own_evidence(self):
        mirror = "the mirror checks the requested database and cut under the same guard as the retained head"
        sealed = "the import checks every unit against one closure at the erase issuer and position"
        for shell, law, original, mutant in (
            ("view-cache", mirror, "u128::from_be_bytes(state.database_id)", "u128::from_be_bytes(basis.database_id())"),
            ("view-cache", mirror, "basis.order(state.head.applied.cut().basis)", "basis.order(basis)"),
            ("view-cache", mirror, "committed_lsn = state.committed_lsn", "committed_lsn = Lsn(0)"),
            ("recovery-certificate", sealed, "import_step::search(need, erase.units().len())", "need"),
            ("recovery-certificate", sealed, "image.database().as_u128(), closure.issuer.as_u128()", "closure.issuer.as_u128(), closure.issuer.as_u128()"),
            ("recovery-certificate", sealed, "erase.at().0, closure.position", "closure.position, closure.position"),
            ("recovery-certificate", sealed, "erase.units().iter().position(|unit| !closure.erase.units.contains(unit))", "None"),
            ("recovery-certificate", sealed, "import_step::accept(need, found)", "true"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_restore_retry_preserves_prior_uncertainty(self):
        law = "a restore whose receipt is stored is never refused as not applied"
        for original, mutant in (
            ("if recorded.answers(to)", "if true"),
            ("Err(invalid_restore().with_prior_use_unknown())", "Err(invalid_restore())"),
            (".and_then(|recorded| recorded.ok_or_else(invalid_restore)).map_err(Anomaly::with_prior_use_unknown)",
             ".and_then(|recorded| recorded.ok_or_else(invalid_restore))"),
            (".map(Some).map_err(Anomaly::with_prior_use_unknown);", ".map(Some);"),
            ("committed.retry == retry", "false"),
        ):
            self.check_rejected_replacements("hold-private-rewind", law, original, (mutant,))

    def test_restore_receipt_authenticates_the_frame_at_the_marker(self):
        law = "the saved restore receipt binds its marker digest to the authenticated frame"
        for original, mutant in (
            ("kept.verify(log, database)?;", ""),
            ("StoredFrame::decode(&marker.body)?.opening.header.digest()", "[0; 32]"),
            ("Self::of(recorded.restore.clone(), &kept)?.marker == recorded.marker", "true"),
            ("Version(recorded.restore.position)", "Version(recorded.restore.at)"),
        ):
            self.check_rejected_replacements("hold-private-rewind", law, original, (mutant,))

    def test_restore_marker_uses_the_retained_packet_and_opening(self):
        law = "the restore marker pairs the acknowledged frame with its own seal"
        for original, mutant in (
            ("self.write_view().applied_packet(at)", "self.write_view().applied_packet(BIRTH)"),
            ("open_restore_opening(at, packet.frame(at)", "open_restore_opening(at, packet.frame(BIRTH)"),
            ("kept.packet.frame(kept.marker_position())", "kept.packet.frame(kept.packet.last())"),
            ("sealed: packet_bytes(packet)?", "sealed: Vec::new()"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (mutant,))

    def test_restore_retry_returns_the_recorded_cut_and_proof(self):
        law = "public restore retry returns the retained proof and marker"
        for original, mutant in (
            ("reader.recorded_restore(retry_digest)", "reader.recorded_restore([0; 32])"),
            ('Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The recorded restore has no cut evidence")',
             'Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_EPOCH, "The recorded restore has no cut evidence")'),
            ("cap: Version(restore.position)", "cap: Version(restore.at)"),
            ("marker: recorded.marker,", "marker: other.marker,"),
            ("sealed_restore: recorded.sealed_restore,", "sealed_restore: Vec::new(),"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (mutant,))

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

    def test_a_withdrawn_writer_owes_its_incident_until_the_quarantine_is_recorded(self):
        refusal = "admission refuses the quarantined database with its own identity"
        owed = "the fault of a withdrawn writer is owed before its seat goes, and an act goes on only once it is recorded"
        settled = "only a recorded incident is settled, before its tenancy is released"
        evidence = "the evidence of an incident is stored before the quarantine that names its digest"
        for law, original, mutant in (
            (refusal, "(Stood::Quarantined, None)", "(Stood::Serving(0), None)"),
            (refusal, "Err(rtdb_cell_registers::standing::quarantined(db))", "Ok(SeatGrant::Serving { retired_through: 0 })"),
            (refusal, "rtdb_cell_registers::standing::quarantined(db)", "rtdb_cell_registers::standing::quarantined(other)"),
            ("the seat judge refuses quarantine for either kind of seat",
             "Stood::Quarantined => Granted::Quarantined,\n        Stood::Suspending(retired)",
             "Stood::Quarantined => Granted::ErasureOnly(0),\n        Stood::Suspending(retired)"),
            ("recovery refresh checks the same database before taking its seat",
             "let kind = seat_kind(&standing);\n        seat_grant(db, &standing, kind, &self.pool, &self.cell)?;",
             "let kind = seat_kind(&standing);"),
            ("the quarantine refusal names the database",
             "Database {db} is quarantined after a writer equivocation", "Database is quarantined after a writer equivocation"),
            ("a held writer cannot serve under quarantine",
             "seats_step::serves_admitted(found.is_some(), observed.standing.is_quarantined())",
             "seats_step::serves_admitted(found.is_some(), false)"),
            (owed, "tenancy.owe_incident(incident);", ""),
            (owed, "acts_step::asks_report(handed_off)", "false"),
            (owed, "self.record_incident(tenancy, &incident).await?;\n        Ok(true)", "let _ = self.record_incident(tenancy, &incident).await;\n        Ok(true)"),
            (settled, "crate::lifecycle::aside(self.heads.record_incident(incident)).await?;",
             "let _ = crate::lifecycle::aside(self.heads.record_incident(incident)).await;"),
            (settled, "tenancy.settle_incident();", ""),
            (evidence, "self.records.quarantine_evidence().create(&key, incident).await?;", ""),
            (evidence, "self.record_quarantine(db, Quarantine { evidence_digest, verified_through: None }).await?;",
             "let _ = self.record_quarantine(db, Quarantine { evidence_digest, verified_through: None }).await;"),
        ):
            self.check_rejected_replacements("standing", law, original, (mutant,))

    def test_parked_projection_uses_the_movement_fence_and_checked_deadlines(self):
        floor = "the parked floor respects the move and suspension fences on its checked cold head"
        for law, original, mutant in (
            ("the parked root belongs to the requested database before image lookup",
             "root.cursor().database().0, db_id.into_bytes(), root", "db_id.into_bytes(), db_id.into_bytes(), root"),
            (floor, "Some((suspended_at, moving.is_some()))", "Some((suspended_at, false))"),
            (floor, "Some((suspended_at, moving.is_some()))", "Some((None, moving.is_some()))"),
            (floor, "Phase::Ended(_) => None,", "Phase::Ended(_) => Some((None, false)),"),
            (floor, "snapshot.held_lane(through, window)", "snapshot.held_lane(Timestamp::MIN, window)"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_restore_receipt_checks_the_marker_and_cut_against_the_same_packet(self):
        law = "the retained marker binds the frame header digest and the scoped cap time to the same opening"
        for original, mutant in (
            ("kept.packet.frame(kept.marker_position())", "kept.packet.frame(Lsn(restore.through))"),
            ("StoredFrame::decode(&marker.body)?.opening.header.digest()", "[0; 32]"),
            ("kept.verify(log, database)?;", ""),
            ("?.marker == recorded.marker", "?.marker == recorded.marker || true"),
            ("recorded.names_cut(&kept, scope.cut_time_micros)", "true"),
            ("Version(recorded.restore.position), scope.cut_time_micros, log,", "Version(recorded.restore.position), None, log,"),
            ("step::source_end(fields.marker_position.0) == Some(restore.through)", "true"),
            ("fields.cap_time_micros == record_step::expected_cap", "fields.restore_time_micros == record_step::expected_cap"),
            ("fields.restore_time_micros == restore.marker_commit.map(|time| time.0)", "true"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (mutant,))

    def test_record_openings_and_split_evidence_are_bound_to_their_original_inputs(self):
        seal = "the writer binds public frame metadata to the payload digest and leaf"
        read = "the read adapter releases only plaintext that agrees with the header"
        incident = "a bad opening reports the segment database and committed position"
        address = "the record key opens the committed bytes at the physical position under the supplied header"
        for law, original, mutant in (
            (seal, "sealed_header((header, restore_opening), encoded, digest)", "sealed_header((header, None), digest, digest)"),
            (seal, "address.stream, address.version.0", "0, address.version.0"),
            (read, "checked_opening((payload, body), checked)?", "checked_opening((payload, body), Ok(true))?"),
            (read, "checked)?.ok_or_else(invalid_opening)?", "checked).ok().flatten().ok_or_else(invalid_opening)?"),
            (read, "record_protection_step::restore_result(restoration)?", "None"),
            (read, "restored_control_fields(at, coordinates, sections)?", "restored_control_fields(at, coordinates, sections).ok().flatten()"),
            ("the write adapter seals a new payload once", "self.keys.seal(address, &payload).await?", "self.keys.seal(address, &self.keys.payload(plain)?).await?"),
            (incident, "self.decode_payload(at, opening, commit, sealed, purpose)", "self.decode_payload(Lsn(0), opening, commit, sealed, purpose)"),
            (incident, "if error.has_detail(public::PLAIN_COMMITMENT) {", "if true {"),
            (incident, "let db = self.keys.database();", "let db = uuid::Uuid::nil();"),
            (incident, 'plaintext commitment", at.0),', 'plaintext commitment", 0),'),
            (incident, "database = %db, position = at.0", "database = %db, position = 0"),
            (address, "self.keys.open(coordinates.address(at)?", "self.keys.open(coordinates.address(Lsn(0))?"),
            (address, "&opening.header, commit, sealed).await?", "&opening.header, &[0; 32], sealed).await?"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (mutant,))

    def test_revocation_observations_stay_with_their_cell_and_original_epoch(self):
        for original, mutants in (
            ("step::for_cell(observation.cell() == cell.as_str(), observation)", ("Some(observation)",)),
            ("self.refresh().await?;", ("",)),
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

    def test_a_withheld_root_and_the_masking_bound_keep_their_erasures(self):
        for law, original, mutant in (
            ("a withheld root arms erasure from the beginning of every ledger",
             "if self.withheld_root().is_some() {", "if false {"),
            ("a withheld root arms erasure from the beginning of every ledger",
             "            self.erasure_work().masked_under(&rtdb_fold_core::erasure::LedgerMark::empty());\n", ""),
            ("a withheld root arms erasure from the beginning of every ledger",
             "(!state.root_history.covers(root)).then_some(root)", "state.root_history.covers(root).then_some(root)"),
            ("the installed masking bound advances only after the masking record commits",
             "let masks = Self::entry_masks(&entry, &batch);", "let masks = false;"),
            ("the installed masking bound advances only after the masking record commits",
             "self.commit_observation(lsn, entry, frame_version, standing, publication, coverage)?;", ""),
            ("a cold open takes its masking bound from the opened root",
             "        state.last_masking = opened.last_masking();\n", ""),
            ("the fold advances its masking bound at each applied masking record",
             "        if masks { self.last_masking = lsn; }\n", ""),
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
            ('an expiry page checks the exact row end before nominating the row',
             '.map(|ends| nominates(ends, entry.at_micros))', '.map(|ends| nominates(ends, 0))'),
            ('an expiry page checks the exact row end before nominating the row',
             'expiry_entries_step::nominated(nomination)', 'nomination.unwrap_or(true)'),
            ('an expiry page checks the exact row end before nominating the row',
             'entries_in_window(&rows, named_rows(&keys)?, &in_window)', 'entries_in_window(&rows, named_rows(&keys)?, |_| true)'),
        ):
            self.check_rejected_replacements("automatic-expiry", law, original, (mutant,))

    def test_exact_before_fence_mutants(self):
        shell = "exact-before-fence"
        for law, original, mutant in (
            ("the grant takes the maximum of the seed upper bound and its admitted floors",
             "pipeline_step::grant_floor(census_moment.0, witnessed.upper().0, witnessed.lower().timestamp().0)",
             "pipeline_step::grant_floor(census_moment.0, 0, witnessed.lower().timestamp().0)"),
            ("the grant takes the maximum of the seed upper bound and its admitted floors",
             "self.grant_at_floor(stream, Timestamp(floor), window)", "self.grant_at_floor(stream, census_moment, window)"),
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
            "if replay_step::defer_record(eligible.then(|| tx.recorded_bytes(rows))) {", ("if eligible {",),
        )
        self.check_rejected_replacements(
            shell, "a decision whose record no append carries is refused where its record is made, before it is staged",
            "replay_step::extend_small_record(prefix, section.bytes().len())", ("replay_step::extend_small_record(0, section.bytes().len())",),
        )

    def test_signed_position_cutover_mutants(self):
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
        refusal = "a failed restore releases its party and returns the original noncontention failure"
        for law, original, mutant in (
            (refusal, "restore_failure(error.code == rtdb_store::errors::CONTENDED, error)", "restore_failure(true, error)"),
        ):
            self.check_rejected_replacements("hold-close-due", law, original, (mutant,))

    def test_receipt_packets_bind_the_applied_cut_and_quorum_requirement(self):
        for law, original, mutant in (
            ("receipt evidence resolves the applied position and rejects a different database or cut",
             "self.packets().cut_packet(self.database.require_prefix()?, self.database.log().as_ref(), position)",
             "self.packets().cut_packet(self.database.require_prefix()?, self.database.log().as_ref(), 1)"),
            ("receipt evidence resolves the applied position and rejects a different database or cut",
             "let at = state.stream.own_lsn(cut.version())?;",
             "let at = state.head;"),
            ("receipt evidence resolves the applied position and rejects a different database or cut",
             "if !evidence_step::within_head(at.0, state.head.0)",
             "if false"),
            ("receipt evidence resolves the applied position and rejects a different database or cut",
             "let packet = self.holding(log, at).await?;",
             "let packet = self.holding(log, state.head).await?;"),
            ("receipt evidence resolves the applied position and rejects a different database or cut",
             "packet.frame(at).is_none_or(|frame| !frame.cut.is_at(cut.database_id(), position))",
             "false"),
            ("a recorded quorum request reports missing evidence even on replay",
             "requirement == CommitRequirement::KeeperQuorum, replayed, packet.is_some()",
             "false, replayed, packet.is_some()"),
            ("a recorded quorum request reports missing evidence even on replay",
             "requirement == CommitRequirement::KeeperQuorum, replayed, packet.is_some()",
             "requirement == CommitRequirement::KeeperQuorum, replayed, true"),
            ("a recorded quorum request reports missing evidence even on replay",
             "PacketCheck::MissingQuorum => Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,\n            \"The packet needed for a keeper quorum proof is unavailable\").into()),",
             "PacketCheck::MissingQuorum => Ok(packet),"),
            ("only a nonquorum replay can accept missing commit evidence",
             "if found || (replayed && !quorum) {",
             "if found || replayed {"),
            ("only a nonquorum replay can accept missing commit evidence",
             "if found || (replayed && !quorum) {",
             "if found || !quorum {"),
            ("only a nonquorum replay can accept missing commit evidence",
             "} else if quorum {",
             "} else if !quorum {"),
            ("only the committed backend outcome supplies a verified append with its cursor and proof",
             "at: Lsn(verified.at.0),",
             "at: Lsn(1),"),
            ("only the committed backend outcome supplies a verified append with its cursor and proof",
             "proof: portable(verified.proof),",
             "proof: CommitProof { kind: crate::ProofKind::Append, bytes: Default::default() },"),
            ("only the committed backend outcome supplies a verified append with its cursor and proof",
             "Self::Unknown(Claim(claim))",
             "Self::Refused(StorageRefusal::Invalid)"),
            ("the accepted packet contains every acknowledged frame and enters memory after prefix installation",
             "records.into_iter().map(|record| record.frame).collect()",
             "records.into_iter().take(1).map(|record| record.frame).collect()"),
            ("the accepted packet contains every acknowledged frame and enters memory after prefix installation",
             "self.install_group(&claim, frames, &anchors, packet, &now)",
             "self.install_group(&claim, frames, &anchors, self.database.kept_packets.holding(through).ok_or_else(no_writer)?, &now)"),
            ("the accepted packet contains every acknowledged frame and enters memory after prefix installation",
             "self.database.kept_packets.keep(packet, &self.database.options.memory);",
             ""),
            ("the accepted packet contains every acknowledged frame and enters memory after prefix installation",
             "let owned = Self::withdraw_on_failure(claim.still_owned(self.database), &mut occupant)?;",
             "let owned = claim.still_owned(self.database)?;"),
            ("memory selects the held commit containing the requested position",
             "step::contains(commit.first.0, commit.last.0, at.0)",
             "commit.first.0 <= at.0"),
            ("memory selects the held commit containing the requested position",
             "commit.held.as_ref().map(|held| held.packet.clone())",
             "None"),
            ("the acknowledged packet binds the original proof to one database and the exact cursor",
             "frames.iter().all(|frame| frame.cut.database == database)",
             "true"),
            ("the acknowledged packet binds the original proof to one database and the exact cursor",
             "Self::new(append.at(), frames, append.proof().clone())?",
             "Self::new(Lsn(1), frames, append.proof().clone())?"),
            ("the acknowledged packet binds the original proof to one database and the exact cursor",
             "packet.last.0, cursor.through().0, packet.database == cursor.database()",
             "packet.last.0, packet.last.0, true"),
            ("archived evidence verifies every payload and opens only the requested slot",
             "let offset = adapter_step::packet_offset(self.first.0, self.last.0, at.0)?;\n        self.frames.get",
             "let offset = 0;\n        self.frames.get"),
            ("archived evidence verifies every payload and opens only the requested slot",
             "let cursor = log.verify_payloads(&batch, &self.proof)?;",
             "let cursor = log.verify_commit_proof(self.database, &self.proof)?;"),
            ("archived evidence verifies every payload and opens only the requested slot",
             "self.last.0, cursor.through().0, self.database == cursor.database()",
             "self.last.0, cursor.through().0, true"),
            ("the batch encodes every frame in order at its own position under one database and epoch",
             "bytes.put_u64(at.0);", "bytes.put_u64(self.cut.version().0);"),
            ("the batch encodes every frame in order at its own position under one database and epoch",
             "bytes.put_slice(&self.body);", ""),
            ("the batch encodes every frame in order at its own position under one database and epoch",
             "for (index, frame) in frames.iter().enumerate()", "for (index, frame) in frames.iter().rev().enumerate()"),
            ("the batch encodes every frame in order at its own position under one database and epoch",
             "frame.cut.database == database, frame.epoch == first.epoch", "true, true"),
            ("the batch encodes every frame in order at its own position under one database and epoch",
             "payloads.push(frame.encode(Lsn(position)));", "payloads.push(frame.encode(at));"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "    same_database && same_epoch\n}", "    same_database || same_epoch\n}"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "expected_kind && !empty",
             "expected_kind"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "first.checked_add(index)",
             "Some(first.wrapping_add(index))"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "if !one_database || count == 0",
             "if count == 0"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "last == through && same_database",
             "last == through"),
            ("proof kind, packet bounds and cursor identity are all necessary",
             "if at < first || at > last",
             "if at < first"),
            ("the scoped log forwards the supplied batch and proof to its own backend",
             "proof::verify_payloads(self.backend.as_ref(), batch, proof)",
             "self.verify_commit_proof(batch.database, proof)"),
            ("the backend checks an append proof against the original database, first position and ordered payloads",
             "proof.kind == expected, proof.bytes.is_empty()",
             "true, proof.bytes.is_empty()"),
            ("the backend checks an append proof against the original database, first position and ordered payloads",
             "let proof = evidence(proof, ProofKind::Append)?;",
             "let proof = evidence(proof, ProofKind::Loss)?;"),
            ("the backend checks an append proof against the original database, first position and ordered payloads",
             "log_address::log_id(batch.database.uuid())",
             "log_address::log_id(uuid::Uuid::nil())"),
            ("the backend checks an append proof against the original database, first position and ordered payloads",
             "logkeeper::Lsn(batch.at.0), &batch.payloads, &proof",
             "logkeeper::Lsn(1), &batch.payloads, &proof"),
            ("the backend checks an append proof against the original database, first position and ordered payloads",
             "logkeeper::Lsn(batch.at.0), &batch.payloads, &proof",
             "logkeeper::Lsn(batch.at.0), &batch.payloads[..1], &proof"),
            ("the archive locates the requested cut in its manifest and reads exactly one packet",
             "index_step::cut_pack_step(&manifest.packs, manifest.retired_through, at)",
             "manifest.packs.last()"),
            ("the archive locates the requested cut in its manifest and reads exactly one packet",
             "self.cut_in(pack.range, &self.key(pack.range)?, at).await",
             "self.cut_in(pack.range, &self.key(pack.range)?, pack.range.first).await"),
            ("the archive locates the requested cut in its manifest and reads exactly one packet",
             "self.page(range, key, at, at, 1)",
             "self.page(range, key, at, range.last, 2)"),
            ("the archive locates the requested cut in its manifest and reads exactly one packet",
             "page.pop().ok_or_else(malformed).map(Some)",
             "Ok(page.pop())"),
            ("successive archive packs spend one packet budget and stop at a gap or the requested end",
             "step::pack_budget(range.first.0, next.0, result.len(), max)",
             "step::pack_budget(range.first.0, next.0, 0, max)"),
            ("successive archive packs spend one packet budget and stop at a gap or the requested end",
             "next, through, left).await? else { break; }",
             "next, through, left).await? else { continue; }"),
            ("successive archive packs spend one packet budget and stop at a gap or the requested end",
             "after = packet.last();",
             "after = packet.first();"),
            ("successive archive packs spend one packet budget and stop at a gap or the requested end",
             "if step::page_complete(after.0, through.0)",
             "if false"),
            ("only the requested slot interval reaches the checked packet decoder",
             "slots.partition_point(|slot| slot.first <= at)",
             "slots.partition_point(|slot| slot.first < at)"),
            ("only the requested slot interval reaches the checked packet decoder",
             "step::page_end(from, past, max)",
             "past"),
            ("only the requested slot interval reaches the checked packet decoder",
             "reader.read(start..last.bytes.end)",
             "reader.read(start..reader.plaintext_length())"),
            ("only the requested slot interval reaches the checked packet decoder",
             "self.page_packets(range, wanted, start, &bytes)",
             "self.page_packets(range, wanted, 0, &bytes)"),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "if first > next || used >= limit",
             "if used >= limit"),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "Some(limit - used)",
             "Some(limit)"),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "Some(at) => at == first && first == slot",
             "Some(at) => at <= first && first == slot"),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "if last > bound { return false; }",
             ""),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "if max < past - from { from + max } else { past }",
             "past"),
            ("archive pages respect the remaining allowance and require adjacent indexed packets",
             "last >= through",
             "last > through"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_hold_takeover_and_private_rewind_mutants(self):
        for shell, law, original, mutants in (
            ('hold-stream-takeover', "G6 a stalled Open or Opening lease triggers one takeover request for the member (§2.10-H.19 G6)",
             'reporter.arm_hold_takeover(member, asker).await?;', ('let _ = reporter;', 'reporter.arm_hold_takeover(asker, member).await?;')),
            ('hold-stream-takeover', "G6 a stalled Open or Opening lease triggers one takeover request for the member (§2.10-H.19 G6)",
             'if !taken_over && hold_step::takeover_due(monotonic.now() >= arm_by, live)', ('if hold_step::takeover_due(monotonic.now() >= arm_by, live)', 'if !taken_over', 'if !taken_over && hold_step::takeover_due(true, live)')),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'FenceLease::settles(lease.as_ref(), instance, end)', ('taken_over || FenceLease::settles(lease.as_ref(), instance, end)',)),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'SettledStream::Read(end), false, FenceLease::settles', ('SettledStream::Read(end), true, FenceLease::settles', 'SettledStream::Ended, false, FenceLease::settles')),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'SettledStream::Read(through), true, false', ('SettledStream::Ended, true, false', 'SettledStream::Read(Lsn(0)), true, false')),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'None => return Err(fork_fence::fenced()),', ('None => return Ok(SettledStream::Ended),',)),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'hold_step::stream_settles(rests, covered)', ('hold_step::stream_settles(rests, taken_over || covered)',)),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'log.state(member.into())', ('log.state(asker.into())',)),
            ('hold-stream-takeover', "G6 only a resting log or lease coverage at the member's tip settles a stream, never its age (§2.10-H.19 G6, HG3′)",
             'log.tip(member.into())', ('log.tip(asker.into())',)),
            ('hold-stream-takeover', 'G6 the takeover is the pool\'s failover wake, due now (\u00a72.10-H.19 G6)',
             'DuePurpose::Awake { at_micros: 0 }', ('DuePurpose::Unbound { at_micros: 0 }',)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "let ticket = self.gate_ticket(batch).await?;", ("let ticket = None;",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "let sent = match self.seat.admits().await {", ("let sent = match Ok(()) {",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "Self::finish_ticket(ticket, &sent);", ("drop(ticket);",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "TicketAction::Cancel(held) => held.unsent(),", ("TicketAction::Cancel(held) => drop(held),",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "if let Some(ticket) = ticket { ticket.unsent(); }", ("drop(ticket);",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "batch.frames.get(index)?.write.family_mask_read.newest(ancestor.into_bytes())", ("None",)),
            ("hold-private-rewind", "G11 the sealed restore takes a hold ticket before seat admission and cancels it on refusal",
             "Ok(GateCheck::Admitted(ticket)) => Ok(Some(ticket)),", ("Ok(GateCheck::Admitted(ticket)) => Ok(None),",)),
            ("hold-private-rewind", "the seated writer reserves the restore beacon and lands its sections at the same epoch",
             "pub(super) async fn append_restore(", ("pub async fn append_restore(",)),
            ("hold-private-rewind", "the seated writer reserves the restore beacon and lands its sections at the same epoch",
             "let at = writer.reserve()?;", ("let at = writer.next;",)),
            ("hold-private-rewind", "the seated writer reserves the restore beacon and lands its sections at the same epoch",
             "Ok(Append::undecided(version, at, writer_epoch.epoch, record))", ("Ok(Append::undecided(version, at, previous.epoch, record))",)),
            ("hold-private-rewind", "the seated writer reserves the restore beacon and lands its sections at the same epoch",
             "self.land(writer_epoch, vec![write]).await.map(|(_, restore_opening)| restore_opening)", ("self.land(writer_epoch, vec![write]).await.map(|_| None)",)),
            ("hold-private-rewind", "G11 only a rolled batch returns for resealing and a fresh gate check",
             "let AppendFailed::Rolled(rolled) = failed else { return Err(failed.into_error()) };", ("let AppendFailed::Definite { batch: rolled, .. } = failed else { return Err(failed.into_error()) };",)),
            ("hold-private-rewind", "G11 only a rolled batch returns for resealing and a fresh gate check",
             "self.seat.adopt_generation();", ("",)),
            ("hold-private-rewind", "G11 only a rolled batch returns for resealing and a fresh gate check",
             "let sealed = self.seal_under(writes, expected, generation).await?;", ("let sealed = frames;",)),
            ("hold-private-rewind", "G11 only a rolled batch returns for resealing and a fresh gate check",
             "let ticket = match self.prepare_send(&mut batch).await {", ("let ticket = match Ok(None) {",)),
            ("hold-private-rewind", "a started restore keeps an uncertain landing or publication unresolved",
             "seat.admits_answer(&verified).await", ("true",)),
            ("hold-private-rewind", "a started restore keeps an uncertain landing or publication unresolved",
             "Landing::Unknown => Err(AppendFailed::Unknown(AttemptError::MayHold(StorageRefusal::Transient))),", ("Landing::Unknown => Err(AppendFailed::Rolled(Box::new(batch))),",)),
            ("hold-private-rewind", "a started restore keeps an uncertain landing or publication unresolved",
             "Self::Unknown(error) => error.unresolved(),", ("Self::Unknown(error) => error,",)),
            ("hold-private-rewind", "a started restore keeps an uncertain landing or publication unresolved",
             ".map_err(|error| self.begin_write_recovery(AttemptError::Unresolved(error)))?;", (".map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "AttemptError::BeforeAppend(_) => Self::Unsent,", ("AttemptError::BeforeAppend(_) => Self::Absent,",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "AttemptError::Unresolved(_) => Self::Indefinite,", ("AttemptError::Unresolved(_) => Self::Unsent,",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "AttemptError::MayHold(_) => Self::MayHold,", ("AttemptError::MayHold(_) => Self::Absent,",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "OutcomeEffect::MayHaveApplied => interrupted(anomaly),", ("OutcomeEffect::MayHaveApplied => anomaly,",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "in_doubt: seat.is_some_and(|seat| seat.in_doubt()),", ("in_doubt: false,",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "self.discard_carried_above(resumed);", ("",)),
            ("hold-private-rewind", "the writer distinguishes unsent restores from uncertain ones and resets only from its acknowledged prefix",
             "resume_position(stream, writer.acknowledged,", ("resume_position(stream, writer.next,",)),
            ('hold-stream-takeover', 'G6 the settle is bounded by HOLD_ARM_WAIT plus one takeover, then TakeoverBlocked (\u00a72.10-H.19 G6, HC3\u2032)',
             '() = monotonic.sleep_until(give_up) => Err(takeover_blocked()),', ('() = std::future::pending::<()>() => Err(takeover_blocked()),',)),
            ("restorable-floor", "a way of births names each child and each source from the signed record",
             "child: u128::from_be_bytes(fork.child().0)", ("child: ask.of",)),
            ("restorable-floor", "a source that no record names is told as unknown",
             "let behind = if evidence_step::unknown_predecessor(birth.is_some(), replaced) { Behind::Unknown } else { Behind::Nobody };", ("",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "if needs_masks {", ("if !needs_masks {",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "self.database.flush_writer().log_punctures(writer_epoch).await?;", ("",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "root.store(store.as_ref(), self.database.options.database, writer_epoch).await?;", ("root.store(store.as_ref(), uuid::Uuid::nil(), writer_epoch).await?;",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "seat.park(end.through, stored.image.digest())", ("seat.park(opened, stored.image.digest())", "seat.park(end.through, [0; 32])")),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "self.register_rest(writer_epoch, admission, stored).await.map_err(Anomaly::with_prior_use_unknown)?;", ("",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             ".admit_park(self.database.options.database, writer_epoch.epoch, end.0)", (".admit_park(self.database.options.database, writer_epoch.epoch, opened.0)",)),
            ("terminal-successor", "a parked head is shown behind its stored root and its place in the register",
             "self.database.flush_read().register_parked_root(writer_epoch, &installed, admission, stored).await?;", ("let _ = (admission, stored);",)),
            ("hold-private-rewind", "the exact cut supplies the recorded time and only the proof decision permits a cap lookup",
             "let time = opened.recorded_time();", ("let time = None;",)),
            ("hold-private-rewind", "the exact cut supplies the recorded time and only the proof decision permits a cap lookup",
             "self.recorded.is_some()),", ("false),",)),
            ("hold-private-rewind", "the exact cut supplies the recorded time and only the proof decision permits a cap lookup",
             "if looks_up {", ("if true {",)),
            ("hold-private-rewind", "the scoped writer checks the database, pool and cell before consulting the retry key",
             "self.require_own_scope(&scope)?;", ("",)),
            ("hold-private-rewind", "the scoped writer checks the database, pool and cell before consulting the retry key",
             "scope.database == database.into_bytes(), scope.pool", ("true, scope.pool",)),
            ("hold-private-rewind", "the scoped writer checks the database, pool and cell before consulting the retry key",
             "scope.pool == place.pool.name.as_str()", ("true",)),
            ("hold-private-rewind", "the scoped writer checks the database, pool and cell before consulting the retry key",
             "scope.cell == place.cell.as_str()", ("true",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "if !step::own_marker(version.0, state.stream.version(BIRTH)?.0) { return Ok(None); }", ("",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "state.stream.own_lsn(version)?", ("BIRTH",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "self.archive_feed(writer_epoch).report_gap(at);", ("",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "publication.keys.publish().await?;", ("",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "retry: scope.retry_digest,", ("retry: [0; 32],",)),
            ("hold-private-rewind", "settlement uses the newest local marker and records its own order at the observed standing revision",
             "standing.revision, committed", ("standing.revision + 1, committed",)),
            ("hold-private-rewind", "an error after the record says that the restore may have been applied",
             "self.database.writes().recover_unsettled();", ("",)),
            ("hold-private-rewind", "an error after the record says that the restore may have been applied",
             "return Err(error.with_prior_use_unknown());", ("return Err(error);",)),
            ("hold-private-rewind", "an error after the record says that the restore may have been applied",
             "self.settle_awake_restore(writer_epoch, opening).await?;", ("",)),
            ("hold-private-rewind", "settlement precedes receipt lookup and only an absent receipt admits a new judgment",
             "Next::Ask(Ask::Recorded, RestoreRun { order, stage: Stage::Recorded, sealed: None })", ("Next::Ask(Ask::Judge, RestoreRun { order, stage: Stage::Judging, sealed: None })",)),
            ("hold-private-rewind", "settlement precedes receipt lookup and only an absent receipt admits a new judgment",
             "Next::Done(Ok(Answer::Recorded(receipt)))", ("go(order, order.target)",)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its statement names',
             'admit_restore(self.restored.0.as_u128(), id.0.as_u128(), ground, stand)', ('admit_restore(id.0.as_u128(), id.0.as_u128(), ground, stand)',)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its statement names',
             'epoch: identity.writer_epoch, retry_key: &identity.retry_key,', ('epoch: current.r#ref.writer_epoch, retry_key: &identity.retry_key,',)),
            ('hold-private-rewind', 'the order of a restore is judged by the database and the whole suspension that its statement names',
             'began_by: identity.began_by.judged(),', ('began_by: sender.judged(),',)),
            ('hold-private-rewind', 'a restore order is recorded under its own retry key, so another order for the same cut is another restore',
             'serde_json::to_vec(&(key, db, target,', ('serde_json::to_vec(&(db, target,',)),
            ('hold-private-rewind', 'a suspension is read after the restore that may have ended it is finished',
             'self.heads.settle_standing_restore(db).await?;', ('', 'let _ = self.heads.settle_standing_restore(db).await;')),
            ('hold-private-rewind', 'a suspension is read after the restore that may have ended it is finished',
             'let _turn = tenancy.lock_turn().await;\n        self.heads.settle_standing_restore(db)', ('self.heads.settle_standing_restore(db)',)),
            ('hold-private-rewind', 'a suspension is read after the restore that may have ended it is finished',
             'LifecycleRead::Suspension { .. } | LifecycleRead::ReplayRestore { .. }', ('LifecycleRead::ReplayRestore { .. }',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.settle_or_withdraw(db, &tenancy, Some(&identity)).await?;\n        let (version, current)', ('let (version, current)',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.heads.derive(db, Disposition::Parked).await?,\n                    SealOp::Suspend', ('parked_set,\n                    SealOp::Suspend',)),
            ('hold-private-rewind', 'a suspension and a resume take the dues of the version they replace, after they ended a pending restore under the same turn',
             'self.heads.settle_standing_restore(db).await?;\n        let mut view', ('let mut view',)),
            ("hold-private-rewind", "a restore seats its writer only at the admitted parked version and parks it again on either outcome",
             "if before.version() != version", ("if false",)),
            ("hold-private-rewind", "a restore seats its writer only at the admitted parked version and parks it again on either outcome",
             "if !before.is_parked()", ("if false",)),
            ("hold-private-rewind", "a restore seats its writer only at the admitted parked version and parks it again on either outcome",
             "self.seat(db, version, Permit::Own)", ("self.seat(db, version + 1, Permit::Own)",)),
            ("hold-private-rewind", "a restore seats its writer only at the admitted parked version and parks it again on either outcome",
             "Err(_) => crate::lifecycle::aside(self.park(db)).await", ("Err(_) => return Err(no_head())",)),
            ('hold-private-rewind', 'a due finishes the restore that hides its head before it reads the head',
             'acts.heads().settle_standing_restore(db).await?;', ('', 'let _ = acts.heads().settle_standing_restore(db).await;')),
            ('hold-private-rewind', 'a due finishes the restore that hides its head before it reads the head',
             'let _turn = tenancy.lock_turn().await;\n            acts.heads().settle_standing_restore(db)', ('acts.heads().settle_standing_restore(db)',)),
            ('hold-private-rewind', 'a terminal seal takes its cut receipt from the prepared database before recording evidence',
             'evidence.sealed_batch = self.heads.terminal_cut_seal(db, &evidence).await?.as_ref().map(receipt_of).transpose()?;', ('evidence.sealed_batch = None;',)),
            ('hold-private-rewind', 'a terminal seal takes its cut receipt from the prepared database before recording evidence',
             'decision = asked_decision(&evidence, evidence_digest, parked_at);', ('decision = asked_decision(&evidence, evidence_digest, lsn);',)),
            ('hold-private-rewind', 'a terminal seal takes its cut receipt from the prepared database before recording evidence',
             'let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;', ('let key = self.records.terminal_evidence_key(&self.cell, db, predecessor + 1)?;',)),
            ('hold-private-rewind', 'a fork ends a pending restore of its parent before the birth',
             'crate::lifecycle::aside(self.heads.settle_standing_restore(parent)).await?;',
             ('', 'self.heads.settle_standing_restore(child).await?;', 'let _ = self.heads.settle_standing_restore(parent).await;')),
            ('hold-private-rewind', 'a fork ends a pending restore of its parent before the birth',
             'let tenancy = self.residency.tenancy(parent);', ('let tenancy = self.residency.tenancy(child);',)),
            ("hold-private-rewind", "the restore arms row expiry and index activation at the masked cut before appending",
             "self.arm_restored_maintenance(Version(restore.position), restore.cap).await?;", ("",)),
            ("hold-private-rewind", "the restore arms row expiry and index activation at the masked cut before appending",
             "system_time: cap,", ("system_time: Timestamp::MIN,",)),
            ("hold-private-rewind", "the restore arms row expiry and index activation at the masked cut before appending",
             "reporter.arm_row_expiry(options.database, expiry.at_micros).await?;", ("",)),
            ("hold-private-rewind", "the restore arms row expiry and index activation at the masked cut before appending",
             "reporter.arm_index_activation(options.database, expiry).await?;", ("",)),
            ("hold-private-rewind", "parked history retires only on its own registered trim basis and archive account",
             "seal.cursor().database().uuid().as_u128(), self.database.options.database.as_u128()", ("0, 0",)),
            ("hold-private-rewind", "parked history retires only on its own registered trim basis and archive account",
             "TrimEvidence::Parked(seal.clone())", ("TrimEvidence::Parked(other.clone())",)),
            ("hold-private-rewind", "parked history retires only on its own registered trim basis and archive account",
             "let through = basis.cursor().through();", ("let through = Lsn(0);",)),
            ("hold-private-rewind", "parked history retires only on its own registered trim basis and archive account",
             "records.request_trim(basis, &accounted).await?;", ("",)),
            ("hold-private-rewind", "parked history retires only on its own registered trim basis and archive account",
             "records.retire_through(log, basis, &accounted).await", ("records.retire_through(log, other, &accounted).await",)),
            ("hold-private-rewind", "the seated writer rechecks the last commit and suspension before submitting the scoped cut",
             "admitted.covers(database, ends, last_commit.0)", ("true",)),
            ("hold-private-rewind", "the seated writer rechecks the last commit and suspension before submitting the scoped cut",
             "admitted.covers_scope(database, ends)", ("true",)),
            ("hold-private-rewind", "the seated writer rechecks the last commit and suspension before submitting the scoped cut",
             "predecessor_epoch: before.writer_epoch()", ("predecessor_epoch: epoch",)),
            ("hold-private-rewind", "the seated writer rechecks the last commit and suspension before submitting the scoped cut",
             "successor_epoch: epoch,", ("successor_epoch: before.writer_epoch(),",)),
            ("hold-private-rewind", "a finisher parks its own writer or ends the restored suspension at the observed parked revision",
             "if !observed.is_restored_over_suspension()", ("if false",)),
            ("hold-private-rewind", "a finisher parks its own writer or ends the restored suspension at the observed parked revision",
             "if !observed.is_parked() { return Ok(()); }", ("",)),
            ("hold-private-rewind", "a finisher parks its own writer or ends the restored suspension at the observed parked revision",
             "observed.writer_epoch().saturating_sub(1)", ("observed.writer_epoch()",)),
            ("hold-private-rewind", "a finisher parks its own writer or ends the restored suspension at the observed parked revision",
             "CasOutcome::Conflict => Err(head_moved(db, \"another write came before the end of the restored suspension\"))", ("CasOutcome::Conflict => Ok(())",)),
            ('hold-private-rewind', 'a parent refuses a fork while a restore has undone its head or a suspension holds it',
             'observed.standing.writer_admission().require_unsuspended(&self.own.scope.db(db.0))', ('Ok(())',)),
            ('hold-private-rewind', 'a parent refuses a fork while a restore has undone its head or a suspension holds it',
             'observed.standing.require_unquarantined(db)?;', ('',)),
            ('hold-private-rewind', 'a parent refuses a fork while a restore has undone its head or a suspension holds it',
             'cap: restore.target.position, marker', ('cap: marker, marker',)),
            ('hold-private-rewind', 'a wake settles a pending restore before it reads the head it seals over',
             'self.heads.settle_standing_restore(db).await?;\n                Told::Restored',
             ('Told::Restored',)),
            ('hold-private-rewind', 'a drop settles or withdraws a resume under the turn before reading the standing',
             'self.settle_or_withdraw(db, tenancy, None).await?;', ('',)),
            ('hold-private-rewind', 'a drop settles or withdraws a resume under the turn before reading the standing',
             'Act::Read => Ok(Told::Read(self.heads.read_standing(db).await?)),', ('Act::Read => Ok(Told::Settled),',)),
            ('hold-private-rewind', 'a drop settles or withdraws a resume under the turn before reading the standing',
             'self.drop_act(db, tenancy, order, act).await.unwrap_or_else(drop_run::Told::Failed)', ('self.drop_act(db, tenancy, order, act).await.unwrap_or(drop_run::Told::Settled)',)),
            ('hold-private-rewind', 'a pool move settles a pending restore under its turn before it fences the head',
             'self.heads.settle_standing_restore(db).await?;\n        let op = SealOp::PrepareMove',
             ('let op = SealOp::PrepareMove',)),
            ('hold-private-rewind', 'a declared loss checks the observed standing and admits the order at the selected revision',
             'self.heads.admit_loss(db, over, successor, evidence).await?;', ('',)),
            ('hold-private-rewind', 'a declared loss checks the observed standing and admits the order at the selected revision',
             'let found = found_lost(db, version, &current);', ('let found = found_lost(db, expected_version, &current);',)),
            ('hold-private-rewind', 'a declared loss checks the observed standing and admits the order at the selected revision',
             'expected_version: over, end_position,', ('expected_version: over + 1, end_position,',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_hold_issuer_restore_end_and_gate_void_mutants(self):
        """\u00a72.10-H-f3 (H.19 G7, G8, G10, U7, U9; H.17): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-undone-everywhere', 'G10 an issuer restore requested during a hold turn waits in the FIFO: it heads the hold queue only while no hold instance stands (§2.10-H.19 G10, U13)',
             'let busy = match slot.standing_hold() {',
             ('let busy = match None::<&FenceInstance> {',)),
            ('hold-undone-everywhere', 'G10 an issuer restore requested during a hold turn waits in the FIFO: it heads the hold queue only while no hold instance stands (§2.10-H.19 G10, U13)',
             '.filter(|head| !head.is_restore(issuer))',
             ('.filter(|_| false)',)),
            ('hold-undone-everywhere', "G10 a restore's party is never dropped by age, only by its issuer's own actor (§2.10-H.19 G10, U6)",
             'let FenceParty::Create { eligibility, .. } = &mut self.party else { return QueueTurn::Wait };',
             ('let FenceParty::Create { eligibility, .. } = &mut self.party else { return QueueTurn::Expire };',)),
            ('hold-undone-everywhere', 'G10 an awake restore at an issuer holds HOLD(lineage) from before its first read to after its last write (§2.10-H.19 G10, U13)',
             "let party = self.database.take_restore_hold_party().await?;\n        let restored = Box::pin(self.rewind(Order::AsOf(time))).await;\n        party.release().await;",
             ("let restored = Box::pin(self.rewind(Order::AsOf(time))).await;",
              "let party = self.database.take_restore_hold_party().await?;\n        party.release().await;\n        let restored = Box::pin(self.rewind(Order::AsOf(time))).await;")),
            ('hold-undone-everywhere', "G10 a parked issuer's restore takes HOLD(lineage) as an awake one's does (§2.10-H.19 G10)",
             "let party = self.database.take_restore_hold_party().await?;\n        let restored = Box::pin(self.rewind(Order::Cut { to, scope })).await;\n        party.release().await;",
             ("let restored = Box::pin(self.rewind(Order::Cut { to, scope })).await;",
              "let party = self.database.take_restore_hold_party().await?;\n        party.release().await;\n        let restored = Box::pin(self.rewind(Order::Cut { to, scope })).await;")),
            ('hold-undone-everywhere', "G10 the restore's party is taken by the hold queue's CAS, after the descendant gate admits it (§2.10-H.19 G10, H.1.1)",
             '            gate.admits_restore().await?;\n        }\n        let (store, family, issuer)',
             ('        }\n        let (store, family, issuer)',)),
            ('hold-undone-everywhere', 'G10 a restore that waited its bound gives its place up, so it never blocks a hold it does not run beside (§2.10-H.19 G10, U6)',
             '                ForkFence::release_restore_party(store.as_ref(), family, issuer).await?;\n                return Err(fork_fence::restore_fence_busy());',
             ('                return Err(fork_fence::restore_fence_busy());',)),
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
             'if !gate_step::mask_moved(mask.mark, mark_read(index, *ancestor)) { continue; }',
             ('if mark_read(index, *ancestor).is_none() || !gate_step::mask_moved(mask.mark, mark_read(index, *ancestor)) { continue; }',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for shell, law, original, mutants in (
            ('hold-issuer-handoff', 'G7 births are never refused by an instance: the edge a birth opens reads no fence slot (§2.10-H.19 G7)',
             "lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new(), owner, loss });",
             (("if fork_fence::SlotRecord::default().instances.iter().any(|i| i.phase == fork_fence::FencePhase::Captured) { return Err(unlinked()); }\n"
               "        lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new(), owner, loss });"),)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_hold_h19_completion_mutants(self):
        """\u00a72.10-H-h (H.15.1, H.15.10, H.19 U1, U3, U8, U12, G11): the H.19 shells H-h binds to landed code reject their mutants."""
        for shell, law, original, mutants in (
            ('hold-lease-unknown-tail', 'H.15.1 publishing a lease never waits on the stream: it records the sent extent every released ticket raised (\u00a72.10-H.15.1)',
             'FenceLeaseState::Open { fence_seen: view.gating_gen, sent_through: self.sent_through() }',
             ('FenceLeaseState::Open { fence_seen: view.gating_gen, sent_through: *self.settled.borrow() }',)),
            # lower sent_through without recovery
            ('hold-lease-unknown-tail', 'H.15.1 the sent extent only rises with released tickets; only recovery republishes it at the recovered end (\u00a72.10-H.15.1, H.19 U1)',
             'self.sent_through.fetch_max(last.0, Ordering::AcqRel);',
             ('self.sent_through.store(last.0, Ordering::Release);',)),
            # recovery re-sends outside the gate
            ('hold-lease-unknown-tail', 'U3 every send, a re-send included, is gate-checked afresh before it is handed to the keeper (\u00a72.10-H.19 U3)',
             'match gate.check(&gated, |index, ancestor| {\n'
             '            batch.frames.get(index)?.write.family_mask_read.newest(ancestor.into_bytes())\n'
             '        }, last).await {',
             ('match Ok::<GateCheck, Anomaly>(GateCheck::Exempt) {',)),
            ('hold-lease-unknown-tail', 'U3 a recovered not-landed batch is re-sent as a new gated send: it re-enters the send path, whose every batch is gate-checked (\u00a72.10-H.19 U3)',
             "unclaimed.push_front((waiters, *batch));",
             ("unclaimed.push_back((waiters, *batch));",)),
            # recovery only after renew
            ('hold-lease-unknown-tail', "U8 an unknown append's recovery republishes the recovered end on its own, whatever a renewal saw (\u00a72.10-H.19 U8)",
             'gate.settle_recovered(head).await?;',
             ('if *gate.recovery_due().borrow() { gate.settle_recovered(head).await?; }',
              'gate.settle_recovered(Lsn(0)).await?;', 'let _ = gate.settle_recovered(head).await;')),
            ('hold-lease-unknown-tail', "U8 an unknown append's recovery republishes the recovered end on its own, whatever a renewal saw (\u00a72.10-H.19 U8)",
             '(state.stream, Lsn(serving.head()))', ('(state.stream, state.head)',)),
            # a failed renew admits gated sends on a stale view
            ('hold-gate-store-down', 'H.15.10 a renewal that fails refuses gated sends Busy until one succeeds; no gated send is admitted on a stale view (\u00a72.10-H.15.10)',
             'gate_w33_step::view_current(age, self.interval.as_nanos(), is_open)',
             ('age.is_some()', 'gate_w33_step::view_current(age, self.interval.as_nanos(), true)')),
            ('hold-gate-store-down', 'H.15.10 a renewal that fails refuses gated sends Busy until one succeeds; no gated send is admitted on a stale view (\u00a72.10-H.15.10)',
             '            self.renew().await.map_err(gate_error)?;',
             ('            if self.renew().await.is_err() { return Ok(GateCheck::Exempt); }',)),
            # coordinator's read only
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        # renew waits for settlement under the lock
        self.check_forbidden_replacements('hold-lease-unknown-tail', 'H.15.1 no renewal waits for settlement under the gate lock (\u00a72.10-H.15.1)',
            "        let mut state = self.state.write().await;\n        if self.current(&state) { return Ok(()); }",
            ("        let mut state = self.state.write().await;\n        let _ = self.settled.subscribe().wait_for(|settled| *settled >= self.sent_through()).await;\n        if self.current(&state) { return Ok(()); }",))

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
             "PlanRead::Confirm => Told::Placed(self.writer.database.flush_read().publication_order()?.1.0),",
             ("PlanRead::Confirm => Told::Placed(0),",)),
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
            ("the default retry window is one hour",
             "DEFAULT_MAX_RETRY_WINDOW: Duration = Duration::from_secs(3_600);",
             "DEFAULT_MAX_RETRY_WINDOW: Duration = Duration::from_secs(7_200);"),
            (window, "DEFAULT_MAX_RETRY_WINDOW.min(history_window)", "DEFAULT_MAX_RETRY_WINDOW"),
            (window, "key, witnessed_lower, folded, DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),",
             "key, witnessed_lower, None, DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),"),
            (window, "DEFAULT_MAX_RETRY_WINDOW.as_micros(), history_window.as_micros(),",
             "DEFAULT_MAX_RETRY_WINDOW.as_micros(), u128::MAX,"),
            (window, "RetryWindow::Expired(not_after) => Err(SubmitRefusal::KeyExpired { not_after }),",
             "RetryWindow::Expired(_) => Ok(()),"),
            (window, "RetryWindow::TooLong(not_after) => Err(SubmitRefusal::KeyWindowTooLong { not_after, max_window }),",
             "RetryWindow::TooLong(_) => Ok(()),"),
            (stage, "Arc::ptr_eq(&predecessor, self.predecessor_meta())", "true"),
            (stage, "generation == self.generation(), Arc::ptr_eq", "true, Arc::ptr_eq"),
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
            (stage, "pending.write().predecessor() == self.tx_basis()", "true"),
            ("pending position and staged ownership come from the same timed cut",
             "tx.receipt(), tx.receipt_namespace())", "tx.receipt(), None)"),
            ("pending position and staged ownership come from the same timed cut",
             "(write.predecessor(), write.tx_key(),", "(None, write.tx_key(),"),
            (stage, "pending.owns_original(InFlight::opening), pending,", "true, pending,"),
            ("missing decision reads take precedence over any provisional append",
             "state_step::retry_decision(misses.len(), result", "state_step::retry_decision(0, result"),
            ("the stored sample is distinct from the assigned receipt instant",
             "(frame.observed().0, frame.time().0)", "(frame.time().0, frame.time().0)"),
            ("the stored sample is distinct from the assigned receipt instant",
             "self.admitted_at.0, self.receipt.system_time.0, frame", "self.receipt.system_time.0, self.receipt.system_time.0, frame"),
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
             'Some(intent) => intent,', 'Some(_) => Sha256::digest(canonical.as_bytes()).into(),'),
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
             "Submit::activate_index_stage(log, nomination, attempt)", "Submit::activate_index_stage(log, nomination, [0; 32])"),
            ("the permit checks the current writer epoch and append authority",
             "!plan_step::epoch_matches(writer.authority()?.epoch.0, self.epoch)", "false"),
            ("the host consumes the permit on its nominated write",
             "async fn execute(self, writer: &mut WriterCore)", "async fn execute(&self, writer: &mut WriterCore)"),
            ("the public command rejects expiry in either branch",
             "submit.names_index_activation().is_some()", "false"),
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
             "        self.buffers.object_store().keys().entropy().fill_bytes(&mut nonce).map_err(|_| rtdb_value::errors::entropy_failed())?;\n", ""),
            ("every page of rows is ordered under such a key",
             "Submit::sweep(log, key, entries)", "Submit::sweep(log, RetryIdentity::perpetual(entries[0].key.as_slice()).unwrap(), entries)"),
            ("checking a maintenance permit or rejecting a public command precedes lookup",
             ("permit.check(self, request)?;\n"
              "                self.settled_prefix()?;"), "self.settled_prefix()?;"),
            ("the fresh order rechecks the maintenance permit",
             "TransactionOrder::Maintenance(permit) => return permit.check(self, request),", "TransactionOrder::Maintenance(_) => return Ok(()),"),
            ("Cell activates a stored index stage through its held seat's maintenance port",
             'seat.writer().activate_index_stage(expiry.clone()).await?', "seat.handle().activate_index_stage(expiry.clone()).await?"),
        ):
            self.check_rejected_replacements("host-maintenance-authority", law, original, (mutant,))

    def test_scoped_progress_mutants(self):
        for law, original, mutant in (
            ('Data binds a role to the tables of its typed read before it routes or opens the read',
             'let admitted = Self::bind_read_role(admitted, &request)?;',
             ''),
            ("Native admits scoped rows before it opens any progress-bearing query",
             "*admitted.reader_scope() == ScopeFilter::Database,",
             "true,"),
            ("Native frames take their database ID from the page only with a visible trailer basis",
             "query_step::frame_identity(&self.trailer.basis, self.page.basis.database_id())",
             "Some(self.page.basis.database_id())"),
            ("Native schema, data and trailer frames use the same disclosure rule",
             "let schema_frame = query_ipc(opened.frame_database(),",
             "let schema_frame = query_ipc(bytes::Bytes::copy_from_slice(&opened.page.basis.database_id()),"),
            ("Native suppresses the basis and system time for a scoped query",
             "basis: basis.map(Into::into),",
             "basis: Some(view_cut.basis.into()),"),
            ("Native suppresses the basis and system time for a scoped query",
             "system_time_micros, claim, next: None, applied_position,",
             "system_time_micros: 1, claim, next: None, applied_position,"),
            ("session progress refuses before evaluating raw inputs or opening a catalog",
             "ControlStatement::Show { name } => ProgressAsked::Shows(shown(name)),",
             "ControlStatement::Show { name } => ProgressAsked::Shows(Shown::Other),"),
            ("session progress refuses before evaluating raw inputs or opening a catalog",
             "        self.admit_control(statement, arguments, options)?;\n        let allocation = self.admit_control_arguments(arguments)?;\n",
             "        let allocation = self.admit_control_arguments(arguments)?;\n        self.admit_control(statement, arguments, options)?;\n"),
            ("each name that SHOW answers from the progress of a database is read as such",
             '        "latest_completed_txs" => Shown::LatestCompleted,\n', ""),
            ("portable session state protects the private progress floor",
             "session_state_step::portable_floor(self.service.require_progress_authority().is_ok(),",
             "session_state_step::portable_floor(true,"),
        ):
            self.check_rejected_replacements("scoped-progress", law, original, (mutant,))

        self.check_forbidden_replacements(
            "host-maintenance-authority", "a maintenance permit has no external constructor",
            "fn mint(database:", ("pub fn mint(database:", "pub(crate) fn mint(database:"),
        )

    def test_session_floor_authority_and_installation(self):
        for law, original, mutants in (
            ("portable session state protects the private progress floor",
             "transaction_step::restore_progress(read_floor.is_empty(),",
             ("transaction_step::restore_progress(true,",)),
            ("portable session state protects the private progress floor",
             "read_floor.merge(&current.value);",
             ("read_floor = current.value.clone();",
              "")),
            ("portable session state protects the private progress floor",
             "let read_floor = transaction_step::charge_floor(read_floor.is_empty(), read_floor,",
             ("self.read_floor = None;\n        let read_floor = transaction_step::charge_floor(read_floor.is_empty(), read_floor,",
              "let read_floor = transaction_step::charge_floor(true, read_floor,")),
            ("portable session state protects the private progress floor",
             "self.replace_settings(settings)?;\n        self.read_floor = read_floor;",
             ("self.read_floor = read_floor;\n        self.replace_settings(settings)?;",
              "self.replace_settings(settings)?;\n        self.read_floor = None;")),
            ("await tokens require progress authority before decoding and installing the floor",
             "self.service.require_progress_authority()?;\n        let floor = transaction_step::decoded_floor",
             ("let floor = transaction_step::decoded_floor",)),
            ("await tokens require progress authority before decoding and installing the floor",
             "self.set_read_floor(floor)",
             ("self.set_read_floor(None)",)),
            ("a direct floor update checks authority and charges before changing the held floor",
             "session_state_step::floor_update(floor.map(|floor| (floor, self.service.require_progress_authority())))?",
             ("floor",)),
            ("a direct floor update checks authority and charges before changing the held floor",
             "install_step::charged_floor(&mut self.read_floor, charge)",
             ("install_step::charged_floor(&mut self.read_floor, charge).or(Ok(()))",
              "self.read_floor = None;\n        install_step::charged_floor(&mut self.read_floor, charge)")),
            ("a refused floor charge preserves the current floor and returns the refusal",
             "None => *current = None,",
             ("None => {},",)),
            ("a refused floor charge preserves the current floor and returns the refusal",
             "Some(Ok(floor)) => *current = Some(floor),",
             ("Some(Ok(_)) => *current = None,",)),
            ("a refused floor charge preserves the current floor and returns the refusal",
             "Some(Err(reason)) => return Err(reason),",
             ("Some(Err(reason)) => { *current = None; return Err(reason); },",
              "Some(Err(_)) => return Ok(()),")),
            ("only authorized images carry a held floor",
             "if authorized { held } else { None }",
             ("held",
              "None")),
            ("a refused progress check cannot become a floor update",
             "Some((_, Err(error))) => Err(error),",
             ("Some((_, Err(_))) => Ok(None),",
              "Some((floor, Err(_))) => Ok(Some(floor)),")),
            ("a malformed await token cannot clear the floor",
             "Some(Err(reason)) => Err(reason),",
             ("Some(Err(_)) => Ok(None),",)),
            ("a nonempty restored floor requires progress authority",
             "if empty { Ok(()) } else { authorize() }",
             ("Ok(())",
              "if empty { authorize() } else { Ok(()) }")),
        ):
            self.check_rejected_replacements("scoped-progress", law, original, mutants)

    def test_live_reservation_limits_come_from_control_for_each_fresh_grant(self):
        shell = "reservation-order"
        for law, original, replacement in (
            ("a birth record's ordering provision cannot be replaced under its current tag (P11)",
             "self.name_bindings().create(&key, &record).await", "self.name_bindings().cas(&key, None, &record).await"),
            ("a birth record's register family admits no replacement (P11)",
             "WriteDiscipline::CreateThenDelete, \"name-binding\"", "WriteDiscipline::CasThenDelete, \"name-binding\""),
            ("the hosted opener receives the control records as its reservation policy reader",
             "reservation_policy: rtdb_writer::ReservationPolicy::Controlled(Arc::new(WriterPorts::new(registers.control_records()))),", "reservation_policy: rtdb_writer::ReservationPolicy::Fixed(None),"),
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
            "    pub heads: Option<Arc<NodeHeads>>,\n",
            ("    pub heads: Option<Arc<NodeHeads>>,\n    pub limits: Route<{ cell_paths::SET_RESERVATION_LIMITS }>,\n",))

    def test_placed_append_requires_verified_origin_and_current_authority(self):
        stages = "the publication stages take each input from the sending seat and the install"
        for original, replacement in (
            ("seat.authority() != self.writer_epoch", "false"),
            ("!seat.owns(&self.verified)", "false"),
            ("HeldNow::of(self.verified.cursor(), self.group.epoch())", "HeldNow::of(other.cursor(), self.group.epoch())"),
            ("claim.epoch_of(current)", "Some(claim.group.epoch())"),
            ("self.database.install_committed(state);", ""),
            ("self.database.kept_packets.keep(packet, &self.database.options.memory);", ""),
            ("publish_order::owned(&self.group, held).ok_or_else(no_writer)?", "publish_order::owned(&other, held).ok_or_else(no_writer)?"),
            ("database.require_live_seat()?;", ""),
            ("self.database.seat.phase.writer().map(|writer| writer.writer_epoch.epoch)", "Some(group.epoch())"),
        ):
            self.check_rejected_replacements("append-witness", stages, original, (replacement,))

    def test_adapter_erase_admission(self):
        shell = "unit-binding-retirement"
        law = "Every erase names a nonempty set of scope keys"
        self.check_rejected_replacements(shell, law, "append_step::erase_scope_present(erase.scope_keys.len())", ("true",))
        self.check_forbidden_replacements(
            shell, "The adapter no longer decodes proposed unit bindings", "append_step::erase_scope_present(erase.scope_keys.len())",
            ("BoundUnit::from_bytes(&erase.proposed_unit);",),
        )

    def test_ordered_writes_check_unit_authority_and_closure(self):
        for law, original, mutant in (
            ("an ordered put reports the first closed unit and propagates an unread ledger",
             "closing.contains(*unit), |unit| view.is_erased(unit)", "false, |unit| view.is_erased(unit)"),
            ("an ordered put reports the first closed unit and propagates an unread ledger",
             "Barred::Unread(_) => Refusal::EvidenceUnavailable,", "Barred::Unread(_) => return Refusal::InvalidMutation { mutation },"),
            ("the batch collects every opaque erase key before it applies the initial writes",
             "Mutation::Erase(erase) => Some(erase.scope_keys.iter().cloned()),", "Mutation::Erase(_) => None,"),
            ("the batch collects every opaque erase key before it applies the initial writes",
             "let closing = closing_units(ops);", "let closing = BTreeSet::new();"),
            ("every emitted write is checked for closed units before entering the overlay",
             "unerased(view, &closing, &write, mutation)?;", ""),
            ("a client must be allowed to name every supplied unit including receipt dependencies",
             "if names_receipt_dependency(unit) { return UnitName::Receipt; }", ""),
            ("a client must be allowed to name every supplied unit including receipt dependencies",
             ".all(|unit| may_name(unit_name(unit)))", ".any(|unit| may_name(unit_name(unit)))"),
        ):
            self.check_rejected_replacements("unit-binding-retirement", law, original, (mutant,))

    def test_unit_binding_retirement_mutants(self):
        shell = "unit-binding-retirement"
        for law, original, mutant in (
            ("AD1 the record decodes each dated unit at the receipt basis and checks all mints before returning",
             "message.dated_units.into_iter()", "message.dated_units.into_iter().skip(1)"),
            ("AD1 the record decodes each dated unit at the receipt basis and checks all mints before returning",
             "tx.check_unit_mints(tx.dated_units())?;\n        Ok(Self::Tx(tx))", "Ok(Self::Tx(tx))"),
            ("AD1 the retirement head commits the minimum window and maximum skew with its frontier",
             "w_floor: self.w_floor.min(other.w_floor)", "w_floor: self.w_floor.max(other.w_floor)"),
            ("AD1 the retirement head commits the minimum window and maximum skew with its frontier",
             "skew_ceil: self.skew_ceil.max(other.skew_ceil)", "skew_ceil: self.skew_ceil.min(other.skew_ceil)"),
            ("AD1 the lineage manifest stores the upper keeper witness for fork and loss births",
             "witnessed.map(|witness| witness.upper())", "witnessed.map(|witness| witness.lower())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_witnessed_write_is_assigned_after_its_speculative_predecessor_at_its_next_position(self):
        shell = "witnessed-assignment"
        one = (
            "            grant.frame().with_witnessed_lower(now).with_witnessed_upper(witnessed.upper())\n"
            "                .with_census_moment(census_moment), now,\n"
            "            write_ctx.with_counter_epoch(writer_epoch.epoch));"
        )
        group = (
            "let frame = grant.frame().with_witnessed_lower(member_clock.now).with_census_moment(census_moment)\n"
            "            .with_witnessed_upper(member_clock.ceiling);"
        )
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
             "let through = writer.acknowledged;", "let through = writer.next;"),
            ("every seated write is witnessed by the keepers",
             "self.database.seat.witnessed.observe(through, window);\n        Ok(Some(window))", "Ok(Some(window))"),
            ("a single witnessed write decides at its witnessed grant's frame",
             "self.database.require_live_seat()?;\n        if self.database.authority()? != writer_epoch { return Err(no_writer()); }",
             "self.database.require_live_seat()?;"),
            ("a single witnessed write decides at its witnessed grant's frame",
             one, one.replace("grant.frame()", "Frame::at(grant.version)")),
            ("a single witnessed write decides at its witnessed grant's frame",
             one, one.replace(".with_witnessed_lower(now)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "DecisionContext::for_write(frame, now, write.with_answer_replays",
             "DecisionContext::for_write(frame, Timestamp(0), write.with_answer_replays"),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace("grant.frame()", "Frame::at(grant.version)")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace(".with_census_moment(census_moment)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace(".with_witnessed_lower(member_clock.now)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace(".with_witnessed_upper(member_clock.ceiling)", "")),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             "            Some(&answer_replays),\n            checked.as_ref(),\n            &kernel,\n            context,\n            None,\n            preparation,", "            Some(&answer_replays),\n            None,\n            &kernel,\n            context,\n            None,\n            preparation,"),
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
        one_now = "        let scope = order.authority();\n        let now = witnessed.lower().timestamp();\n"
        one_grant = "        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?;\n        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;"
        one_retry = "        if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n            return Ok(Planned::Answer(Unsent::Current(receipt)));\n        }\n"
        group_retry = "        if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n            return Ok(MemberResult::Planned(Planned::Answer(Unsent::Current(receipt))));\n        }\n"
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
             "let through = writer.acknowledged;\n        let window = self.database.log().time_window().await?;\n"
             "        self.database.seat.witnessed.observe(through, window);\n        Ok(Some(window))",
             "Ok(None)"),
            (one, one_now, one_now.replace("witnessed.lower().timestamp()", "(self.database.clock)()")),
            (one, one_now, one_now.replace("witnessed.lower().timestamp()", "witnessed.upper()")),
            (group, "now: witnessed.lower().timestamp(),", "now: witnessed.upper(),"),
            (one, one_grant, one_grant.replace("writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?",
                                               "writer.grant_at_floor(stream, now, rtdb_tx::time_window::TimeWindow::of(request))?")),
            ("a retry receipt is read from the durable ledger",
             "prepared.durable.cut() == state.cut(),", "true,"),
            ("a retry receipt is read from the durable ledger",
             "writer.pipeline.generation() == prepared.mark.generation,", "true,"),
            ("a retry receipt is read from the durable ledger",
             "std::ptr::eq(state, writer.pipeline.durable()),", "true,"),
            ("a retry receipt is read from the durable ledger",
             "state.retry_receipt(&prepared.durable, request, namespace).map_err(lookup_error)?",
             "state.retry_receipt(&prepared.durable, request, namespace)?"),
            (one, one_retry, ""),
            (one, "self.database.require_fresh_premises(premises)?;\n        if let Some(turn)",
             "if let Some(turn)"),
            (group, group_retry, ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_timed_write_is_judged_at_ordering_in_one_receipted_record(self):
        # E-deadline-at-ordering: RTDB.Writer.Window deadline laws and Controls.
        shell = "window-pending"
        judged = "an append deadline uses its granted time and a validation uses its observed head time"
        expired = "a write at or past its deadline is refused rtdb/window-expired as a caller error"
        for law, original, replacement in (
            (judged, "let decision_time = Timestamp(judge_step::judgment_time(validation, now.0, cut.system_time.0));", "let decision_time = now.max(cut.system_time);"),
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
        guard = "an annex-only standing write checks the suspension at its exact observed version"
        replace = "standing replacement encodes a live successor and compares the prior tag"
        for law, original, mutant in (
            (guard, "observed.standing.require_annex_preserves_suspension(next)?;", ""),
            (guard, "match settle(db, self.records.replace_standing(&self.cell, &observed.record, next))",
             "match settle(db, self.records.replace_standing(&self.cell, &observed.record, &observed.standing))"),
            (guard, "reread.standing == *next, reread.version(), expected_version", "true, reread.version(), expected_version"),
            (replace, "step::replace_live(current, next.is_ended())", "step::replace_live(current, false)"),
            (replace, "let next = prior.value.restanding(next)?;\n        let key = key(cell, prior.value.database)?;\n"
             "        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await",
             "let next = prior.value.restanding(next)?;\n        let key = key(cell, prior.value.database)?;\n"
             "        self.standings().cas(Expected::at(&key, None)?, &next).await"),
        ):
            self.check_rejected_replacements("standing", law, original, (mutant,))

    def test_resume_seats_and_completes_over_the_selected_standing(self):
        run = "the selected revision seats a writer and its completion must match both revision and epoch"
        dispatch = "selection and withdrawal use standing writes and completion takes the requested seat"
        withdraw = "withdrawal replaces only a parked pending Resume at the observed version"
        wake = "a pending Resume carries the admitted epoch floor and the selected write through installation"
        record = "the writer seat and Resume completion share one tagged standing write"
        for law, original, mutant in (
            (run, "shown.version == seated.version", "true"),
            (run, "shown.writer_epoch == seated.writer_epoch", "true"),
            (dispatch, "&next_standing, ResumeWrite::Withdraw", "&next_standing, ResumeWrite::Select"),
            (dispatch, "self.seats.seat(db, expected_version, permit)", "self.seats.seat(db, 0, permit)"),
            (withdraw, "observed.standing.is_resuming(), observed.is_parked()", "true, observed.is_parked()"),
            (withdraw, "observed.standing.is_resuming(), observed.is_parked()", "observed.standing.is_resuming(), true"),
            (wake, "seating_step::seat_write(observed.standing.is_resuming())", "SeatWrite::Serve"),
            (wake, "self.record_seat(db, judged, write, &fresh.opening)", "self.record_seat(db, judged, SeatWrite::Serve, &fresh.opening)"),
            (wake, "self.records.seat_resumed(&self.cell, prior, opening)", "self.records.seat_writer(&self.cell, prior, opening)"),
            (record, "successor_epoch: opening.seat.epoch()", "successor_epoch: self.epoch"),
            (record, "completion_version: next.revision", "completion_version: self.revision"),
            (record, "Some(prior.value.resumed(opening)?)", "prior.value.seated(opening)?"),
            (record, "let expected = Expected::at(&key, Some(&prior.tag))?;\n        Ok(Recorded::Written",
             "let expected = Expected::at(&key, None)?;\n        Ok(Recorded::Written"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_standing_ends_only_by_end_and_keeps_a_suspension_under_its_cas(self):
        shell = "standing"
        ended = "Self::Ended(decision) => return Err(StandingRefusal::Ended(decision.clone())),"
        erase_cas = "erase_step(cut.parked(), held, expected_head.parked(), next_cut.parked(), writer_epoch, non_erase_at)"
        moved = "cut.head_version = next_head_version,"
        release = "if effects.release {\n                self.release_sealed_tenancy(tenancy).await;\n            }"
        for law, original, replacement in (
            ("an ended standing refuses every event with its decision before any event is read", ended,
             "Self::Ended(decision) => return Ok(Self::Ended(decision.clone())),"),
            ("an ended standing refuses every event with its decision before any event is read",
             "if !may_follow(from, act, to) || !carries(", "if !carries("),
            ("an ended standing refuses every event with its decision before any event is read",
             " || !carries(from.place, act, to.place, self.carried(&next)) {", " {"),
            ("a quarantine blocks a terminal seal",
             "standing_w50_step::blocks_end(self.quarantine.is_some(), seal)", "standing_w50_step::blocks_end(false, seal)"),
            ("an erase while suspended is admitted only at the expected head and version, else returns the current head, version and identity",
             erase_cas, erase_cas.replace("expected_head.parked()", "cut.parked()")),
            ("a floor raise or pool move keeps the suspension identity and the parked position and advances the version",
             moved, moved.replace("head_version", "head_position")),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             "if self.quarantine.is_some() {\n            return Err(StandingRefusal::Quarantined);", "if false {\n            return Err(StandingRefusal::Quarantined);"),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             "cut.parked(), held, expected_head.parked(), selects, retire_through, identity.writer_epoch, selected.successor_from,",
             "cut.parked(), held, expected_head.parked(), selects, retire_through, retire_through, selected.successor_from,"),
            ("a restore ends a suspension and retires the epoch that wrote the replaced head",
             "standing_w50_step::retire_replaced(*retired_through, replaced_epoch)", "*retired_through"),
            ("a resume completes only with a writer epoch above the retired ones",
             "Err(StandingRefusal::EpochRetired { retired_through, attempted: self.successor_from })", "Ok(retired_through)"),
            ("a quarantine is kept by every event but its clearance",
             "quarantine: self.quarantine, retired_move: self.retired_move,", "quarantine: None, retired_move: self.retired_move,"),
            ("a quarantine is kept by every event but its clearance",
             "retired_through: *retired_through, resumed: None }", "retired_through: 0, resumed: None }"),
            ("a quarantine is kept by every event but its clearance",
             "Marking::RecordQuarantine(mark) => {\n                self.quarantine = Some(next_step::first_mark(self.quarantine, mark));", "Marking::RecordQuarantine(mark) => {\n                self.quarantine = Some(mark);"),
            ("a quarantine is kept by every event but its clearance",
             "next_step::verified_through(existing.verified_through, verified_through)", "verified_through"),
            ("only a suspended service holds no idle seat",
             "matches!(self, Self::Suspended { .. })", "false"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             release, ""),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "self.report_position(tenancy, effects.release, *writer_epoch, *version, Lsn(*lsn))",
             "self.report_position(tenancy, false, *writer_epoch, *version, Lsn(*lsn))"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "Self::Park { .. } | Self::Suspend { .. } | Self::End { .. }\n            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,", "Self::Suspend { .. } | Self::End { .. }\n            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "Self::Park { .. } | Self::Suspend { .. } | Self::End { .. }\n            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,", "Self::Park { .. } | Self::End { .. }\n            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,"),
            ("a successful suspension seal releases the tenancy before reporting and hygiene",
             "Self::Park { .. } | Self::Suspend { .. } | Self::End { .. }\n            | Self::DeclareLost { .. } | Self::Restore { .. } => Seal::Release,", "Self::Park { .. } | Self::Suspend { .. } | Self::End { .. }\n            | Self::Restore { .. } => Seal::Release,"),
            ("releasing the sealed tenancy closes any held writer before retiring its state",
             "self.heads.release(tenancy.db()).await;\n        }\n        tenancy.swap_state(TenancyState::Released);",
             "self.heads.release(tenancy.db()).await;\n        }"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "expected_head: ExpectedHead { position: view.position.0, version: view.version },",
             "expected_head: ExpectedHead { position: view.position.0, version: view.version.saturating_sub(1) },"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "suspension_w50_step::retire_through(retired_through, identity.writer_epoch, view.writer_epoch)",
             "suspension_w50_step::retire_through(retired_through, identity.writer_epoch, 0)"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "successor_from: next_u64(retire_through, rtdb_log::errors::exhausted)?",
             "successor_from: retire_through"),
            ("a resume checks the requested cut and observed head, retires the suspension epoch, and seats the successor before completing",
             "SealOp::FinishResume { expected_version: over, permit: Permit::Own }",
             "SealOp::FinishResume { expected_version: 0, permit: Permit::Own }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        forbid_check = next(
            check for check in json.loads((RULES / "standing.json").read_text())["checks"]
            if "the writer performs no control-register I/O" in check.get("forbid", {})
        )
        for target_rel, injection in (
            ("rust/crates/writer/src/record_protection.rs", "\n// test: registers.quarantines()\n"),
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
             "restore_opening(store, domain, database, Lsn(at), log)",
             "restore_opening(store, domain, database, Lsn(version.0), log)"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "!address::at_version(version, &restore.opening.fields)", "false"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "address::at_position(true, at, &restore.opening.fields)",
             "address::at_position(true, restore.marker_position(), &restore.opening.fields)"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "let restore = KeptRestore::decode(&bytes)?;\n    restore.verify(log, database)?;", "let restore = KeptRestore::decode(&bytes)?;"),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "|| !self.opening.verifies_digest(digest)?", ""),
            ("a restore version resolves through the retained index and authenticates the resulting LSN",
             "restore_opening(store, domain, database, Lsn(at), log).await?.ok_or_else(malformed)?",
             "match restore_opening(store, domain, database, Lsn(at), log).await? { Some(r) => r, None => return Ok(None) }"),
            ("an Exact restore cut uses the authenticated version of its signed frame",
             "frame.cut.version == version", "true"),
            ("an Exact restore cut uses the authenticated version of its signed frame",
             "opening.header.digest() == exact.seal.frame_digest", "true"),
            ("an Exact restore cut uses the authenticated version of its signed frame",
             "Some(opening.encode()? == exact.frame)", "Some(true)"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "            cap: self.cap_position,\n            cap_time: Self::timestamp(self.cap_time_micros),", "            cap: Version(self.marker_position.0),\n            cap_time: Self::timestamp(self.cap_time_micros),"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "            marker: self.marker_version,\n            marker_commit: Self::timestamp(self.restore_time_micros),", "            marker: Version(self.marker_position.0),\n            marker_commit: Self::timestamp(self.restore_time_micros),"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "self.link().checked_time(self.predecessor()).is_some()", "self.link().checked_time(None).is_some()"),
            ("restore caps and predecessor versions are ordered against the marker version",
             "cap_time: Self::timestamp(self.cap_time_micros),", "cap_time: None,"),
            ("archived Exact evidence requires an LSN for physical reads",
             "pub async fn cut(&self, at: Lsn)", "pub async fn cut(&self, at: u64)"),
            ("floor projection compares the requested version against the applied version frontier",
             "within_frontier(position, head_version.0)", "within_frontier(position, self.end.0)"),
            ("a catalog fork pin carries a root LSN and an exact version on distinct types",
             "pub root_lsn: Lsn,", "pub root_lsn: u64,"),
            ("a catalog fork pin carries a root LSN and an exact version on distinct types",
             "pub exact: Option<(Version, Timestamp)>,", "pub exact: Option<(Lsn, Timestamp)>,"),
            ("the fork catalog opens the requested cut under its own history floor",
             "&head, &storage, BasisHead::Applied(publish.frontier), request,",
             "&head, &storage, BasisHead::Applied(publish.frontier), BasisRequest::Head,"),
            ("the writer's exact child basis crosses the root opener as a version",
             "struct ExactFork {\n    version: Version,", "struct ExactFork {\n    version: u64,"),
            ("the writer's exact child basis crosses the root opener as a version",
             "step::needs_exact_cut(matches!(from, ForkFrom::Head), version.0, publication.frontier.0)", "false"),
            ('replay takes the parent cut only from a signed fork genesis that matches the registered birth edge',
             'edge.predecessor == rtdb_catalog::page_names::database_id(Uuid::from(cut.database)),', 'true,'),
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
             "observed.version() != expected || observed.record.value.loss().is_some()", "observed.record.value.loss().is_some()"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "observed.version() != expected || observed.record.value.loss().is_some()", "observed.version() != expected"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "Some(seat) if self.names_tenure(&observed, &seat).is_some()", "Some(seat)"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "self.reader_of(&observed).await?.applied_frontier()", "self.writer_for(db)?.writer().applied_frontier()"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "applied.inherited_birth_version.ok_or_else", "Some(applied.version).ok_or_else"),
            ("the restore frontier is opened at the expected head generation and projected in versions",
             "| None => applied.version,", "| None => applied.cut.basis.version(),"),
            ('a restore is admitted against the recorded frontier of the head version that it read',
             'Told::Admitted { frontier: frontier.0 }', 'Told::Admitted { frontier: position.0 }'),
            ('a restore is admitted against the recorded frontier of the head version that it read',
             'acts.heads.restore_frontier(db, version).await?', 'acts.heads.restore_frontier(db, position.0).await?'),
            ("a fork without a time is cut at the version that a reader of the latest head tells",
             "LifecycleReadAnswer::ForkPoint(Some(version)) => version,", "LifecycleReadAnswer::Head(Some(view)) => Version(view.position.0),"),
            ("a fork that names a valid time is refused",
             "if valid_time_micros.is_some() {", "if false {"),
            ("the point of a fork at the head is the frontier of a reader there",
             "Ok(Some(self.heads.restore_frontier(db, head.version).await?.version))", "Ok(Some(Version(head.position.0)))"),
            ("a fork is cut at a version, which the log position of a head is not",
             "    pub position: Lsn,", "    pub position: u64,"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (mutant,))

    def test_an_offset_fork_genesis_authenticates_the_inherited_version_and_physical_successor(self):
        for shell, law, original, mutant in (
            ("restore-scales", "fork genesis opens an empty log and states the selected version of its authenticated fold",
             "control_order::opens_fork(self.root.is_some(), self.head.0, lsn.0)", "control_order::opens_fork(self.root.is_some(), self.head.0, frame_version.0)"),
            ("restore-scales", "fork genesis opens an empty log and states the selected version of its authenticated fold",
             "meta.inherited_birth_version().map(|version| version.0), cut.version.0", "Some(cut.version.0), cut.version.0"),
            ("restore-scales", "the writer signs the inherited version of its authenticated cold birth",
             "self.require_prefix()?.pending_fork().ok_or_else", "other.pending_fork().ok_or_else"),
            ("restore-scales", "the writer signs the inherited version of its authenticated cold birth",
             "self.db_log.set_fork_birth(origin);", "self.db_log.set_fork_birth(other);"),
            ("registered-retained-roots", "an unprojected birth replays the exact parent catalog from its own retained reference",
             "Ok((head, selected))", "Ok((head, estimated))"),
            ("registered-retained-roots", "a projected birth pairs the inherited version with its recorded image time",
             "Basis::new(fork.parent.into_bytes(), version.0), system_time", "Basis::new(fork.parent.into_bytes(), fork.at), system_time"),
            ("registered-retained-roots", "a projected birth pairs the inherited version with its recorded image time",
             "let system_time = fork.shared.as_ref().map(|image| image.time)", "let system_time = Some(fork.birth_time)"),
            ("registered-retained-roots", "cold fork replay checks the birth before opening its catalog",
             "let point = ForkPoint { cut };", "let point = ForkPoint { cut: state.transactions.cut() };"),
            ("registered-retained-roots", "cold fork replay checks the birth before opening its catalog",
             'birth.image().through.next()', 'Lsn(fork.at).next()'),
            ("registered-retained-roots", "cold fork replay checks the birth before opening its catalog",
             "open_fork_birth(&birth, catalogs).await?", "open_fork_birth(&other, catalogs).await?"),
            ("registered-retained-roots", "replay rejects missing or substituted fork origins",
             "if entry.fork != self.pending_fork {", "if false {"),
            ("r60-birth", "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)",
             ".chain(inherited).chain(markers).max();", ".chain(markers).max();"),
            ("r60-birth", "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)",
             "self.inherited_birth_version().max(self.birth_root_version())", "self.inherited_birth_version()"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_projected_fork_birth_checks_the_cut_instead_of_the_checkpoint_lsn(self):
        shell = "restore-scales"
        for law, original, mutant in (
            ("the opened fork projection checks ancestry and the shared census time",
             "&& inherited != Some(Version(position))", "&& position > fork.at"),
            ("the opened fork projection checks ancestry and the shared census time",
             "meta.census_fold().time() == image.time", "true"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for original in ("                let shared = match head.image {",
                         "                let fork = ForkRoot {\n                    parent: Uuid::from_bytes(head.parent),"):
            self.check_forbidden_replacements(
                shell, "a fork root decoder cannot compare the selected version with a root LSN", original,
                ('                if let Some(InheritedCut { position, .. }) = cut.exact() {\n'
                 '                    if position > head.at { return Err(malformed("outside the root")); }\n'
                 '                }\n' + original,),
            )

    def test_a_birth_tells_the_version_of_its_root_from_its_log_position(self):
        shell = "birth-root-coordinates"
        for law, original, mutant in (
            ("a fork's edge names the log position and the version of its root",
             "step::edge_matches((edge.through.0, edge.frontier.0), at.0, root.version.0)", "step::edge_matches((edge.through.0, edge.through.0), at.0, root.version.0)"),
            ("a version below the root of a fork is told by the version of that root",
             "self.birth_root_version().map(|root| root.0)", "self.birth_edge().map(|edge| edge.through.0)"),
            ("materialization closes a birth edge at the version of its root", "edge.frontier.0 <= at", "edge.through.0 <= at"),
            ("a settlement drops a birth edge at the version of its root", "edge.frontier.0)", "edge.through.0)"),
            ("the settling decision asks everything the live head can open", "&self.held().await?", "&[]"),
            ("everything a head can open includes its cold archive", "self.held_archive().collect()", "Vec::new()"),
            ("replay localizes a fork's pages once the version of its root is settled",
             "edge.frontier <= materialized.at", "edge.through.0 <= materialized.at.0"),
            ("a fork genesis stands right after the version its root covers",
             'edge.frontier.0, frame_version.0, meta.inherited_birth_version()', 'frame_version.0.saturating_sub(1), frame_version.0, meta.inherited_birth_version()'),
            ("an inherited birth stands at the version of its registered root",
             "TxId::from_version(publication.frontier)", "TxId::from_version(Version(pin.root_lsn.0))"),
            ("an inherited birth stands at the version of its registered root",
             "reincarnate(database_id(database), publication.frontier)?", "reincarnate(database_id(database), Version(pin.root_lsn.0))?"),
            ("a projected birth stands at the version its fork root names",
             "TxId::from_version(fork.frontier)", "TxId::from_version(Version(fork.at))"),
            ("a projected birth stands at the version its fork root names",
             "Basis::new(*owner.as_bytes(), fork.frontier.0)", "Basis::new(*owner.as_bytes(), fork.at)"),
            ("the line of a child follows both coordinates of its root",
             "aligned_at(Lsn(0), self.frontier)", "aligned_at(Lsn(0), Version(0))"),
            ("a birth is refused where its parent's root covers another version", "if fork.frontier != frontier {", "if false {"),
            ("the version line of a stored root is that of its publication, its birth or its fork",
             "Self::Fork(fork) => fork.line(),", "Self::Fork(_) => Ok(FrameCoordinates::default()),"),
            ("a fork translates the requested version on the line held under answer custody",
             "core.version_line()", "Ok(FrameCoordinates::default())"),
            ("the writer takes its version line from the committed prefix",
             "Ok(self.require_prefix()?.stream)", "Ok(FrameCoordinates::default())"),
            ("the observed version line uses the root store of the requested history",
             "history.map(StoredSealHistory::store)", "None"),
            ("a kept birth is verified at the birth position of the observed database",
             "packet.database() == DatabaseId::from(observed.db.0)", "true"),
            ("the observed line selects evidence from the kept birth and the same database's durable root",
             "observed_line_source(birth.is_some(),", "observed_line_source(false,"),
            ("the line selector distinguishes parked and ended heads with a root",
             "observed.is_parked()", "false"),
            ("a signed birth supplies the coordinates of its first frame",
             "packet.frames().first()", "packet.frames().last()"),
            ("the version line of an unborn fork is the line of its birth root",
             ".decode()?.version_line().map(Some)", ".decode().map(|_| Some(FrameCoordinates::default()))"),
            ("a birth resolves its root version from the log position and frontier",
             ".map(|edge| (edge.through.0, edge.frontier.0))", ".map(|edge| (edge.through.0, edge.through.0))"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            shell, "no birth takes the log position of its root for a version",
            "through: Lsn(fork.at), frontier: fork.frontier, evidence: fork.root",
            ("through: Lsn(fork.at), frontier: Version(fork.at), evidence: fork.root",),
        )

    def test_a_timed_fork_and_awake_restore_check_the_registered_root_version(self):
        for law, original, mutant in (
            ("timed fork and awake restore check the registered publication frontier",
             ".filter(|publish| step::retained_frontier(publish.covers_version(frontier), state.root_history.covers((publish.through.0, publish.root))));", ".filter(|publish| publish.through.0 >= frontier.0 && state.root_history.covers((publish.through.0, publish.root)));"),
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
             "EraseBy::Unknown => step::FoldedDeadline::Unknown,",
             "EraseBy::Unknown => step::FoldedDeadline::Passed,"),
            ("idle reclaim and sealed recovery service the folded notice",
             "self.finish_owed_erasure().await?;\n                self.database.forks().settle_fork_caps().await?;",
             "self.database.forks().settle_fork_caps().await?;"),
            ("idle reclaim and sealed recovery service the folded notice",
             "if unmarked.is_none() && self.database.unmasked_erase().is_none() { return Ok(()); }", "if unmarked.is_none() { return Ok(()); }"),
            ("idle reclaim and sealed recovery service the folded notice",
             "epoch, wakes: true }, position).await.map(drop)", "epoch, wakes: false }, position).await.map(drop)"),
            ("recovery finishes any owed erase entry and refreshes ledgers before opening",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;\n                }\n                self.refresh_ledgers_now().await",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;"),
            ("each step of a mask publication does what its run asks (HG6: the settled subtree, the mark, and the removal of the Publishing instance)",
             "Ask::Close(fence) => done(ForkFence::close(&fence, self.database.store.as_ref()).await),", "Ask::Close(_) => Told::Done,"),
            ("each step of a mask publication does what its run asks (HG6: the settled subtree, the mark, and the removal of the Publishing instance)",
             "self.database.settle_subtree(issuer, &instance).await?;", ""),
            ("the mask publishes exactly the folded notice for this position",
             "owed.at().0 == position)\n            .ok_or_else(", "owed.at().0 <= position)\n            .ok_or_else("),
            ("the mask publishes exactly the folded notice for this position",
             "units: owed.units(), resolves: owed.resolves(),", "units: &[], resolves: owed.resolves(),"),
            ("the entry supplies its original page names for key publication",
             "same_resolutions(&each_once(issued.resolves), &written.resolves)", "true"),
            ("the entry supplies its original page names for key publication",
             "!limits::same_continuation(issued.rows_owed, written.rows_owed, issued.part_of.map(part), written.part_of.map(part))", "false"),
            ("the entry supplies its original page names for key publication",
             "units.publish_erase_closure(keys).await?;", "units.publish_erase_closure(Vec::new()).await?;"),
            ("the entry supplies its original page names for key publication",
             "!crate::operations::same(issued.time, issued.ordinals, written.t_e, &written.erase_ordinals)", "false"),
            ("the entry supplies its original page names for key publication",
             "closes_the_record(&each_once(issued.units), &written.units)", "true"),
            ("the mask publishes exactly the folded notice for this position",
             "versions: owed.versions(), places: owed.places() },\n        };", "versions: &[], places: owed.places() },\n        };"),
            ("the entry supplies its original page names for key publication",
             "standing.entry(table.clone()).or_default();", "standing.entry(written.tables[0].0.clone()).or_default();"),
            ("the entry supplies its original page names for key publication",
             "if !closes_the_record(&table_digests(&rows_by_table(issued.rows)), &table_digests(&standing)) {", "if false {"),
            ("the entry supplies its original page names for key publication",
             "places.extend(read.places);", ""),
            ("a new or recovered ledger entry publishes keys before raising and reading its mark",
             "publish_entry_keys(&self.units, &self.domain, self.database, position, issued).await?;", ""),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if seat.authority() != epoch { return Err(rtdb_log::errors::no_writer()); }", ""),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "seat.require_current().await.map_err(rtdb_log::StorageRefusal::anomaly)?;\n        let silent", "let silent"),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "}.record(store).await?;", "};"),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if new { options.incidents.record(", "{ options.incidents.record("),
            ("a lost mark goes back only from the owner of the head, after its incident and with the owed erase",
             "if new { self.tell_silent_ledger(erase).await; }", ""),
            ("an erase commits only once the one before it was told",
             "if let Err(error) = self.erasure().require_predecessor_told().await {", "if false {"),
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
        self.check_rejected_replacements("placed-erase-receipt", law, "let erase_by = entry.erase_by;\n        let target", (
            "let erase_by = rtdb_domain::erasure_time::legal_erase_by(entry.t_e).unwrap_or(entry.erase_by);\n        let target",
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
            "ok_or_else(||\n            Anomaly::from_code(crate::errors::UNKNOWN_ERASURE,",
            ("ok_or_else(||\n            Anomaly::from_code(crate::errors::NO_SUCH_DB,",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", "hosted erase status reads its erase site's masking marks",
            "ErasureRecords::new(&site.store, &site.domain, site.database, site.masking_marks())",
            ("ErasureRecords::new(&site.store, &site.domain, site.database, None)",),
        )
        self.check_forbidden_replacements(
            "placed-erase-receipt", "the erase status never recomputes the legal deadline",
            "let erased = TimedCut { basis: erased, system_time: entry.t_e };",
            ("let erased = TimedCut { basis: erased, system_time: entry.t_e }; let _ = rtdb_domain::erasure_time::legal_erase_by(observed);",),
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
             "match limits::status_read(self.read(issuer).await?.erase, position) {", ("match limits::status_read(self.leased(issuer).await?.erase, position) {", "match limits::status_read(Some(position), position) {",)),
            ("erase status opens only entries covered by the live mark",
             "StatusRead::Newest => entry(store, &self.domain, issuer, position).await.map(Some),", ("StatusRead::Newest => written_entry(store, &self.domain, issuer, position).await,",)),
            ("a later erase counts toward a receipt only once its entry is committed (SHARD-v2 R53)",
             "let Some(committed) = self.committed(later).await? else { continue };",
             ("let Some(committed) = self.committed(position).await? else { continue };",)),
            ("a later erase counts toward a receipt only once its entry is committed (SHARD-v2 R53)",
             "let mut read = self.later_jobs(position, &units).await?;",
             ("let mut read = self.later_jobs(position, &BTreeSet::new()).await?;",)),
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
            ("Err(error) if sealing.holds_another_unit(&key, &error).await? => return Ok(false),", "Err(Error::CorruptUnit { .. }) => return Ok(false),"),
            ("while !store_set(sealing, domain, issuer, position, set, pages).await? {", "if !store_set(sealing, domain, issuer, position, set, pages).await? {"),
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
        adopt = ("        Ok(()) | Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(()),\n"
                 "        Err(error) => Err(error.into()),\n    }\n}\n\n/// The entry an erase owes, as the committed record")
        self.check_rejected_replacements("placed-erase-receipt", law, adopt, (
            adopt.replace("Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(())", "Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(())"),
            adopt.replace("Ok(()) | Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(()),\n", ""),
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
             "            Ok(()) | Err(rtdb_unit_contract::error::Error::ConflictingObject(_)) => Ok(()),\n"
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
             " || rtdb_storage_encoding::position::TxId::from_version(Version(end)).is_none()", ""),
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
            ("recovery keeps the fresh tip against the acknowledged end and the furthest landed claim (Verus Tip::recovers)",
             ".recovers(acknowledged.0, landed.map(|last| last.0))", ".recovers(acknowledged.0, None)"),
            ("recovery keeps the fresh tip against the acknowledged end and the furthest landed claim (Verus Tip::recovers)",
             ".recovers(acknowledged.0, landed.map(|last| last.0))", ".recovers(tip.0, landed.map(|last| last.0))"),
            ("recovery keeps the fresh tip against the acknowledged end and the furthest landed claim (Verus Tip::recovers)",
             "return Err(self.database.fail_regressed(lost));", "return Err(lost);"),
            ("recovery withdraws before serving a replayed prefix the writer may not serve (Verus Kept::serving)",
             "let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {\n            self.withdraw_writer();\n",
             "let Some(serving) = state.replayed().and_then(|replayed| kept.serving(replayed)) else {\n"),
            ("a replay resumes the sequencer above the decided versions and the next log position above both",
             "writer.next = next_lsn;\n        self.database.seat.phase.serve(serving)",
             "writer.next = next_lsn;\n        Ok(())"),
            ("a replay resumes the sequencer above the decided versions and the next log position above both",
             "resume_position(stream, head, Version(pipeline.decided_through()))?", "resume_position(stream, head, Version(0))?"),
            ("a replay resumes the sequencer above the decided versions and the next log position above both",
             "writer.acknowledged = head;", ""),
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
             'stream.check_aligned(self.next, position)?;\n'
             '        self.next.next().ok_or_else(rtdb_log::errors::exhausted)',
             'stream.check_aligned(self.next, position)?;\n        self.acknowledged.next().ok_or_else(rtdb_log::errors::exhausted)'),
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
            ("a group commits its charge with its cursor and observes only an admitted send",
             "self.budget = budget;", ""),
            ("a group commits its charge with its cursor and observes only an admitted send",
             "frames.iter().map(|frame| frame.charge), append", "frames.iter().map(|_| 0), append"),
            ("sealed chunks carry each write with its stored charge and identity in submission order",
             "Frame::new(frame.write, frame.charge, frame.digest)", "Frame::new(frame.write, 0, frame.digest)"),
            ("sealed chunks carry each write with its stored charge and identity in submission order",
             "SentRecord { at, digest: frame.digest, frame: frame.frame }", "SentRecord { at, digest: [0; 32], frame: frame.frame }"),
            ("the staged transaction binds its scoped waiter before application",
             "source: tx.receipt(),", "source: &Receipt { replayed: false, ..tx.receipt().clone() },"),
            ("the ordering authority names the queue's receipt namespace",
             "self.transaction().authority().map(|authority| authority.receipt_namespace)", "None"),
            ("the ordering authority names the queue's receipt namespace",
             "namespace: self.origin.receipt_namespace(),", "namespace: None,"),
            ("the staged transaction binds its scoped waiter before application",
             "namespace: tx.receipt_namespace(),", "namespace,"),
            ("the staged transaction binds its scoped waiter before application",
             "body: tx.recorded_request(),", "body: None,"),
            ("the staged transaction binds its scoped waiter before application",
             "body: || tx.recorded_form(request),", "body: || tx.recorded_request().cloned(),"),
            ("the staged transaction binds its scoped waiter before application",
             "&waiter.request, waiter.origin.receipt_namespace()", "&waiter.request, None"),
            ("the staged transaction binds its scoped waiter before application",
             "Ok(published) => Ok((waiters, published))", "Ok(published) => Ok((Vec::new(), published))"),
            ("the logged handoff returns every waiter unless the acknowledged interval matches",
             "accepted.confirms(writer_epoch, through, waiters.len())", "true"),
            ("the waiter count is checked against the issued epoch and exact end",
             "self.batch.confirms(self.batch.settled().epoch(), through, count)", "self.batch.confirms(self.batch.settled().epoch(), through, 1)"),
            ("the waiter count is checked against the issued epoch and exact end",
             "writer.epoch.0, self.tenure.epoch.0,", "writer.epoch.0, writer.epoch.0,"),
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
             "let versions = SeekVersions::decided_on(table, reader.cut.system_time);",
             "let versions = SeekVersions::VisibleWithin(rtdb_read::filter::ValidSelect::At(reader.cut.system_time.0));"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_an_unwritten_fork_checks_the_named_parent_publication(self):
        for original, mutant in (
            ("if seat_step::at_opening_root(lease.through.0, opened.0) {", "if false {"),
            ("self.check_root_basis(cold, &root.basis).await?;", "self.check_root_basis(cold, &root.basis).await.ok();"),
            ("if parent.database != fork.parent { return refused(OTHER); }", ""),
            ("RootNamed::Object(parent.digest)", "RootNamed::Object(fork.root)"),
            ("root.root_publish.frontier.0, fork.frontier.0, root.root_publish.root == fork.root",
             "root.root_publish.frontier.0, fork.frontier.0, true"),
        ):
            self.check_rejected_replacements(
                "group-commit", "a birth's basis is checked at every open until its first record lands", original, (mutant,))

    def test_a_writer_that_waits_for_room_hears_the_command_that_ends_it(self):
        waits = "a wait for room ends when the writer is asked to leave, and an append that finds room goes on"
        asks = "every command that ends the writer asks it to leave before it is sent"
        overdue = "a writer is overdue to leave only once a command that ends it stood for the whole landing wait"
        for law, original, mutant in (
            (waits, "() = leave.overdue(clock) => {\n                    seat.close();", "() = leave.overdue(clock) => {"),
            (waits, "biased;\n                landing = flight.landed() => landing,", "landing = flight.landed() => landing,"),
            (overdue, "clock.now().saturating_add(LANDING_WAIT)", "clock.now()"),
            (overdue, "stays = asks.wait_for(|asks| *asks == 0) => stays.is_err(),", ""),
            (asks, "Control::Shutdown(self.leave.ask(), reply)", "Control::Shutdown(LeaveAsks::default().ask(), reply)"),
            (asks, "Control::End(self.leave.ask(), reply)", "Control::End(LeaveAsks::default().ask(), reply)"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))
        for original, mutant in (
            ("let mut batch = self.prepare(writes).await?;", "{ self.db_log.ready().await; Ok(()) }"),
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
            ("a send refused behind others claims nothing and is sent again first, in position order",
             "stage.on_send_refused(waiters, *batch, error, !flight.is_empty(), &mut unclaimed);",
             "stage.on_send_refused(waiters, *batch, error, false, &mut unclaimed);"),
            ("nothing is sent past the depth of the pipeline or the append window",
             "while stage.can_dispatch(flight.len(), pipeline_depth) &&", "while stage.can_dispatch(0, pipeline_depth) &&"),
            ("nothing is sent past the depth of the pipeline or the append window",
             "APPEND_WINDOW.has_room(flight.len(), flight_bytes(&flight))", "true"),
            ("nothing is sent past the depth of the pipeline or the append window",
             "APPEND_WINDOW.has_room(flight.len(), flight_bytes(&flight))", "APPEND_WINDOW.has_room(flight.len(), 0)"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "for (waiters, failed) in failures.into_iter().rev() {", "for (waiters, failed) in failures {"),
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             "LoggedGroup::confirm(writer_epoch, accepted, waiters, through)", "LoggedGroup::confirm(writer_epoch, other, waiters, through)"),
            ("a send refused behind others claims nothing and is sent again first, in position order",
             "time.settled(sent_at, landed_at);\n        stage.on_landing(flight.len());",
             "time.settled(sent_at, landed_at);\n        stage.on_landing(0);"),
            ("a group commits its charge with its cursor and observes only an admitted send",
             "Self::finish_ticket(ticket, &sent);", ""),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "AppendFailed::Unknown(_) => Ended::MayHold,", "AppendFailed::Unknown(_) => Ended::Absent,"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "retry_step(&ends, rolled, *resent, stage.is_stopped())", "retry_step(&ends, true, *resent, stage.is_stopped())"),
            ("a write behind an unknown failure is answered unknown, never withdrawn",
             "OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),",
             "OutcomeEffect::MayHaveApplied => withdrawn(),"),
            ("a write behind an unknown failure is answered unknown, never withdrawn",
             "OutcomeEffect::MayHaveApplied => interrupted(failed.into_error().into_anomaly()),",
             "OutcomeEffect::MayHaveApplied => failed.into_error().into_anomaly(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_group_admission_and_ticket_follow_the_send(self):
        law = "a group commits its charge with its cursor and observes only an admitted send"
        for original, replacement in (
            ("if send_step::needs_reseal(batch.generation.epoch().0, generation.epoch().0, batch.generation.bytes() == generation.bytes()) {", "if false {"),
            ("Box::pin(self.seal_again(batch, generation)).await", "Ok(batch)"),
            ("let sent = match self.seat.admits().await {", "let sent = match Ok(()) {"),
            ("TicketAction::Publish(held) => drop(held)", "TicketAction::Publish(held) => held.unsent()"),
            ("TicketAction::Cancel(held) => held.unsent()", "TicketAction::Cancel(held) => drop(held)"),
            ("seat.close();", ""),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_log_seat_starts_work_in_order_and_keeps_unanswered_claims(self):
        law = "the seat polls each append before returning and treats a lost answer as unknown"
        for original, replacement in (
            ("step::received(self.0.await, Landing::Unknown)", "step::received(self.0.await, Landing::Rolled)"),
            ("step::closed_after_send(held.closed, self.observed)", "held.closed"),
            ("held.sending += 1;", ""),
            ("Sending { seat: Arc::clone(self), observed: false }", "Sending { seat: Arc::clone(self), observed: true }"),
            ("sending.seat.writer.append_on(generation, batch)", "sending.seat.writer.append(batch)"),
            ("sending.observed = true;", ""),
            ("drop(tell.send(landing));", "drop(tell);"),
            ("(&mut work).now_or_never().is_none()", "true"),
            ("drop(rtdb_effects::task::spawn(work));", "drop(work);"),
            ("held.unsettled.insert(place, claim);", ""),
            ("append.cursor().through().0)));", "0)));"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_only_the_admitted_append_can_acknowledge_the_prepared_interval(self):
        law = "the sending seat admits the verified head before acknowledgement"
        for original, replacement in (
            ("seat.admits_answer(&verified).await", "true"),
            ("let head = verified.cursor().through();", "let head = cut.through;"),
            ("cut, head, frames, tail, &records,", "cut, head, frames, tail, &[],"),
            ("|record| (record.at, record.digest)", "|record| (record.at, [0; 32])"),
            ("seat.witnessed.committed(packet.first(), packet.last());", ""),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_group_time_is_ordered_after_intake_and_scoped_to_the_live_epoch(self):
        law = "a closed group shares only its own ordered keeper window under a live seat and the same writer epoch"
        for original, replacement in (
            ("clock: GroupClock::default(),", "clock: self.previous_clock,"),
            ("&mut pass.clock, pass.features, family_mask_read,", "&mut GroupClock::default(), pass.features, family_mask_read,"),
            ("self.database, first.request, basis.writer_epoch.epoch,", "self.database, first.request, WriterEpoch(0),"),
            ("database.require_live_seat()?;\n        if !member_step::reusable_epoch", "if !member_step::reusable_epoch"),
            ("sample.as_ref().map(|time| time.epoch.0)", "Some(epoch.0)"),
            ("database.write_view().write_witness(request).await?.ok_or_else(no_writer)?", "prepared.window"),
            ("database.census_moment_at(window.upper())?", "database.census_moment_at(window.lower().timestamp())?"),
            ("if database.authority()?.epoch != epoch { return Err(no_writer()); }", ""),
            ("database.require_live_seat()?;\n        *sample = Some", "*sample = Some"),
            ("GroupTime::acquire(&mut self.time, database, request, epoch)", "GroupTime::acquire(&mut None, database, request, epoch)"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (replacement,))

    def test_side_refresh_preserves_keys_witnesses_and_priority(self):
        cohort = "a single refresh round keeps each repair with its request and uses the sampled authority"
        keys = "same-key retries wait for their leader and a pinned tail closes bypass"
        drain = "a hard barrier closes intake while resident refreshes drain before burst exit"
        priority = "ready refreshes outrank channel intake and only batchable writes can pass"
        for law, original, replacement in (
            (cohort, "self.pending.push((work, repair));", "self.pending.push((work, None));"),
            (cohort, "work.refresh(snapshot, epoch, partial, features, buffers, memory)", "work.refresh(snapshot, None, partial, features, buffers, memory)"),
            (cohort, '!intake_step::start_refresh(self.active.is_some(), !self.pending.is_empty())', '!intake_step::start_refresh(false, !self.pending.is_empty())'),
            (cohort, "work.preparation = work.preparation.after_refresh(work.prefetched.is_some());", ""),
            (cohort, ".buffered(remaining).ready_chunks(remaining)", ".buffer_unordered(remaining).chunks(remaining)"),
            (keys, "side.blocked_keys.contains_key(&key)", "false"),
            (keys, "deferred.blocked_keys.contains(&key)", "false"),
            (keys, "deferred.blocked_keys.insert(work.key());", ""),
            (keys, "deferred.missed.push((work, repair));", "deferred.missed.push((work, None));"),
            (keys, "queued.extend(retries);", ""),
            (drain, '!staged.is_empty(), !side.is_empty()', '!staged.is_empty(), false'),
            (drain, 'barrier.is_some(), !side.held.is_empty()', 'barrier.is_some(), false'),
            (drain, ".full() && database.takes_group()", ".full()"),
            (drain, "time.stage(clock.now() - deciding, 0);", "time.stage(clock.now() - deciding, 1);"),
            (drain, "queued = side.ready(), if stage.allows_intake()", "queued = side.ready(), if limit > 0"),
            (priority, "let individual = work.request.publication_live_until().is_some();", "let individual = false;"),
            (priority, "barrier.is_some(), side.has_priority()", "barrier.is_some(), false"),
            (priority, "!job.batches.is_empty()", "false"),
            (priority, "work.preparation == Preparation::Pinned, individual, work.batchable()", "false, individual, work.batchable()"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_writer_preparation_reentry(self):
        for law, original, replacement in (
            ("caller and refresh use the same authority and read budget",
             "let durable = snapshot.receipt_reads(&self.request, authority, buffers, &mut admission).await?;",
             "let durable = snapshot.receipt_reads(&self.request, None, buffers, &mut admission).await?;"),
            ("caller and refresh use the same authority and read budget",
             "self.origin.visibility(), epoch, buffers, &mut admission, None).await?;",
             "None, epoch, buffers, &mut admission, None).await?;"),
            ("caller and refresh use the same authority and read budget",
             "self.origin.visibility(), epoch, buffers, &mut admission, repair).await?;",
             "self.origin.visibility(), None, buffers, &mut admission, repair).await?;"),
            ("caller and refresh use the same authority and read budget",
             "self.origin.visibility(), epoch, buffers, &mut admission, repair).await?;",
             "self.origin.visibility(), epoch, buffers, &mut Admission::read(memory)?, repair).await?;"),
            ("caller and refresh use the same authority and read budget",
             "let mut admission = Admission::read(memory)?;\n        let authority = self.origin.transaction().authority();", "let authority = None;"),
            ("refresh binds repair to the snapshot and validates the receipt key",
             "if p.mark == snapshot.mark", "if true"),
            ("refresh binds repair to the snapshot and validates the receipt key",
             "plan_step::reuse_receipt_read(set.cut() == snapshot.acknowledged_cut(), set.contains(&key))", "set.cut() == snapshot.acknowledged_cut()"),
            ("only the actor takes the next barrier and a blocking cut stops fresh intake",
             "self.upload.as_ref().map(|cut| cut.blocks_intake(cut.is_finished()))", "self.upload.as_ref().map(|_| false)"),
            ("the last retention search and completed cut phases stop fresh intake",
             "Self::Files { task, .. } => task.is_finished(),", "Self::Files { .. } => false,"),
            ("the last retention search and completed cut phases stop fresh intake",
             "Self::Checkpoint { task, .. } => task.is_finished(),",
             "Self::Checkpoint { .. } => false,"),
            ("the last retention search and completed cut phases stop fresh intake",
             "checkpoint_intake(attempt, ROOT_ATTEMPTS, step)", "checkpoint_intake(0, ROOT_ATTEMPTS, step)"),
            ("the last retention search and completed cut phases stop fresh intake",
             "CutWork::Retention(_) => CheckpointWork::Retention,", "CutWork::Retention(_) => CheckpointWork::Image,"),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "prepared.durable.cut() == durable.cut(),", "true,"),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "pass.miss(None);", "return;"),
            ("a stale receipt skips only its own order and a pinned member stops bypass",
             "if resolution_step::stop_at_pinned(pass.missed, input.preparation == Preparation::Pinned)", "if false"),
            ("a missing round yields its own read credit without staging a grant",
             "self.missed = true;", ""),
            ("a missing round yields its own read credit without staging a grant",
             "self.decisions.push(GroupDecision::Missed(repair));", "return;"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))

    def test_synchronous_reply_preserves_frame_and_retry_obligations(self):
        law = "only a reply without joined retries or a typed frame can settle synchronously"
        for original, mutant in (
            ("let owes_frame = matches!(origin, Origin::Typed { .. });", "let owes_frame = false;"),
            ("settle_parts_fast_path(retries.is_some(), owes_frame)", "settle_parts_fast_path(false, owes_frame)"),
            ("settle_parts_fast_path(retries.is_some(), owes_frame)", "settle_parts_fast_path(retries.is_some(), false)"),
            ("Self::answer_joined_retries(database, retries).await;", "drop(retries);"),
            ("origin.reply(database, answer).await;\n        })", "origin.reply_sync(database, answer);\n        })"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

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
             "let complete = reads.rebase(cut, fresh)?;", "let complete = reads;"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "round = ReadRound { reads, missing: more };", "round = ReadRound { reads, missing: BTreeSet::new() };"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "resolution_step::needs_read_task(!missing.is_empty(), answers.is_some())", "answers.is_some()"),
            ("the writer joins each owned read task and cancels it on drop",
             "AbortOnDropHandle::new(rtdb_effects::task::spawn(read)).await", "rtdb_effects::task::spawn(read).await"),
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
             "step::changes_everything(write.index_changes().len(), write.renews_tables())", "write.renews_tables()"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "for event in all.iter().filter(|event| event.iid == iid) {", "for event in all.iter() {"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "if !self.forward_key(&key, &mut events, staged, at, &mut charge)? {", "if false {"),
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
             "speculation_step::checked_rebound_step(checked, staging_room)", "speculation_step::checked_rebound_step(checked, u64::MAX)"),
            ("the installed candidate follows every decided position and fits the available staging room",
             "pair.0.write().retained_batch_bytes(), pair", "0, pair"),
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
             "let error = failed_behind(failed);\n        for work in later {", "\n        for work in later {"),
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
             "let decision_time = Timestamp(judge_step::judgment_time(validation, now.0, cut.system_time.0));", "let decision_time = now;"),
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
            (commit, 'pending.tip == cut.tip', 'true'),
            (commit, "Arc::ptr_eq(&pending.meta, &cut.meta)", "true"),
            (commit, "Arc::ptr_eq(state.transactions.head().catalog(), &catalog)", "true"),
            (commit, "self.database.erasure_reader.reading().is_some_and(|read| *read.mark() == erase)", "true"),
        ):
            self.check_rejected_replacements("shard-flush-erasure", law, original, (replacement,))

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
        coverage = "an unrooted mark clears only after every issuer with an open erase ledger settles its masking debt"
        for law, original, replacement in (
            (coverage, "issuer, rtdb_unit_contract::writer_kind::EndMark::Erases).await?",
             "issuer, rtdb_unit_contract::writer_kind::EndMark::Writers).await?"),
            (coverage, "issuer, rtdb_unit_contract::writer_kind::EndMark::Erases).await?",
             "issuer, rtdb_unit_contract::writer_kind::EndMark::Erases).await.unwrap_or(true)"),
            (coverage, "for issuer in chain {", "for issuer in chain.into_iter().take(1) {"),
            (coverage, "let ran = self.dispatch_erase_job(issuer, root, arming, job).await;", "let ran = Ok(());"),
            (coverage, "Job::RunHere => match self.run_here(issuer).await {", "Job::RunHere => match Ok(()) {"),
            (coverage, "settled &= cover_step::is_settled(job, ran.is_ok());",
             "settled = cover_step::is_settled(job, ran.is_ok());"),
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
             "newest > masked,", "newest >= masked,"),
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
            "if !admits_hold(after.0, backup_w41_step::held_time(time.map(|time| time.0)), floor.position, read_floor.0) {",
            ("if time.unwrap_or(Timestamp::MIN) < read_floor {",
             "if !admits_hold(after.0, read_floor.0, floor.position, read_floor.0) {",
             "if !admits_hold(after.0, backup_w41_step::held_time(time.map(|time| time.0)), 0, read_floor.0) {"))
        named = "A named pin checks its local floor before appending the hold"
        self.check_rejected_replacements(
            "writer-base-homes", named, "let time = self.standing_time(time, after).await?;", ("",))
        self.check_rejected_replacements(
            "writer-base-homes", named, "self.append_pin(writer_epoch, &meta, placed, requested, section)",
            ("self.append_pin(writer_epoch, &meta, placed, expires, section)",))
        self.check_rejected_replacements(
            "writer-base-homes", named,
            "if !admits_hold(cut, time.0, floor.position, range.from.0) { return Err(basis_retired()); }",
            ("", "if !admits_hold(cut, time.0, 0, range.from.0) { return Err(basis_retired()); }"))

    def test_home_page_needs_the_requested_scope_the_checked_search_and_the_verified_owner(self):
        scope = "Home admits one table and window with the supplied owner hint and bounds idle evidence by applied"
        exact = "the Exact search checks the retained packet first and asks the archive at the sampled tip on a miss"
        timed = "the timed Home search propagates archive failures and aligned frame refusals"
        owner = "Home returns only a verified page from a live version under the log verifier"
        for law, original, replacement in (
            (scope, "selection.windows.len(), selection.tables.len()", "selection.windows.len(), 1"),
            (scope, "single_log_scope_owner(window, hint)?", "single_log_scope_owner(window, None)?"),
            (scope, "step::applied_top(through.0, applied.0)", "through.0"),
            (exact, "self.source.kept.home(cut)", "self.source.kept.home(Version(0))"),
            (exact, "Some(found) => Some(found),", "Some(found) => None,"),
            (exact, "let end = self.log.tip(self.database()).await.map_err(StorageRefusal::anomaly)?;", "let end = Lsn(0);"),
            (exact, ".home(cut, end).await?", ".home(cut, end).await.ok().flatten()"),
            (exact, "let Some((at, packet)) = found else", "let Some((at, packet)) = found.filter(|(at, _)| at.0 != 1) else"),
            (exact, "Ok(aligned_frame(&packet, at)?.map(|(frame, _)| frame))\n", "Ok(aligned_frame(&packet, packet.last())?.map(|(frame, _)| frame))\n"),
            (timed, "self.newest_packet(next).await?", "self.newest_packet(next).await.ok().flatten()"),
            (timed, "aligned_header(&packet, at)? else", "aligned_header(&packet, at).ok().flatten() else"),
            (timed, "step::page_header(header.requires_extension(), header.is_genesis())", "step::page_header(false, header.is_genesis())"),
            (timed, "Pick::Take => return Ok(aligned_frame(&packet, at)?", "Pick::Take => return Ok(aligned_frame(&packet, at).ok().flatten()"),
            (owner, "home.check_not_undone(version.0)?;", ""),
            (owner, "Some(self.trust.as_ref())", "None"),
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
            (late, "judged.map(|lower| lower.as_micros())", "newest.map(|lower| lower.as_micros())"),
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
             "match judge(pin, self.pins.get(&name).copied(), refused, witnessed_lo.map(WitnessedLower::as_micros)) {",
             ("match judge(pin, self.pins.get(&name).copied(), refused, None) {",)),
            ("the next witness is the pending one, beside the folded one",
             "seat.witnessed.pending_lower()", ("None", "seat.witnessed.latest_safe_lower()")),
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
        // A late placement contributes"""
        self.check_rejected_replacements(
            shell, "a held feed pin is confirmed only by a writer that read the log", held,
            (held.replace("self.database.authority()?;", ""), held.replace("self.database.refresh().await?;", "")))

    def test_active_trim_defers_only_end_mismatch_and_still_needed_before_adopting_the_generation(self):
        deferred = "Err(MutationError::Refused(StorageRefusal::EndMismatch { .. } | StorageRefusal::StillNeeded { .. })) => return Ok(()),"
        for shell, law in (
            ("registered-retained-roots", "the writer gives up nothing past the end of its trim basis"),
            ("restore-chain", "a trim needs a complete archive through the published cut and a settled writer at the same root"),
            ("retained-trust-predecessor", "active trim rests on the evidence of the prepared root and on the root that the log holds"),
            ("suspension", "both active and parked trims honour suspension retention"),
        ):
            with self.subTest(shell=shell):
                self.check_rejected_replacements(shell, law, deferred, (
                    "Err(MutationError::Refused(StorageRefusal::StillNeeded { .. })) => return Ok(()),",
                    "Err(MutationError::Refused(_)) => return Ok(()),",
                    deferred.replace("return Ok(())", "{ if let Some(seat) = self.database.db_log.seat() { seat.adopt_generation(); } return Ok(()); }"),
                ))

    def test_parked_trim_defers_only_retained_unknown_and_unavailable(self):
        deferred = """Err(error) if drop_scope::defer_parked(
                error.code == crate::errors::PARK_TAIL_RETAINED,
                error.code == rtdb_log::errors::LOG_UNKNOWN,
                error.code == rtdb_log::errors::LOG_UNAVAILABLE,
            ) => Ok(()),"""
        for shell, law in (
            ("registered-retained-roots", "the writer gives up nothing past the end of its trim basis"),
            ("retained-trust-predecessor", "a writer resumes retirement owed below the installed parked root"),
            ("suspension", "both active and parked trims honour suspension retention"),
        ):
            with self.subTest(shell=shell):
                self.check_rejected_replacements(shell, law, deferred, (
                    "",
                    "Err(_) => Ok(()),",
                    deferred.replace("error.code == crate::errors::PARK_TAIL_RETAINED", "false"),
                    deferred.replace("error.code == rtdb_log::errors::LOG_UNKNOWN", "false"),
                    deferred.replace("error.code == rtdb_log::errors::LOG_UNAVAILABLE", "false"),
                    deferred.replace("=> Ok(()),", "|| error.code == crate::errors::ROOT_DAMAGED => Ok(()),"),
                ))
                self.check_rejected_replacements(
                    shell, "only retained, unknown or unavailable logs defer parked retirement",
                    "    retained || unknown || unavailable\n}",
                    ("    true\n}", "    retained || unknown\n}", "    retained && unknown || unavailable\n}"),
                )
                self.check_rejected_replacements(shell, law, deferred + "\n            Err(error) => Err(error),",
                                                 (deferred + "\n            Err(_) => Ok(()),",))

    def test_deferred_trim_leaves_the_retirement_owed(self):
        deferred = "Err(MutationError::Refused(StorageRefusal::StillNeeded { .. } | StorageRefusal::EndMismatch { .. })) => return Ok(row),"
        for shell, law in (
            ("shard-disposal", "a trim is confirmed only by the root of the backend at the cursor and digest it asked for"),
            ("suspension", "a log counts as trimmed only once Logkeeper answers the root of this trim"),
        ):
            with self.subTest(shell=shell):
                self.check_rejected_replacements(shell, law, deferred, (
                    "Err(MutationError::Refused(StorageRefusal::StillNeeded { .. })) => return Ok(row),",
                    "Err(MutationError::Refused(_)) => return Ok(row),",
                    deferred.replace("return Ok(row)", "return self.edit_log_retirement(cursor.database().uuid(), "
                                     "|row| { row.confirmed = cursor.through().0; Ok(()) }).await"),
                ))

    def test_every_shard_give_up_is_stored_before_logkeeper_destroys_anything(self):
        shell = "shard-disposal"
        self.check_rejected_replacements(
            shell, "the cell disposes of an ended shard database as of any ended database, and reports Gone only for a gone one (SHARD-v2 R1)",
            "DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Pending,",
            ("DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Gone,",))
        live = "a live log is given up only on the archive's account, with its due stored before anything goes and again after the row (SHARD-v2 R1)"
        stored = 'a trim is stored as an intent that the archive accounts for before Logkeeper destroys anything (SHARD-v2 R1)'
        ended = 'an ended log is given up on its row before the backend retires it, and is gone only once the backend has'
        for law, original, replacement in (
            (live, 'self.arm_collection(options.database).await?;\n        records.request_trim(', 'records.request_trim('),
            (live, 'self.arm_collection(options.database).await?;\n        records.retire_through(', "records.retire_through("),
            (live, 'records.request_trim(basis, &accounted).await?;', ""),
            (live, 'AccountedHistory::read(store, &options.domain, options.database, through)', 'AccountedHistory::read(store, &options.domain, options.database, Lsn(0))'),
            ('a park gives its history up only through the trim that arms the collection of what is owed',
             'self.trim_history(log, &basis).await.map(drop)', 'log.admin().trim(basis.cursor(), basis.digest()).await.map(drop).map_err(|error| error.anomaly())'),
            (stored, 'if !accounted.covers(database, through) { return Err(malformed_retirement()); }', ''),
            (stored, 'row.request(through.0); Ok(())', 'Ok(())'),
            (stored, 'let row = self.request_trim(basis, accounted).await?;', 'let row = self.log_retirement(cursor.database().uuid()).await?;'),
            ('a trim is confirmed only by the root of the backend at the cursor and digest it asked for', 'step::trim_receipt_step(installed.cursor() == cursor,', 'step::trim_receipt_step(true,'),
            (ended, 'let row = self.edit_log_retirement(database, |row| row.end_at(end)).await?;', 'let row = self.log_retirement(database).await?;'),
            (ended, 'row.ending.as_mut().filter(|e| e.end == end)', 'row.ending.as_mut()'),
            (ended, 'log.admin().retire_log(DatabaseId::from(database)).await.map_err(MutationError::anomaly)?;', 'log.admin().retire_log(DatabaseId::from(database)).await.ok();'),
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
        self.check_rejected_replacements(
            shell, "a Stage of a part its owner already holds, by publication key and part name, appends nothing: a retry after home lost its queue lands one part (SHARD-v2 R37)",
            "if let Some(previous) = previous.filter(|part| part.commits(body.bytes())) {", ("if let Some(previous) = previous {",))

    def test_home_stage_lease_admits_renews_and_lapses_at_ordered_time(self):
        shell = "stage-leases"
        laws = [law for check in json.loads((RULES / f"{shell}.json").read_text())["checks"] for law in check.get("require", {})]
        for prefix, original, mutants in (
            ("a stage lease is admitted at the writer", "may_lease(rtdb_domain::lapse::before(until, rtdb_domain::lapse::WitnessedUpper::from_widened(witnessed.upper())), until.0, witnessed.lower().timestamp().0)",
             ("may_lease(true, until.0, witnessed.lower().timestamp().0)",
              "may_lease(rtdb_domain::lapse::before(until, rtdb_domain::lapse::WitnessedUpper::from_widened(witnessed.upper())), until.0, 0)")),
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
            ("a staged part is discarded only", "is_over(until.map(|until| until.0), witnessed.lower().timestamp().0)",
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
             "let (principal, lapse, footprint) = read_stock(body)?;", ("let (principal, lapse, footprint) = ([0; 32], 0, Vec::new());",)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             "let (principal, lapse, footprint) = read_stock(turn)?;", ("let (principal, lapse, footprint) = ([0; 32], 0, Vec::new());",)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(Some(lease))', ('Some(lease)',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'take_fixed(body, 0x0a)?', ('take_bytes(body, 0x0a)?',)),
            ('both durable grant events strictly decode the holder, lapse and footprint',
             'take_fixed(rest, 0x1a)?', ('take_bytes(rest, 0x1a)?',)),
            ('writing and replay require the same positive turn fields',
             "positive_turn_field(Some(sequence))", ("Some(sequence)",)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(Some(record.sequence))', ('Some(record.sequence)',)),
            ('writing and replay require the same positive turn fields',
             'positive_turn_field(Some(*lease_micros))', ('Some(*lease_micros)',)),
            ('the checkpoint preserves the exact footprint of each live dedicated grant',
             'footprint: Some(turn.footprint.clone()),', ('footprint: Some(Vec::new()),',)),
            ('dedicated turn edits have their own continuing section and retain transaction co-ordering (P11)',
             'rtdb_storage_encoding::schema::Framed::encode(edit)?', ('rtdb_storage_encoding::schema::Framed::encode(record)?',)),
            ('dedicated turn edits have their own continuing section and retain transaction co-ordering (P11)',
             'matches!(edit.event, ReservationEvent::Ended)', ('true', 'false')),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_reservations_are_ordered_by_homes_one_sequence_and_an_uncleared_domain_is_refused_before_a_hold(self):
        shell = "reservation-order"
        for law, original, mutants in (
            ("the database adapter passes the turn to the writer",
             "AdapterSubmitOptions::default(), Default::default()).await",
             ("AdapterSubmitOptions::default(), Default::default(), None).await",)),
            ("the database adapter passes the turn to the writer",
             "self.writes.adapter_submit_with_premises(epoch, principal, submit, grant, visibility, turn, work, options, expected_incarnation).await?",
             ("self.writes.adapter_submit_with_premises(epoch, principal, submit, grant, visibility, Default::default(), work, options, expected_incarnation).await?",
              "self.writes.adapter_submit_with_premises(epoch, principal, submit, grant, visibility, turn, work, options, None).await?",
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
             'let now = self.reservation_now();\n        let turns', ('let now = deadline;\n        let turns',)),
            ("an N = 1 reservation is judged on the authority's own clock, never a request's (SHARD-v2 R40)",
             'let started = self.refresh_turn_time().await?;\n        let now', ('let started = deadline;\n        let now',)),
            ("The reservation clock applies the keeper lower bound",
             'self.reservation_floor.fetch_max(sample.lower().bound_us(), ', ('self.reservation_floor.fetch_max(sample.upper().bound_us(), ', 'self.reservation_floor.swap(sample.lower().bound_us(), ')),
            ("an N = 1 check judges the attempt on the authority's own clock after ending the lapsed turns (SHARD-v2 R40)",
             "let mut book = rtdb_tx::reservation::reopen_local_book(head.meta.reservation_register(), now, incarnation)?;",
             ("let mut book = rtdb_tx::reservation::reopen_local_book(head.meta.reservation_register(), Timestamp::MIN, incarnation)?;",)),
            ("a requester's deadline is the book's, which only shortens the turn (SHARD-v2 R40)",
             'book.reserve(basis.database_id(), incarnation, conflict, started.max(now), deadline, limits)',
             ('book.reserve(basis.database_id(), incarnation, conflict, deadline, deadline, limits)',)),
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
             "pin.after, after.0, pin.at, pin.cursor_started.is_some(),",
             ("pin.after, after.0, pin.after, pin.cursor_started.is_some(),", "pin.after, after.0, pin.at, true,")),
            ("inside its notice a repeat enrollment is a fresh hold, never the old grant",
             "rtdb_domain::lapse::before(window.warn_at, witnessed_upper),\n        )?);", ("true,\n        )?);",)),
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
            ("today's attempts to cut a root", "pub const ROOT_ATTEMPTS: usize = 4;", "pub const ROOT_ATTEMPTS: usize = 1;"),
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

    def test_puncture_follows_the_released_position_and_checked_frame(self):
        bounds = "release covers only positive positions through the same database's root"
        release = "the release carries the position checked against the installed cursor"
        stored = "the codec checks the frame at the released position before passing its opening and ciphertext to puncture"
        for law, original, replacement in (
            (bounds, "at != 0 && at <= through", "at <= through"),
            (bounds, "at != 0 && at <= through", "at != 0"),
            (bounds, "same_database && released(at, through)", "released(at, through)"),
            ("an absent or different frame version fails placement",
             "Some(at) => at == logged, None => false", "Some(at) => at == logged, None => true"),
            (release, "cursor.database() == database", "true"),
            (release, ".then_some(Self(at))", ".then_some(Self(cursor.through()))"),
            (stored, "frame.cut.database == self.database_id()", "true"),
            (stored, "self.stored(released.at(), frame)?", "self.stored(Lsn(1), frame)?"),
            (stored, "codec_step::placed_at(derived, frame.cut.version.0)", "derived.is_some()"),
            ("puncture names the header's address at the frame's log position",
             "let at = released.at();", "let at = Lsn(1);"),
        ):
            self.check_rejected_replacements("frame-address", law, original, (replacement,))

    def test_sealing_refuses_malformed_headers_and_puncture_uses_the_released_address(self):
        for law, original, replacement in (
            ("a malformed sealed header raises the plaintext commitment anomaly",
             'rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The sealed header',
             'rtdb_log::errors::LOG_CORRUPTED, "The sealed header'),
            ("the writer binds public frame metadata to the payload digest and leaf",
             ".ok_or_else(malformed)?;", '.expect("unchecked header");'),
            ("puncture names the unit at the frame's address",
             "self.keys.puncture(address, sealed).await", "self.keys.puncture(FrameAddress::birth(at), sealed).await"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_a_frame_payload_opens_only_at_its_version_line_address(self):
        shell = "frame-address"
        for law, original, replacement in (
            ("a header takes the address of its authenticated coordinates",
             "Self::Local(header) => Ok(header.coordinates()),", "Self::Local(_) => Ok(FrameCoordinates::default()),"),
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

    def test_captured_frame_origin(self):
        ordinary = "framing checks the mint origin in the exact database and aligned version"
        decided = "decided framing checks the mint origin in the exact database and aligned version"
        for law, original, replacement in (
            (ordinary, "coordinates: stream.require_aligned()?", "coordinates: stream"),
            (ordinary, "Basis::new(codec.database().into_bytes(), coordinates.version(at)?.0)", "Basis::new(codec.database().into_bytes(), at.0)"),
            (ordinary, "if receipt.basis != frame_basis", "if false"),
            (decided, "frame.database().into_bytes()", "[0; 16]"),
            (decided, "frame.coordinates().version(frame.at())?.0", "frame.at().0"),
        ):
            self.check_rejected_replacements("dated-unit-frame", law, original, (replacement,))
        self.check_rejected_replacements(
            "frame-address", "a genesis frame is sealed under home's aligned coordinates",
            "slot.coordinates.require_aligned()?", ("slot.coordinates",))
        self.check_rejected_replacements(
            "frame-address", "a genesis frame is sealed under home's aligned coordinates",
            "codec.seal(slot, entry.epoch, &sections.encode()?, false, HeaderInput::Genesis { birth })",
            ("codec.seal(slot, entry.epoch, &[], false, HeaderInput::Genesis { birth })",))

    def test_a_staged_fork_filter_is_named_on_the_line_of_its_root(self):
        self.check_rejected_replacements(
            "frame-address", "the birth record of a fork is sealed on the line of its root",
            "self.line()?.address(Lsn(1))",
            ("Ok(rtdb_frame_evidence::frame_header::FrameAddress::birth(Lsn(1)))",),
        )

    def test_parent_and_shared_birth_images_have_no_staged_selection(self):
        for law, original, mutants in (
            ("the fork line starts at zero over its inherited frontier",
             "aligned_at(Lsn(0), self.frontier)", ("aligned_at(Lsn(0), Version(self.at))",)),
            ("fork images accept only the complete parent or shared catalog and no trailing selection",
             "stored::BirthImage::Parent if bytes.is_empty()", ("stored::BirthImage::Parent",)),
            ("fork images accept only the complete parent or shared catalog and no trailing selection",
             "stored::BirthImage::Shared { owner, digest, time } if bytes.is_empty()", ("stored::BirthImage::Shared { owner, digest, time }",)),
            ("fork images accept only the complete parent or shared catalog and no trailing selection",
             "fork.check_catalog()?;\n                Ok(Self::Fork(fork))", ("Ok(Self::Fork(fork))",)),
            ("the fork basis checks both the parent log and its position",
             "fork.at, parent.database.as_u128(), parent.through.0", ("fork.at, parent.database.as_u128(), fork.at",)),
        ):
            self.check_rejected_replacements("frame-address", law, original, mutants)
        self.check_forbidden_replacements(
            "frame-address", "the retired staged selection is reachable from a fork root",
            "pub struct ForkRoot {", ("pub struct ForkRoot {\n    pub sealed_filter: Bytes,",),
        )

    def test_only_a_fork_at_a_point_is_sealed_above_its_log_position(self):
        shell = "frame-address"
        law = "every genesis is sealed at offset 0, but a fork's on a line above what the child inherits, and an import's at the point it names"
        for original, replacement in (
            ("|| !at_birth {", "|| (!at_birth && birth.forked().is_none()) {"),
            ("None => coordinates.version(lsn)?.0 == lsn.0,", "None => coordinates.version(lsn)?.0 >= lsn.0,"),
            ("fork.open_import(lsn.0, coordinates.place()).is_some() ||", "true ||"),
            # A line that starts elsewhere than right above the version of the root.
            ("fork.opens_line(lsn.0, coordinates.place())", "true"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_fork_child_of_shards_caps_at_its_root_frontier_and_starts_its_line_above_it(self):
        """SHARD-v2 R60 P1 §4: a composed fork child's cap judges inherited files on the version line, and its own line starts above."""
        line = "a fork child's own line starts above the version of its root and its highest birth cap, never inside what its cap judges (SHARD-v2 R60 P1 §4)"
        replay = "a fork child's replay fixes its line at the start of its own log from the cut that its birth took (SHARD-v2 R60 P1 §4)"
        for law, original, replacement in (
            (line, "line_start(first.0, capped.map(|cap| cap.0))", "line_start(first.0, None)"),
            (replay, "head.meta.fork_line_start(rtdb_storage_encoding::coord::Lsn(floor.0))?",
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
            "        self.database.settle_subtree(issuer, &instance).await?;\n        Ok(fence)", ("        Ok(fence)",),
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
             "let outcome = submit(writer, submitting, key, request, clocks, cancellation).await;",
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
        check = "Guard::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time, visibility, written),"
        self.check_rejected_replacements(
            "funded-clock-range", "the placed writer validates a session read at its exact claim",
            check, ("Guard::Unchanged(_) => Ok(true),",),
        )

    def test_unchanged_index_range_keeps_half_open_bounds(self):
        self.check_rejected_replacements(
            "funded-clock-range", "an unchanged index range checks its half open bounds and refuses changes",
            "upper.map(|hi| key.cmp(hi))",
            ("upper.map(|hi| hi.cmp(key))",),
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
             "applied.0, below_root)? {", "applied.0, false)? {"),
            ("a claimed point checks its erase and current generation before accepting",
             "rows.reads().claimed(table, *iid, *standing, cut)? else { return Ok(false); };", "rows.reads().claimed(table, *iid, *standing, cut)? else { return Ok(true); };"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "written: version.position,", "written: None,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "upper: version.valid.upper().0,", "upper: version.valid.lower().0,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "expires: version.cells.as_ref().map(rtdb_fold_persisted::persisted::stored_expiry).transpose()?.flatten(),", "expires: None,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "live_at: decide_w41_step::claim_clock(claim.live_at, cut.system_time).0,", "live_at: decide_w41_step::claim_clock(claim.valid_at, cut.system_time).0,"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "decide_w41_step::claim_clock(claim.live_at, cut.system_time)", "cut.system_time"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "decide_w41_step::claim_clock(claim.valid_at, cut.system_time)", "cut.system_time"),
            ("a tracked query's claim carries the clock its statement read valid time at, and leaves lifetimes to its cut",
             "valid_at: Some(clock),", "valid_at: None,"),
            ("a tracked query's claim carries the clock its statement read valid time at, and leaves lifetimes to its cut",
             "live_at: None,", "live_at: Some(clock),"),
            ("a catalog query's claim carries the clock its statement runs at",
             "self.main_statement(call, database, read, clock).await?", "self.main_statement(call, database, read, now).await?"),
            ("only single byte-key columns use byte bounds",
             "byte_range(self.is_compound(),", "byte_range(false,"),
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
        decision = "error.has_detail(public::SUSPENDED), writer_epoch.is_some(),"
        self.check_rejected_replacements(
            "suspension", "a writer is asked again only as the verified step answers for its refusal", decision,
            (decision.replace("public::SUSPENDED", "public::HEAD_MOVED"),),
        )

    def test_a_recovery_that_goes_on_failing_is_told(self):
        for law, original, mutant in (
            ("a recovery that goes on failing is judged when an attempt begins and when it ends",
             "watcher.ended(epoch, &recovered, self.database.seat.phase.recovering());", ""),
            ("the time of a recovery counts from where the writer stops deciding",
             "phase.recover();\n        self.database.note_recovery_began(None);", "phase.recover();"),
            ("the time of a recovery counts from where the writer stops deciding",
             "self.database.note_recovery_began(Some(&anomaly));", ""),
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
             "step::next_judgement(recovery, self.space.judged_next())", "step::next_judgement(recovery, None)"),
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

    def test_durable_head_uses_the_loaded_prefix_and_only_a_matching_writer(self):
        law = "a database without a recovered prefix refuses its head and is never answered as an empty one"
        for original, mutant in (
            ("prefix_step(self.seat.phase.prefix(), self.seat.phase.regressed())",
             "prefix_step(self.seat.phase.ready(), self.seat.phase.regressed())"),
            ("prefix_step(self.seat.phase.prefix(), self.seat.phase.regressed())",
             "prefix_step(self.seat.phase.prefix(), None::<&Anomaly>)"),
            ("PrefixStatus::Loaded(prefix) => Ok(prefix)", "PrefixStatus::Loaded(_) => Err(no_writer())"),
            ("PrefixStatus::Regressed(fault) => Err(fault.clone())", "PrefixStatus::Regressed(_) => Err(no_writer())"),
            ("PrefixStatus::Missing => Err(no_writer())", "PrefixStatus::Missing => unreachable!()"),
            ("let replay = &self.require_prefix()?.transactions;", "let replay = &self.seat.phase.ready().unwrap().transactions;"),
            ("durable.head().cut() == replay.head().cut()", "durable.head().cut() == durable.head().cut()"),
            ("replay.head().cut(), durable)", "replay.head().cut(), replay)"),
            ("Ok(pipeline_step::durable_transactions_step(replay, writer))", "Ok(writer.map_or(replay, |(_, state)| state))"),
        ):
            self.check_rejected_replacements("database-runtime", law, original, (mutant,))

    def test_the_captured_head_has_no_placed_feed_dispatch(self):
        self.check_forbidden_replacements(
            "database-runtime", "the base captured head never calls the shard feed implementation directly",
            "pub fn state(&self) -> &HeadState { &self.0 }",
            ("pub fn state(&self) -> &HeadState {\n        rtdb_shard::placed_from(&self.0.meta);\n        &self.0\n    }",),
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
             "if self.admits_placed_family() {\n            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,",
             ("if false {\n            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,",)),
            ("fork decisions use the selected lifecycle pipeline",
             "return serving.runtime().await?.lifecycle.fork_image(",
             ("return rtdb_shard::fork_image(",)),
            ("fork decisions use the selected lifecycle pipeline",
             "self.fork_image(&observed, child, ForkFrom::Position(cut_position), window, terms)",
             ("self.fork_image(&observed, child, ForkFrom::Position(0), window, terms)",)),
            ("a cold fork image uses the selected lifecycle",
             "runtime.lifecycle.fork_image(ForkImageRequest::Cold {",
             ("base.lifecycle.fork_image(ForkImageRequest::Cold {",)),
            ("a cold fork image uses the selected lifecycle",
             "witnessed_floor: Some(witnessed.lower().timestamp())", ("witnessed_floor: None",)),
            ("seated and cold ordinary forks use the checked lifecycle",
             "self.held(observed.db).filter(|seat| self.names_tenure(observed, seat).is_some())",
             ("self.held(observed.db)",)),
            ("seated and cold ordinary forks use the checked lifecycle",
             "let reader = self.reader_of(observed).await?;",
             ("let reader = self.databases.opener().latest_reader(observed.db.0).await?;",)),
            ("seated and cold ordinary forks use the checked lifecycle",
             "opener.recorded_reader(db).await", ("opener.latest_reader(db).await",)),
            ("seated and cold ordinary forks use the checked lifecycle",
             "opener.sealed_reader(db).await", ("opener.ended_member_reader(db).await",)),
        ):
            self.check_rejected_replacements("database-runtime", law, original, mutants)
        self.check_forbidden_replacements(
            "database-runtime", "cell does not select a runtime from a placement register",
            "let reader = self.reader_of(observed).await?;",
            ("if observed.placement_mark().is_none() { return Err(no_head()); }\n        let reader = self.reader_of(observed).await?;",),
        )
        self.check_forbidden_replacements(
            "database-runtime", "runtime contracts expose no downcast or writer core",
            "pub trait ReadPipeline: Send + Sync {",
            ("pub trait ReadPipeline: Send + Sync + Any {",
             "pub trait ReadPipeline: Send + Sync { fn core(&self) -> &mut WriterCore;"),
        )

    def test_prewarmer_cannot_infer_publication_or_transfer_debt(self):
        publication = "a synthetic opening cannot stand for an applied publication"
        branch = "a warmed prefix must match masking and the won branch"
        debt = "reuse across openings requires the publication and no inherited debt"
        for law, original, mutant in (
            (publication, "roots::journals(root.at.0, root_publish.through.0,", "roots::journals(root.at.0, root_publish.through.0 - 1,"),
            (publication, "&root.root_publish == root_publish", "root.names_root_of(root_publish)"),
            (branch, "prewarmed_root.filter(|opening| opening.last_masking == root.last_masking)", "prewarmed_root.filter(|_| true)"),
            (branch, "prefix.head == root.through", "prefix.head == lease.through"),
            (branch, "prefix.verify_branch_prefix(log.log().as_ref(), log.codec()).await?", "true"),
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

    def test_the_home_writer_keeps_the_group_before_reply_and_archives_full_packs(self):
        installed = "the writer keeps the verified packet of the installed group before acknowledging it"
        plan = "planning starts archive work under the settled writer authority"
        feed = "the Home writer keeps eligible packs through the archive feed"
        packs = "home's writer decides due packs by the shared rule (R79 §3.2)"
        for law, original, mutants in (
            (installed, " || !seat.owns(&self.verified)", ("",)),
            (installed, "claim.require_group(self.database, &cut)?;", ("",)),
            (installed, "self.database.kept_packets.keep(packet, &self.database.options.memory);", ("",)),
            (installed, "claim.confirm(self.database, authorized)?", ("authorized",)),
            (plan, "archive_owed_packs(database);", ("",)),
            (plan, "database.archive_full_packs(epoch);", ("database.archive_full_packs(other);",)),
            (feed, "tag: UploadTag::writer(Arc::clone(&store), database, epoch.epoch)",
             ("tag: UploadTag::writer(Arc::clone(&store), other, epoch.epoch)",)),
            (feed, "!evidence_step::archive_available(finished) || !self.kept_packets.owes_pack()",
             ("!self.kept_packets.owes_pack()", "!evidence_step::archive_available(finished)")),
            (feed, "feed.archive_full().await", ("Ok(())",)),
            (packs, "step::close_pack(commit.last.0, following, records, bytes)",
             ("step::close_pack(commit.first.0, following, records, bytes)", "step::close_pack(commit.last.0, following, records, 0)")),
            (packs, "step::full(records, bytes)", ("step::full(0, bytes)", "step::full(records, 0)")),
            (packs, "self.archive_owed(Lsn(u64::MAX), false)", ("self.archive_owed(Lsn(u64::MAX), true)",)),
            (packs, "self.archive_pack(archive, commits).await?;\n            self.kept.archived(last);",
             ("self.kept.archived(last);\n            self.archive_pack(archive, commits).await?;",)),
            (packs, "publication.keys.publish().await?;", ("",)),
        ):
            self.check_rejected_replacements("owner-seal-archive", law, original, mutants)

    def test_recovery_keeps_a_doubtful_batch_separate_from_its_diagnostic(self):
        for law, original, mutant in (
            ("only a failure before append is unsent and neither doubtful outcome becomes absent",
             "AttemptError::Local(_) | AttemptError::Log(_) => Self::Absent,", "AttemptError::Local(_) | AttemptError::Log(_) => Self::Unsent,"),
            ("only a failure before append is unsent and neither doubtful outcome becomes absent",
             "AttemptError::MayHold(_) => Self::MayHold,", "AttemptError::MayHold(_) => Self::Absent,"),
            ("only a failure before append is unsent and neither doubtful outcome becomes absent",
             "AttemptError::Unresolved(_) => Self::Indefinite,", "AttemptError::Unresolved(_) => Self::Absent,"),
            ("unknown settlement stays pending and an integrity fault stops the writer",
             "MutationError::Unknown | MutationError::Refused(StorageRefusal::Transient) => Failure::Pending,", "MutationError::Unknown | MutationError::Refused(StorageRefusal::Transient) => Failure::Corrupted,"),
            ("unknown settlement stays pending and an integrity fault stops the writer",
             "MutationError::Refused(StorageRefusal::IntegrityFault) => Failure::Corrupted,", "MutationError::Refused(StorageRefusal::IntegrityFault) => Failure::Pending,"),
            ("the seat preserves the settlement failure selected by the log rule",
             "step::Failure::Never(why) => Unsettled::Never(why.anomaly()),", "step::Failure::Never(why) => Unsettled::Pending(why.anomaly()),"),
            ("both log pressure details reach the pressure disposition",
             "Some(public::FLUSH_PRESSURE | public::LOG_FULL) => Self::LogPressure,", "Some(public::FLUSH_PRESSURE) => Self::LogPressure,"),
            ("the batch disposition uses the original attempt before any withdrawal and its own mapped anomaly",
             "let failure_kind = AttemptFailureKind::of(&error);", "let failure_kind = AttemptFailureKind::Absent;"),
            ("the batch disposition uses the original attempt before any withdrawal and its own mapped anomaly",
             "let log_refusal = error.log_refusal_step().copied();", "let log_refusal = None;"),
            ("the batch disposition uses the original attempt before any withdrawal and its own mapped anomaly",
             "told_as(disposition.write.effect(), anomaly)", "anomaly"),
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
            ("every top child is checked against its own space and the local allocation cursor",
             ".chain(self.series.iter())", ("",)),
            ("the walk receives every child family from the admitted top",
             "series: self.series.into_iter().collect(),", ("series: Vec::new(),",)),
            ("the walk receives every child family from the admitted top",
             "tables: self.tables.into_iter().map(|table| table.page).collect(),", ("tables: Vec::new(),",)),
            ("publication deltas check their top's digest and physical scope before walking its dependencies",
             "delta_bytes(pages, page)?.map(|bytes| decode_top_at(bytes, page)).transpose()",
             ("delta_bytes(pages, page)?.map(|bytes| decode_top(bytes)).transpose()",)),
            ("unadmitted placed catalog references return the typed format refusal",
             "rtdb_value::errors::FORMAT_UNSUPPORTED, \"Placed catalog references require placed schema admission\"",
             ("crate::errors::CORRUPT_PAGE, \"Placed catalog references require placed schema admission\"",)),
            ("checkpoint opening refuses retired families before using the composed Home interpreter",
             "if crate::catalog_image::placed(admitted.schemas()) { return Err(retired_layout()); }",
             ("if false { return Err(retired_layout()); }",)),
            ("checkpoint opening refuses retired families before using the composed Home interpreter",
             "let mut head = extension.open(&snapshots, inventory, frontier)?;",
             ("let mut head = crate::BaseHead.open(&snapshots, inventory, frontier)?;",)),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_adapter_erase_stays_under_the_selected_writer_through_the_pass_port(self):
        for law, original, replacement in (
            ("the adapter routes erasure under the selected writer lock",
             "Option<CommittedPacket>)> {\n        self.serve_keyed(cancellation, self.handle.adapter_submit_ordered(",
             "Option<Frame>)> {\n        self.serve_keyed(cancellation, self.handle.adapter_submit_ordered("),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "Option<rtdb_log::CommittedPacket>)> {\n        maintenance_authority::require_public_submit(&submit)",
             "Option<rtdb_log::Frame>)> {\n        maintenance_authority::require_public_submit(&submit)"),
            ("the adapter routes erasure under the selected writer lock",
             "visibility, None, Default::default(), Default::default(), cancellation).await",
             "visibility, None, Default::default(), Default::default(), None, cancellation).await"),
            ("the adapter routes erasure under the selected writer lock",
             "self.serve_keyed(cancellation, self.handle.adapter_submit_ordered(",
             "(self.handle.adapter_submit_ordered("),
            ("the adapter routes erasure under the selected writer lock",
             "visibility, Default::default(), work, options, expected_incarnation,",
             "visibility, Default::default(), work, options, None,"),
            ("the adapter answers erase status under the selected writer lock",
             "let head = self.handle.linearizable_head().await?;\n        let current = head.cut();",
             "let head = self.applied_head().await?;\n        let current = head.cut();"),
            ("the adapter answers erase status under the selected writer lock",
             "PositionHolder::Ancestor(issuer) => self.inherited_erase_status(issuer, position, ordinal, current).await,",
             "PositionHolder::Ancestor(_) => Err(error),"),
            ("the adapter answers erase status under the selected writer lock",
             "EraseStatusRead { state, read_at, births }),",
             "EraseStatusRead { state, read_at, births: Vec::new() }),"),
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
             "order: work.origin.transaction(),",
             "order: TransactionOrder::Local,"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "    let mut works = queued.into_iter();\n    for decision in decisions {",
             "    let mut works = queued.into_iter();\n    for decision in decisions.into_iter().rev() {"),
            ("retained receipts precede fresh order in single and grouped decisions (F1)",
             "let DecisionInput { request, prefetched, order, premises, preparation, claims } = input;",
             "let DecisionInput { request, prefetched, order, premises, preparation, claims } = input; require_write_basis(request, premises)?;"),
            ("the serial path checks the receipt before the write basis and skips fresh gates for replays (F1)",
             "if self.seat.phase.writer().is_none() {\n                return Err(no_writer().with_prior_use_unknown());",
             "if false {\n                return Err(no_writer().with_prior_use_unknown());"),
            ("the serial path checks the receipt before the write basis and skips fresh gates for replays (F1)",
             "self.resolve_missed_transaction(request, order, premises).await",
             "self.resolve_admitted_serial_transaction(request, order, premises).await"),
            ("the serial path checks the receipt before the write basis and skips fresh gates for replays (F1)",
             "require_write_basis(request, premises)?;", ""),
            ("only a retained receipt miss requires the fresh transaction order (F1)",
             "Some(Err(receipt)) => Err(Box::pin(view.retry_conflict(receipt)).await),",
             "Some(Err(_)) => Ok(None),"),
            ("only a retained receipt miss requires the fresh transaction order (F1)",
             "Answer::retried(recorded, &self.current_receipts().await?)", "recorded.unchecked()"),
            ("only a retained receipt miss requires the fresh transaction order (F1)",
             "None => {\n                self.require_unfenced(request)?;\n                self.require_fresh_transaction_order(request, order).await?;\n                self.require_fresh_premises(premises)?;\n                Ok(None)",
             "None => {\n                Ok(None)"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "let submitted = self.order(request.clone(), claims, |reply| Origin::Typed {\n                epoch, grant, options: attempt, reply,",
             "let submitted = self.order(request.clone(), claims, |reply| Origin::Typed {\n                epoch: 0, grant, options: attempt, reply,"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "plan_step::select_answer_holds(self.answer_holds.get().map(Arc::as_ref), &local)",
             "plan_step::select_answer_holds(None, &local)"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "let request = Box::pin(rtdb_tx::transact::open_adapter_witnesses(request, database, self.tokens.as_ref(), holds, &self.answer_floor, options.is_writer_bound)).await;",
             ""),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "let slot = self.input.reserve().await",
             "let slot = self.control.reserve().await"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "() = self.input.closed() => return Err(lost(asked::Loss::Unanswered(asked::Asked::Write))),",
             "() = self.input.closed() => return Err(self.unsent(asked::Asked::Write)),"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             ".with_expected_incarnation(expected_incarnation)", ".with_expected_incarnation(None)"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "self.order_adapter(epoch, request, grant, options, looked_up).await",
             "self.order_adapter(epoch, request, None, options, looked_up).await"),
        ):
            self.check_rejected_replacements("adapter-erase", law, original, (replacement,))

    def test_an_ended_submit_basis_cannot_preempt_original_key_settlement(self):
        queued = "the queued retry joins a deciding key before any fresh basis check"
        serial = "a seated writer refreshes before replay and withdrawal preserves uncertainty about prior use"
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
            (serial, "self.refresh().await.map_err(Anomaly::with_prior_use_unknown)?;",
             "self.require_fresh_premises(premises)?;\n        self.refresh().await.map_err(Anomaly::with_prior_use_unknown)?;"),
            (serial, "self.refresh().await.map_err(Anomaly::with_prior_use_unknown)?;",
             "self.refresh().await?;"),
            (serial, "self.refresh().await.map_err(Anomaly::with_prior_use_unknown)?;", ""),
            (serial, "if self.seat.phase.writer().is_some() {", "if true {"),
            (serial, "if self.seat.phase.writer().is_none() {", "if false {"),
            (serial, "return Err(no_writer().with_prior_use_unknown());", "return Err(no_writer());"),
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
            (route, 'self.batch(admitted, controls.deadline, request).await\n'
                    '                .map_err(WriteStatus::unappended)',
             'self.batch(admitted, controls.deadline, request).await\n'
             '                .map_err(WriteStatus::unsettled)'),
            ("fresh versions require the serving pipeline predecessor",
             "writer.pipeline.meta().index().check_table_versions(expected)",
             "self.durable_transactions().head().meta.index().check_table_versions(expected)"),
            ("an expectation holds only where each version that it names holds",
             "Ok(catalog && erasure && tables)",
             "Ok(erasure && catalog)"),
            ("an expectation holds only where each version that it names holds",
             "Self::held(entry.version, self.table(&entry.table))",
             "Ok(true)"),
            ("requiring and checking versions give one verdict",
             "if self.holds(expected, complete_erasure)? { Ok(()) } else",
             "if self.catalog == 0 { Ok(()) } else"),
            ("requiring and checking versions give one verdict",
             "if holds { return Ok(observed); }",
             "return Ok(observed);"),
            ("a restore and a birth advance the catalog, the erasure version and that of every table that is held",
             "catalog: true, erasure: true, tables: versions",
             "catalog: true, erasure: false, tables: versions"),
            ("a restore and a birth advance the catalog, the erasure version and that of every table that is held",
             "tables: versions.tables.keys().cloned().collect()",
             "tables: BTreeSet::new()"),
            ("each version that a change names goes up by the one step",
             "*version = next_version(*version, true);",
             ""),
            ("each version that a change names goes up by the one step",
             "self.catalog = next_version(self.catalog, mask.catalog);",
             ""),
            ("a restore of the persisted fold advances every version that its head holds",
             "let mask = VersionMask::all_of(self.head());",
             "let mask = VersionMask::CATALOG_ONLY;"),
            ("a branch is born with every epoch of its parent's head advanced",
             "TableVersionHistory::inherited(table_versions.head().advanced_all())",
             "TableVersionHistory::inherited(table_versions.head().clone())"),
            ("later version checks cannot share the wave predecessor",
             "if resolution_step::needs_staged_versions(index, input.premises.versions.is_some()) { break; }", ""),
            ("an ended basis preserves the typed reason with an indeterminate key effect",
             '"The speculative basis generation ended").with_prior_use_unknown()',
             '"The speculative basis generation ended")'),
            ("the Submit wire effect for an ended basis does not depend on handoff",
             "let ended_submit = reason::ended_submit(verb, reason);",
             "let ended_submit = false;"),
            ("a submit session is spent by a refusal that leaves its request open",
             "next: (!ends).then_some(self),", "next: Some(self),"),
        ):
            self.check_rejected_replacements("speculative-submit-settlement", law, original, (replacement,))

    def test_import_origin_is_checked_on_both_replay_paths(self):
        origin = "the signed import names the child and the lost predecessor at the opened cut"
        for law, original, replacement in (
            ("uncovered frames check the imported origin before replay",
             "crate::log_entry::decode(view.codec, at, frame, OpeningPurpose::OrderedReplay)",
             "crate::log_entry::decode(view.codec, self.head, frame, OpeningPurpose::OrderedReplay)"),
            ("uncovered frames check the imported origin before replay",
             "opening.check_import(at, self)", "opening.check_import(Lsn(2), self)"),
            ("incremental replay checks the opened origin before applying the entry",
             "opening.check_import(at, self)", "opening.check_import(Lsn(2), self)"),
            ("incremental replay checks the opened origin before applying the entry",
             "self.read_back(stored, opening.digest)", "self.read_back(stored, stored)"),
            ("incremental replay checks the opened origin before applying the entry",
             "WarmStop::Reopen(refused_at(error, at))", "WarmStop::Reopen(error)"),
            ("replay refuses until the applied position reaches the selected end",
             "state.resume(log, codec, end, &mut verify)", "state.resume(log, codec, state.head, &mut verify)"),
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
             'answer(true, filed, filed && still_live(&event))',
             ('answer(true, filed, false)', 'answer(false, filed, filed && still_live(&event))')),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'if above(&event, time, position)?', ('if false',)),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'rebuild_event(row, time, position, file.is_some(), &still_live)?',
             ('row', 'rebuild_event(row, time, position, false, &still_live)?')),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'let account = sources.settle(&scope)?;',
             ('let account = RebuildAccount::over(0);',)),
            ('a rebuild counts each row where it is taken or left out, over the whole of each file',
             'Err(why) => return sources.leave(file, &why),',
             ('Err(_) => return Ok(()),',)),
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

    def test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results(self):
        for shell, law, original, replacement in (
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "resume(state.head.0, end.0, !state.records.is_empty())", "resume(state.head.0, end.0, false)"),
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "let verify = Some(state.head);", "let verify = None;"),
            ("multi-replay", "a warmed reader uses the resume decision for its exact cut and held record",
             "Resume::Advance(_) => state.read_on(log, codec, catalogs, receipt_retention, end, None).await", "Resume::Advance(_) => Ok(state)"),
            ("multi-replay", "resuming rechecks the applied record before extending the prefix",
             "if let Some(at) = verify.take() {", "if let None = verify.take() {"),
            ("multi-replay", "resuming rechecks the applied record before extending the prefix",
             "self.tail = Some(digest),", "self.tail = None,"),
            ("multi-replay", "replay uses the applied-record comparison",
             "anchor::readback(self.head.0, at.0", "anchor::readback(self.head.0, self.head.0"),
            ("multi-replay", "replay uses the applied-record comparison",
             "self.entry_sections.last() == Some(&entry.sections)", "true"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "if self.replayed_anchor(codec, self.head, &frame).await?.is_none()", "if false"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "resume(self.head.0, head.0, false)", "resume(self.head.0, self.head.0, false)"),
            ("multi-replay", "unchanged head validation requires a matching digest",
             "log.tip(codec.database_id()).await.map_err(StorageRefusal::anomaly)?", "self.head"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "if end.is_none()", "if true"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "self.require_locally_clear()?;", ""),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "&& self.seat.phase.serving().is_some()", ""),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "Ok(Some(end)) => return Ok(Some(LogEnd::answered(self.db_log.database_id(), end))),",
             "Ok(Some(end)) => return Ok(Some(LogEnd::answered(self.db_log.database_id(), state.head))),"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "Err(error) => return Err(self.refused_tip(error)),", "Err(_) => return Ok(None),"),
            ("multi-replay", "only a serving writer refreshing the latest head can reuse the checked tip",
             "Ok(None) => (),", "Ok(None) => return Ok(None),"),
            ("multi-replay", "branch reuse requires matching the observed position and digest",
             "self.replayed_anchor(codec, self.head, &frame).await.map(|digest| digest.is_some())", "Ok(true)"),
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
        retry = "only a distinct unpublished raise and a successful cut append permit one retry after an unreadable root"
        report = "the clamp report only includes binding pins and needs a witness at the reported version"
        for law, original, mutant in (
            (retry, "raise_step::cuts_again(cut, raised)", "raise_step::cuts_again(cut, None)"),
            (retry, "self.flush_writer().append_cut(writer_epoch).await?", "true"),
            (retry, "finish_raised_floor(writer_epoch).await?;", "finish_raised_floor(writer_epoch).await;"),
            (report, "raise_step::pin_report(at, requested, clamp)", "raise_step::pin_report(at, requested, at)"),
            (report, "PinReport::Below => {}", "PinReport::Below => witnessed = true,"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_floor_raise_carries_the_clamp_through_publication_and_collection(self):
        admission = "the request is checked before clamping and the folded position rules out a second append"
        collection = "collection and answer retirement follow the observed effective floor"
        completion = "completion reads the first surviving batch and both independent floor witnesses"
        holds = "every source contributes to the same minimum including pins and linked births"
        for law, original, mutant in (
            (admission, "if !raise_step::within_head(requested,", "if !raise_step::within_head(0,"),
            (admission, "raise_step::clamp_step(requested, candidate.map(|held| (held.at, held)))", "(candidate, requested)"),
            (admission, "if needs_record(raised_to, in_force,", "if needs_record(requested, in_force,"),
            (admission, "HistoryFloorRaised { position: Version(raised_to)", "HistoryFloorRaised { position: Version(requested)"),
            (admission, "finish_ordered_raise(writer_epoch, raised_to)", "finish_ordered_raise(writer_epoch, requested)"),
            (collection, "self.end_passed_answers(floor.position)", "self.end_passed_answers(raised_to)"),
            (collection, "standing.collected_before.0, raised_to, floor.position", "standing.collected_before.0, raised_to, raised_to"),
            (collection, "let floor = super::floor_of(&standing);", "let floor = RestorableFloor::default();"),
            (completion, "raised.time).await?", "raised.time).await.unwrap_or(None)"),
            (completion, "unfinished(expected, in_force, recorded)", "unfinished(expected, in_force, Some(in_force))"),
            ("the retention snapshot receives the observed window",
             "held_lane(through, window)", "held_lane(Timestamp::MIN, window)"),
            (holds, "hold(FloorHolder::Hold, self.held_at(head, pin).await?)", "hold(FloorHolder::Hold, u64::MAX)"),
            (holds, "hold(FloorHolder::ForkBirth, at);", "continue;"),
        ):
            self.check_rejected_replacements("floor-raise", law, original, (mutant,))

    def test_registered_root_binds_the_catalog_digest(self):
        for law, original, mutants in (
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
            "!rtdb_catalog::page_names::readback::names_publication(root.name.seq, root_publish.through.0, &root.digest, &root_publish.root)",
            "!head.catalog().matches_publication(root_publish).map_err(|error| refused(&error))?",
        ):
            self.check_rejected_replacements(
                shell, "open checks the published catalog and fold digests after installation",
                comparison, ("false",),
            )
        self.check_rejected_replacements(
            shell, "catalog comparison recomputes both digests from the same top page",
            "        Ok(rtdb_catalog::page_names::readback::same_image(&top, &fold, &publish.root, &publish.fold)",
            ("        Ok(rtdb_catalog::page_names::readback::same_image(&top, &fold, &top, &publish.fold)", "        Ok(rtdb_catalog::page_names::readback::same_image(&top, &fold, &publish.root, &fold)"),
        )

    def test_multi_replay_resume_checks_digest_epoch_and_payload(self):
        law = "replay uses the applied-record comparison"
        for original, mutant in (
            ("self.epoch.0, self.tail, Sha256::digest(&frame.body).into()", "self.epoch.0, None, Sha256::digest(&frame.body).into()"),
            ("Sha256::digest(&frame.body).into()", "[0; 32]"),
            ("                entry.epoch.0,\n", "                self.epoch.0,\n"),
            ("self.records.last() == Some(&entry.record)", "true"),
            ("crate::log_entry::decode(codec, at, frame, OpeningPurpose::OrderedReplay)",
             "crate::log_entry::decode(codec, self.head, frame, OpeningPurpose::OrderedReplay)"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_durable_replay_reads_the_bounded_suffix(self):
        collected = "replay treats only collected, missing or unreadable root pages as candidates for reopening"
        for law, original, mutant in (
            (collected, "ROOT_COLLECTED,", "ROOT_MALFORMED,"),
            (collected, "rtdb_unit_contract::error::MISSING_OBJECT,", ""),
            (collected, "rtdb_unit_contract::error::UNIT_UNREADABLE,", ""),
            ("a warm replay applies what it read", "if rtdb_fold_persisted::errors::is_collected_root_page(&error)", "if true"),
            ("a warm replay applies what it read", "log.read(database, next, end)", "log.read(database, end, end)"),
            ("a warm replay applies what it read", "opening.entry, opening.charge).await", "opening.entry, 0).await"),
            ("a cold replay decodes only the retained log",
             "Self::open(log, codec, catalogs, receipt_retention, end, None)", "Self::empty()"),
            ("a cold replay decodes only the retained log",
             'if state.head != through { return Err(invalid("The image of the installed root',
             'if false { return Err(invalid("The image of the installed root'),
        ):
            self.check_rejected_replacements("durable-writes", law, original, (mutant,))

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
            ("takeover binds this database's verified batch at its signed positions",
             "through > self.head || packet.database().0", "false || packet.database().0"),
            ("takeover binds this database's verified batch at its signed positions",
             "backfill(before.0, packet.last().0, &digests", "backfill(first.0, through.0, &digests"),
            ("takeover binds this database's verified batch at its signed positions",
             "packet.frames().iter().map(frame_digest)", "packet.frames().iter().map(|_| Ok([0; 32]))"),
            ("takeover binds this database's verified batch at its signed positions",
             "Backfill::Conflict(at) => Err(rtdb_log::errors::record_changed(Lsn(at)))", "Backfill::Conflict(_) => Ok(None)"),
            ("a missing digest window reads the entire range from the log",
             "state.frame_digests(from, target)", "state.frame_digests(from, from)"),
            ("a missing digest window reads the entire range from the log",
             "chain.extended(target.0, &frames, chain_link)", "chain.extended(from.0, &frames, chain_link)"),
            ("a missing digest window reads the entire range from the log",
             "chain.extended(target.0, &frames, chain_link)", "chain.extended(target.0, &[], chain_link)"),
            ("a missing digest window reads the entire range from the log",
             "log.read(database, from, target)", "log.read(database, target, target)"),
            ("a missing digest window reads the entire range from the log",
             "let (at, frame) = read.map_err(StorageRefusal::anomaly)?;", "let Ok((at, frame)) = read else { break };"),
            ("a published chain takes its digest and its position from one record",
             "FrameChain::anchored(publish.chain, publish.through.0)", "FrameChain::anchored(publish.chain, publish.frontier.0)"),
            ("a state starts from its opened root's chain or from the seed at its birth",
             "Some(root) => Some(published_chain(&root.root_publish)),", "Some(_) => None,"),
            ("a publication is applied only over the chain it names at its cut",
             ".is_some_and(|chain| chain.names(through.0, &publish.chain))", ".is_none_or(|chain| chain.names(through.0, &publish.chain))"),
            ("a publication is applied only over the chain it names at its cut",
             "tip, chain: self.chain, consumed }", "tip, chain: None, consumed }"),
            ("an imported birth binds the opened chain and registered digest before replay",
             "state.imported_digest = Some(rtdb_log::root_digest(&cold.encode()?));", "state.imported_digest = None;"),
            ("an imported birth binds the opened chain and registered digest before replay",
             "opening.check_import(at, self)", "Ok(())"),
            ("a restore flushes the current frontier into the registered point",
             "self.forks.local_retained_root_covering(frontier)", "self.forks.local_retained_root_covering(Version(0))"),
            ("the restore marker carries the registered root into the writer's append",
             "Lsn(restore.through), root: restore.root,", "Lsn(restore.through), root: [0; 32],"),
            ("the restore marker carries the registered root into the writer's append",
             "append_restore(writer_epoch, sections)", "append_restore(writer_epoch, Default::default())"),
            ("a restore lands its sections in one reserved control record",
             "self.land(writer_epoch, vec![write])", "self.land(writer_epoch, vec![])"),
            ("landing publishes the accepted group before returning the restore opening",
             "Ok((published, restore_opening))", "Ok((published, None))"),
            ("the sent record and the applied frame carry the same sealed digest",
             "Frame::new(frame.write, frame.charge, frame.digest)", "Frame::new(frame.write, frame.charge, tail)"),
            ("the sent record and the applied frame carry the same sealed digest",
             "SentRecord { at, digest: frame.digest, frame: frame.frame }", "SentRecord { at, digest: tail, frame: frame.frame }"),
            ("the applied tail binds its exact frame digest before publication",
             "state.read_back(self.tail, exact)?;", "state.read_back(self.tail, self.tail)?;"),
            ("the applied tail binds its exact frame digest before publication",
             "state.index_frame(at, exact)?;", "state.index_frame(at, self.tail)?;"),
            ("publication applies the accepted frames to the existing prefix before installing it",
             "self.install_group(&claim, frames, &anchors, packet, &now)", "self.install_group(&claim, Vec::new(), &anchors, packet, &now)"),
            ("publication applies the accepted frames to the existing prefix before installing it",
             "self.database.install_committed(state);", ""),
            ("a new frame extends only the next position of the existing chain",
             "at - 1 != self.through", "at - 1 < self.through"),
            ("a new frame extends only the next position of the existing chain",
             "let digest = link(self.digest, frame);", "let digest = self.digest;"),
            ("a new frame extends only the next position of the existing chain",
             "let next = self.link(at, frame, link);", "let next = Some(self);"),
            ("the root requires a chain at its exact physical cut",
             "chain.covering(through.0).ok_or_else", "chain.covering(chain.through()).ok_or_else"),
            ("the root requires a chain at its exact physical cut",
             "let chain = root_chain(chain, through)?;", "let chain = root_chain(chain, Lsn(chain.through()))?;"),
            ("a park builds its root from the chain through the parked end",
             "self.database.require_prefix()?.stream.version(end)?", "self.database.require_prefix()?.stream.version(opened)?"),
            ("a park builds its root from the chain through the parked end",
             "cut_root(writer_epoch, end, chain,", "cut_root(writer_epoch, opened, chain,"),
            ("a conflicting reread refuses before the tail digest changes",
             "chain.read(at.0, digest, rtdb_fold_core::digest::chain_link)", "Some(chain)"),
            ("an image suffix extends the chain its publications are checked against",
             "state.index_frame(at, digest)?;", ""),
            ("the anchor starts at the newest root's chain after its covered record, or the seed at an untrimmed or forked log",
             "state.floor.0, state.forked.is_some()", "0, state.forked.is_some()"),
        ):
            self.check_rejected_replacements("root-chain", law, original, (mutant,))

    def test_publication_requires_checked_application_before_receipt_release(self):
        publication = "committed receipts are projected and acknowledged after successful application"
        installation = "coordinate and control failures propagate through the same publication result"
        prefix = "the applied head and every staged receipt match before retiring the ordered prefix"
        capture_basis = "one captured transaction state replaces its head with the journal's captured basis"
        capture = "one captured transaction state retains the new evidence and the writer policy"
        for law, original, mutant in (
            (installation, "append_step::anchored_rows(pipeline.durable().cut() == folded.cut(), holds_rows)", "append_step::AnchoredRows::Retain"),
            (publication, "state.stand_on_acknowledged(std::slice::from_ref(&self.verified))?;", ""),
            (publication, "state.consumed().map(drop)", "Some(())"),
            (publication, "state.read_back(self.tail, exact)?;", ""),
            (publication, "state.index_frame(at, exact)", "Ok(())"),
            (publication, "return state.require_folded(at, &exact)", "return Ok(())"),
            (publication, "live.writer.pipeline.apply_staged_group(state, frames)", "live.writer.pipeline.apply_staged_group(state, &mut [])"),
            (publication, "occupant.take() { occupant.withdraw(); }", "occupant.take() { drop(occupant); }"),
            (publication, "Self::withdraw_on_failure(claim.still_owned(self.database), &mut occupant)?",
             "claim.still_owned(self.database)?"),
            (publication, "self.database.install_committed(state);", ""),
            (publication, "!seat.owns(&self.verified)", "false"),
            (publication, "CommittedPacket::acknowledged(&verified, records.into_iter().map(|record| record.frame).collect())",
             "CommittedPacket::acknowledged(&verified, Vec::new())"),
            (publication, "self.database.kept_packets.keep(packet, &self.database.options.memory);", ""),
            (publication, "installed.authorized(claim.epoch_of(current))", "installed.authorized(current)"),
            (publication, "authorized.confirmed(self.still_owned(database)?)", "authorized.confirmed(owned)"),
            (publication, "claim.epoch_of(self.database.seat.phase.serving_epoch().map(WriterEpoch))", "Some(claim.group.epoch())"),
            (publication, "writer.acknowledged = through;", ""),
            (publication, "confirmed.released(writer.acknowledged)", "confirmed.released(Lsn(0))"),
            (publication, "receipts.len() == group_size", "!receipts.is_empty()"),
            (publication, "live.writer.writer_epoch.epoch, self.writer_epoch.epoch,", "self.writer_epoch.epoch, self.writer_epoch.epoch,"),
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
            (capture_basis, "state.replace_head(captured)?;", ""),
            (capture, "|head, held| head.keeping_successors_of(held).keeping_witness_of(held)", "|head, _| head"),
            (capture, "self.legal_erasure_bound = previous.legal_erasure_bound;", ""),
            (prefix, "promotion::pair(&self.in_flight, writes, InFlight::opening)", "Some(Vec::new())"),
            (prefix, "state.apply_staged_group(&mut frames)", "state.apply_staged_group(&mut [])"),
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

    def test_due_claims_close_before_cancellation(self):
        self.check_rejected_replacements(
            "hold-close-due", "a draining node closes claim admission before requesting cancellation",
            "self.close();\n        self.back.cancel();",
            ("self.back.cancel();\n        self.close();", "self.back.cancel();"),
        )

    def test_multi_writer_requires_won_authority_and_a_settled_cut(self):
        shell = "multi-replay"
        law = "promotion derives the staged interval and reobserves authority after opening"
        for original, mutant in (
            ("writer.database() != self.ready.db_id", "false"),
            ("!tenure::succeeds(predecessor, Some(won))", "false"),
            ("Some(current.segment().0)", "Some(generation.segment().0)"),
            ("step::successor_writing(writing, generation.segment().0)", "true"),
            ("self.require_successor(writer.generation()).await?;", ""),
            ("!step::contains_prefix(end.0, self.ready.through.0)", "false"),
            ("self.require_successor(opened.generation).await?;", ""),
            ("opened.found.0, parked_cut.0, status.role", "parked_cut.0, parked_cut.0, status.role"),
            ("status.role == Role::Writer(epoch)", "true"),
            ("status.occupancy.holds(epoch.0)", "true"),
            ("self.handle.watch_applied().position().0,", "parked_cut.0,"),
            ("delta_batches: parked_cut.0 - self.ready.through.0", "delta_batches: 0"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        settled = "crate::acknowledged::settled(state.head, writer.acknowledged, writer.next, writer.pipeline.in_flight()).then_some(epoch)"
        self.check_rejected_replacements(
            shell, "a root cut waits for the acknowledged fold with no queued work", settled,
            ("true.then_some(epoch)", settled.replace("writer.pipeline.in_flight()", "0"), settled.replace("writer.next", "next(state.head)?")),
        )

    def test_writer_start_uses_the_census_fence_read_after_takeover(self):
        for original, mutant in (
            ("let lease = self.lease_writer(writer).await?;", "let lease = self.previous_lease()?;"),
            ("self.database.installed_root_for_writer(), self.database.db_log.tip()", "self.database.installed_root_for_writer(), other.tip()"),
            ("options.restore_time_fence_reader.clone(),", "None,"),
            ("reader.read(&cell, db).await?", "reader.read(&cell, db).await.unwrap_or(None)"),
            ("lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;", ""),
            ("self.database.start_writer(writer_epoch, serving, restore_time_fence, first).await?;",
             "self.database.start_writer(writer_epoch, serving, Timestamp::MIN, first).await?;"),
        ):
            self.check_rejected_replacements(
                "group-commit", "a writer reads the census fence after takeover and starts only with the current seat",
                original, (mutant,))

    def test_opening_requires_the_current_seat_of_this_database(self):
        for original, mutant in (
            ("if writer.database() != self.database.db_log.database_id() {", "if false {"),
            ("let writer_epoch = seat.authority();", "let writer_epoch = previous;"),
            ("let ((installed, root, passed_damaged), through) = (root?, tip?);",
             "let ((installed, root, passed_damaged), through) = (root?, Lsn(0));"),
            ("if opened.is_err() { lease.seat.close(); }", ""),
            ("lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;", ""),
        ):
            self.check_rejected_replacements(
                "multi-replay", "opening checks the writer database and rechecks the leased seat before serving",
                original, (mutant,))

    def test_writer_recovery_bounds_replacement_roots_and_preserves_damage_on_failed_replay(self):
        for original, mutant in (
            ("self.newer_published_root(image, end).await?", "image"),
            ("newer.through > image.through", "newer.through >= image.through"),
            ("self.store.as_ref(), self.options.database, Some(end),", "self.store.as_ref(), self.options.database, None,"),
            ("newer.through > installed.cursor().through()", "newer.through >= installed.cursor().through()"),
            ("Some(installed.cursor().through()),", "Some(end),"),
            ("seat_step::recovered_root(installed, older, damaged)", "seat_step::recovered_root(installed, None, damaged)"),
            ("return Err(damaged.clone());", "return Err(error);"),
            ("replace_passed_root(lease.root.through, lease.passed_damaged.is_some())", "replace_passed_root(lease.root.through, false)"),
        ):
            self.check_rejected_replacements(
                "multi-replay", "writer activation follows replay and an epoch check", original, (mutant,))

    def test_writer_activation_requires_catch_up_ledger_refresh_and_epoch_validation(self):
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "self.database.hold_birth_erases(lease.base.root())?;", ("", "self.database.hold_birth_erases(lease.base.root()).ok();"),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "Tip::read(self.database.db_log.database_id(), writer_epoch.epoch, lease.through.0).opens(opened.0)",
            ("Tip::read(self.database.db_log.database_id(), writer_epoch.epoch, opened.0).opens(opened.0)",
             "Tip::read(self.database.db_log.database_id(), writer_epoch.epoch, lease.through.0).opens(0)"),
        )
        catch_up = "if work.replay\n            && let Err(error) = self.database.catch_up(lease.through).await"
        refresh = "self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;"
        leave = "self.database.leave_settled_rows(lease.base.root()).await?;\n            "
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check", catch_up,
            ("if false", catch_up.replace("lease.through", "lease.root.through"),
             "self.database.start_writer(writer_epoch, serving, restore_time_fence, first).await?;\n        " + catch_up),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            "self.replay_opening(lease, work).await?;\n        self.resume_history(lease).await?;",
            ("self.resume_history(lease).await?;", "self.replay_opening(lease, work).await?;",
             "self.resume_history(lease).await?;\n        self.replay_opening(lease, work).await?;"),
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
            "if !opening_step::epoch_admitted(replayed.epoch.0, lease.writer_epoch.epoch.0) {", ("if false {",),
        )
        self.check_rejected_replacements(
            "multi-replay", "writer activation follows replay and an epoch check",
            ".and_then(|replayed| kept.serving(replayed))", (".and_then(|_| kept.reset())",),
        )

    def test_suspension_checks_wake_and_handoff_before_installing_the_grant(self):
        wake = "wake reads admission after the head and before the seal"
        handoff = "handoff reads admission after the pinned head and before the seal"
        writer = "the new writer uses its sampled admission"
        for law, original, mutant in (
            (wake, "wake_run::begin(handed.is_some(), WAKE_ATTEMPTS)", "wake_run::begin(false, WAKE_ATTEMPTS)"),
            (wake, "Act::Admit => {\n                let (_, standing) = self.heads.read_standing_version(db).await?;",
             "Act::Admit => {\n                let standing = Standing::default();"),
            (wake, "Act::Seat { head: (version, place), standing } => {\n                seat_grant(db, &standing, kind, &self.pool, &self.cell)?;",
             "Act::Seat { head: (version, place), standing } => {"),
            (wake, "let seated = seat_kind(&standing);", "let seated = SeatKind::Serving;"),
            (handoff, "SeatKind::Serving, Some(handed)).await", "SeatKind::Serving, None).await"),
            (handoff, "Permit::Handed { version: handed.version, writer: handed.last_writer }", "Permit::Own"),
            (handoff, "wake_w50_step::seat_version(version, handed.map(|handed| handed.version))", "version"),
            (writer, "Admitted::under(observed.db, &observed.standing,", "Admitted::under(other, &observed.standing,"),
            (writer, "=> selected.successor_from,", "=> 0,"),
            (writer, "SealedTenure::select(writer.generation().epoch().0, admitted.floor)",
             "SealedTenure::select(writer.generation().epoch().0, 0)"),
            (writer, "open_writer_with_grant(writer, admitted.grant)", "open_writer(writer)"),
            (writer, "kind: fresh.admitted.kind,", "kind: SeatKind::Serving,"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_suspension_checks_both_write_guards(self):
        self.check_rejected_replacements(
            "suspension", "suspended writers reject requests that do more than erase",
            "scope_step::admits(self.suspension.is_suspended(), kind == RequestKind::Erasure)",
            ("scope_step::admits(false, kind == RequestKind::Erasure)", "scope_step::admits(self.suspension.is_suspended(), true)"),
        )
        self.check_rejected_replacements(
            "suspension", "suspended writers reject requests that do more than erase",
            "self.suspension.require_unsuspended(place)", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "suspension", "writer admission checks the same suspension state before ordering",
            "self.seat.admission.check(&self.options.place, kind)",
            ("self.seat.admission.check(&self.options.place, rtdb_tx::request::RequestKind::Erasure)", "Ok(())"),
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
        law = "the erasure transaction kind requires erase-only operations"
        candidate = "let candidate = scope_step::erasure_candidate(request.adapter_submit(), request.otherwise.is_empty());"
        self.check_rejected_replacements(
            "suspension", law, candidate,
            (candidate.replace("request.otherwise.is_empty()", "true"), "let candidate = request.adapter_submit();"),
        )
        default = "let Some((_, submit)) = candidate else { return RequestKind::Write };"
        self.check_rejected_replacements(
            "suspension", law, default, (default.replace("RequestKind::Write", "RequestKind::Erasure"),),
        )
        classify = ("let erase_only = rtdb_query::submit::erases_only(&submit.ops);\n"
                    "    if erase_only { RequestKind::Erasure } else { RequestKind::Write }")
        shared = "rtdb_query::submit::erases_only(&submit.ops)"
        self.check_rejected_replacements(
            "suspension", law, classify,
            (classify.replace(shared, "submit.ops.iter().any(|op| matches!(op, rtdb_submit::submit::Mutation::Erase(_)))"),
             classify.replace("RequestKind::Erasure", "RequestKind::Write"),
             classify.replace("RequestKind::Write", "RequestKind::Erasure"),
             classify.replace(shared, "submit.ops.iter().all(|op| matches!(op, rtdb_submit::submit::Mutation::Erase(_)))")),
        )
        binding = "self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        match self.database.role()"
        self.check_rejected_replacements(
            "suspension", "an adapter binding admits the erasure kind and reads no submit", binding,
            # A Write binding refuses every submit on a suspended database, erasure included; no check skips quarantine.
            (binding.replace("RequestKind::Erasure", "RequestKind::Write"),
             binding.replace("self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        ", "")),
        )
        self.check_rejected_replacements(
            "suspension", "the append authority takes the seat, admission and placement from the same database",
            "admission: self.database.admission(),", ("admission: WriterAdmission::Serving { retired_through: 0 },",),
        )
        self.check_rejected_replacements(
            "suspension", "the append admission judges each write of a group",
            "self.admit_frames(self.next, group_size, sealed)?", ("self.skip_admission(sealed)?",),
        )
        self.check_rejected_replacements(
            "suspension", "the append admission judges each write of a group",
            "self.admit_frames(first, sealed.len(), sealed)?", ("self.skip_admission(sealed)?",),
        )
        self.check_rejected_replacements(
            "suspension", "the append admission judges each write of a group",
            "for Frame { write, .. } in &frames {", ("for Frame { write, .. } in frames.iter().take(1) {",),
        )
        append = ("            crate::pipeline::suspension::require_append_admitted(self.admission, &self.place, "
                  "self.db_log.codec(), &write.entry.record, write.sections())\n                .map_err(AttemptError::BeforeAppend)?;")
        self.check_rejected_replacements(
            "suspension", "the append admission judges each write of a group", append,
            ("", append.replace("write.sections()", "frames[0].write.sections()")),
        )
        self.check_rejected_replacements(
            "suspension", "both commit paths enforce the append backstop",
            "self.land(writer_epoch, writes).await.map(",
            ("self.append_unjudged(writer_epoch, writes).await.map(",),
        )
        filter_record = "let erasure = !commits_beyond_erasure(record, sections, codec.record_facts())?"
        self.check_rejected_replacements(
            "suspension", "the append backstop rejects records that commit more than an erase",
            filter_record, ("let erasure = true", filter_record.replace("record, sections,", "record, &[],")),
        )
        self.check_rejected_replacements(
            "suspension", "the append backstop rejects records that commit more than an erase",
            "admission.allows_commit(false)", ("admission.allows_commit(true)",),
        )
        self.check_rejected_replacements(
            "suspension", "the append backstop rejects records that commit more than an erase",
            "admission.require_unsuspended(place)", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scan supplies the transaction classifier and treats a gap as unread",
            'commits_beyond_erasure(record, sections, facts)?', ("false",),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scan supplies the transaction classifier and treats a gap as unread",
            "rtdb_tx::log_entry::decode(log.codec(), at, &frame, OpeningPurpose::Read).await? else { return Ok(Scanned::Lacks) }",
            ("rtdb_tx::log_entry::decode(log.codec(), at, &frame, OpeningPurpose::OrderedReplay).await? else { return Ok(Scanned::Lacks) }",
             "rtdb_tx::log_entry::decode(log.codec(), at, &frame, OpeningPurpose::Read).await? else { return Ok(Scanned::Erasure) }"),
        )
        self.check_forbidden_replacements(
            "suspension", "seated writers expose no admit_writes mutator",
            "    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }",
            ("    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }\n"
             "    pub fn admit_writes() {}",),
        )

    def test_a_list_of_forks_misses_none(self):
        for law, original, mutant in (
            ("a fork judges its parent again once its edge is open, so a list of the parent's forks misses none",
             'self.require_fork_parent(&observed, Version(cut_position)).await?;', ''),
            ("a fork judges its parent again once its edge is open, so a list of the parent's forks misses none",
             'let observed = self.observe(parent).await?.ok_or_else(no_head)?;', 'let observed = cached;'),
            ("every judgment of a fork's parent refuses a cut that a restore took back",
             "let marker = line.version(Lsn(restore.frame))?.0;", "let marker = restore.frame;"),
            ("every judgment of a fork's parent refuses a cut that a restore took back",
             "if (UndoneSpan { cap: restore.target.position, marker }).contains(version.0) {", "if false {"),
            ("the judgment of a fork's parent reads its head afresh and refuses a suspended one",
             "observed.standing.writer_admission().require_unsuspended(&self.own.scope.db(db.0))", "Ok(())"),
            ("the judgment of a fork's parent reads its head afresh and refuses a suspended one",
             "self.require_fork_parent(&observed, Version(cut_position)).await?;", ""),
            ("a fork in one step refuses an ended parent unless its sealed cut is retained",
             "if self.retains_cut(observed, version).await? { return Ok(()); }", "return Ok(());"),
            ("the successor of a loss is refused once the lost database has ended",
             "        if standing.value.standing()?.is_ended() {\n            return Err(Anomaly::gone(format!(\"{lost} has ended\")));\n        }\n",
             ""),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "Act::Open => Told::Opened(self.open_edge(bearing).await?),", "Act::Open => Told::Opened(None),"),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "self.fork_root(parent.db(), db, *cut_position, *window, terms).await",
             "self.fork_root(parent.db(), db, 0, *window, terms).await"),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "BirthPlan::Forked { parent, .. } => Some(self.arm_fork_edge(parent.db(), db, false).await?),",
             "BirthPlan::Forked { .. } => None,"),
            ("a fork in one step opens its edge before its parent is judged, and so does the successor of a loss",
             "BirthPlan::LossSuccessor { lost, .. } => Some(self.arm_fork_edge(lost.db(), db, true).await?),",
             "BirthPlan::LossSuccessor { .. } => None,"),
            ("a fork lookup checks the parent edge and pending link before reading the child",
             " || observed.child_edit.is_some_and(|edit| edit.child == child)", ""),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_suspension_routes_retries_and_retires_the_observed_head(self):
        for law, original, replacement in (
            ("a retained retry outcome is returned before the lifecycle request drives again",
             "ReceiptAdmissionStep::Replay(outcome) => Ok(Some(outcome)),",
             "ReceiptAdmissionStep::Replay(_) => Err(unavailable()),"),
            ("the adapter renders every fresh or retained typed cell outcome for the requested verb",
             "let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n"
             "        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;\n"
             "        match self.desk.admit(caller, &key, now, cell_req).await {\n"
             "            Ok(outcome) => self.render_outcome(&outcome).await.unwrap_or_else(|e| Err(Refused::open(refusal(&e)))),",
             "let cell_req = LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n"
             "        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;\n"
             "        match self.desk.admit(caller, &key, now, cell_req).await {\n"
             "            Ok(_) =>  Err(unavailable()),"),
            ("a matching Resume retry reuses its selected keeper decision",
             "if &selected.order != order {",
             "if false {"),
            ("the suspend retry uses its register decision after reserving the key",
             "ReceiptAdmissionStep::Replay(outcome) => Ok(Some(outcome)),",
             "ReceiptAdmissionStep::Replay(_) => Ok(None),"),
            ("a terminal seal checks admission after rereading the head",
             "} = standing {\n        return Err(identity.refusal(cut, pool, cell));",
             "} = standing {\n        return Ok(());"),
            ("a verified park selects Resume before seating the exact successor",
             "resume_run::begin(found, looks)", "resume_run::begin(Found::Selected { version: 0 }, looks)"),
            ("a verified park selects Resume before seating the exact successor",
             "head.0, view.time_micros, expected_cut.position, expected_cut.time_micros",
             "head.0, view.time_micros, head.0, view.time_micros"),
            ("a verified park selects Resume before seating the exact successor",
             "writer_epoch: record.successor_epoch", "writer_epoch: seated.writer_epoch"),
            ("a matching prior suspension returns the original fence without another park",
             "self.suspend_outcome(db, identity, *cut, *fence_sealed)", "self.suspend_outcome(db, identity, *cut, None)"),
            ("suspend returns the original fence selected by the Park seal",
             "self.heads.kept_packet(db, sealed, Lsn(cut.head_position))", "self.heads.kept_packet(db, sealed, Lsn(0))"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        # A feed read of a peer that dropped its typed writer epoch would read outside its binding.
        for verb in ("feed_position", "pool_watch"):
            dispatch = (f"let backend = self.observations.directory(&admitted, body.writer_epoch)?;\n"
                        f"        self.observations.response(run(&admitted, self.verbs.{verb}(")
            self.check_rejected_replacements(
                "suspension", "Peer feed reads bind the writer epoch without waking a database", dispatch,
                (dispatch.replace("body.writer_epoch", "None"),))
        self.check_rejected_replacements(
            "suspension", "the directory executor opens the evidence route directly",
            "let heads = self.heads(&admitted, epoch)?;",
            ("self.at_writer(&admitted, &body.database, epoch).await?;\n        let heads = self.heads(&admitted, epoch)?;",))
        self.check_rejected_replacements(
            "suspension", "data directory reads go directly to their evidence route",
            ('let _controls = self.admit_controls(&admitted, request.metadata(), false)?;\n'
             '        let mut offered = '),
            (('let _controls = self.admit_controls(&admitted, request.metadata(), false)?;\n'
              '        self.heads(&Admitted::of(&request)?, None)?;\n'
              '        let mut offered = '),
             ('let _controls = self.admit_controls(&admitted, request.metadata(), false)?;\n'
              '        let mut offered = Default::default(); let _ = '),),
        )
        manifest = RULES / "suspension.json"
        forbid_check = next(
            check for check in json.loads(manifest.read_text())["checks"]
            if "the adapter does not persist or decode wire-encoded retry receipts" in check.get("forbid", {})
        )
        relative, = forbid_check["paths"]
        source = (ROOT / relative).read_text()
        anchor = "fn desk_refusal("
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
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "before.version(), expected_version, identity.database_id == db.0", "expected_version, expected_version, identity.database_id == db.0"),
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "parking_step::suspension_selected(before.version(), expected_version, identity.database_id == db.0)",
             "parking_step::suspension_selected(before.version(), expected_version, true)"),
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "before.standing.require_unquarantined(db)?;", ""),
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "suspend_writer_step(identity.writer_epoch, before.writer_epoch(), *retired_through)", "suspend_writer_step(identity.writer_epoch, identity.writer_epoch, 0)"),
            ("suspension is admitted only over its observed serving predecessor under an epoch that the verified step accepts",
             "SuspendWriter::Retired => Err(rtdb_writer::retired_suspension(", "SuspendWriter::Retired => Ok(()), _ => Err(rtdb_writer::retired_suspension("),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "self.suspension_cut(through, successor, end, sealed)?", "end.cut(through, successor)"),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "before.standing.suspend_at(identity.clone(), cut, sealed)?", "before.standing.suspend_at(identity.clone(), cut, None)?"),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "self.records.replace_standing(&self.cell, prior, next)", "self.records.replace_standing(&self.cell, &before.record, next)"),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "now.value.standing()? == *next, now.value.seats_as(&before.record.value)", "true, now.value.seats_as(&before.record.value)"),
            ("a parked head takes the suspension at its own cut with the exact seal and by one compare",
             "now.value.seats_as(&before.record.value)", "true"),
            ("the writer parks before the standing records its end and the selected suspension together",
             "standing.suspend_at((*identity).clone(), cut, *sealed).map(Some)", "Ok(Some(standing.clone()))"),
            ("the writer parks before the standing records its end and the selected suspension together",
             "!tenure::authorizes(standing_decision(*writer_epoch, standing)?, decision_now(&observed)?)", "false"),
            ("suspend returns the original fence selected by the Park seal",
             "self.settle_or_withdraw(db, &tenancy, Some(&identity)).await?;", ""),
            ("what another caller left on the head is ended before a Suspend, a Restore or a Drop reads it",
             "match self.finish_left_resume(db, tenancy).await {", "match Ok::<(), Anomaly>(()) {"),
            ("a Suspend and a Drop withdraw a Resume that nobody can finish, only while no writer was seated under it",
             "        match self.withdraw_left_resume(db, suspend).await {", "        match Ok::<bool, Anomaly>(false) {"),
            ("a Suspend and a Drop withdraw a Resume that nobody can finish, only while no writer was seated under it",
             "self.seal_withdrawal(db, version, next_standing)", "self.seal_withdrawal(db, 0, next_standing)"),
            ("a Suspend takes over the suspension of the Resume that it withdraws in the same write, as the verified step says",
             "Withdrawal::TakenOver => suspend.cloned(),", "Withdrawal::TakenOver => None,"),
            ("a Resume under another key finishes the pending one and is answered by it when the verified rule says so",
             "if view.standing.is_resuming_for_another(&order) {", "if false {"),
            ("a Resume under another key finishes the pending one and is answered by it when the verified rule says so",
             "|| completed.answers(db, suspension, expected_cut)", ""),
            ("the selected suspension begins and completes at the same parked cut",
             "suspending.step(StandingEvent::CompleteSuspend { identity, cut, fence_sealed }).map_err(StandingRefusal::into_anomaly)",
             "Ok(suspending)"),
            ("only the exact previous suspended cut advances erase verification and keeps the original fence",
             "erase_step(cut.parked(), held, expected_head.parked(), next_cut.parked(), writer_epoch, non_erase_at)",
             "erase_step(cut.parked(), held, cut.parked(), next_cut.parked(), writer_epoch, non_erase_at)"),
            ("only the exact previous suspended cut advances erase verification and keeps the original fence",
             "verified_through: next.verified,", "verified_through: next_cut.head_position,"),
            ("a verified park selects Resume before seating the exact successor",
             "let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, *fence, *fence_sealed).await?;",
             "let ResumeCut { cut, sealed } = self.heads.resume_cut(db, view.version, SuspensionCut { head_version: view.version, ..*fence }, *fence_sealed).await?;"),
            ("the writer parks before the standing records its end and the selected suspension together",
             "self.suspension_cut(through, successor, *record, *sealed)?", "record.cut(through, successor)"),
            ("the writer parks before the standing records its end and the selected suspension together",
             "self.commit_park(db, &judged, epoch, end, &change).await?", "self.commit_park(db, &judged, epoch, end, &ParkChange::Idle).await?"),
            ("the writer parks before the standing records its end and the selected suspension together",
             "self.records.vacate_standing(&self.cell, prior, ending.epoch, ending.end, next).await", "Ok(CasOutcome::Conflict)"),
            ("the version of a suspended cut is the one that its parker recorded, or else the one that the frame at it states",
             "Some(frame) => frame.cut.version(),", "Some(_) => Version(through.0),"),
            ("the version of a suspended cut is the one that its parker recorded, or else the one that the frame at it states",
             "return Ok(EndRecord { version: end.version, time_micros: end.time_micros, frame_digest });",
             "return Ok(EndRecord { version: Version(through.0), time_micros: end.time_micros, frame_digest });"),
            ("a suspended cut at log position zero is refused unless its version is zero too",
             "receipt_step::cut_proven(sealed.is_some(), at.0, end.version.0)", "receipt_step::cut_proven(sealed.is_some(), at.0, 0)"),
            ("a suspended cut at log position zero is refused unless its version is zero too",
             "Ok(end.cut(at, successor))", "Ok(end.cut(at, 0))"),
            ("a suspended cut at log position zero is refused unless its version is zero too",
             "let own = last.filter(|last| is_of_end(last.cursor().through().0, at.0)).map(KeptSeal::of);", "let own = last.map(KeptSeal::of);"),
            ("only the empty cut can dispense with a receipt",
             "sealed || (at == 0 && version == 0)", "sealed || at == 0"),
            ("only the empty cut can dispense with a receipt",
             "sealed || (at == 0 && version == 0)", "sealed || version == 0"),
            ("only the empty cut can dispense with a receipt",
             "    at > 0\n}", "    true\n}"),
            ("the receipt must end at the positive parked position",
             "    through > 0 && end == through\n}", "    end == through\n}"),
            ("the receipt must end at the positive parked position",
             "    through > 0 && end == through\n}", "    through > 0\n}"),
            ("suspend returns the original fence selected by the Park seal",
             "if held == *identity => Some((cut, sealed)),",
             "if held == *identity => Some((cut, None)),"),
            ("a suspended scan starts at or above the fence",
             "read_frontier::read_after(self.database.drop_limit()?.0, fence.at.0)", "self.database.drop_limit()?.0"),
            ("the first non erase remains sticky and prevents resume",
             "non_erase_at: next.non_erase,", "non_erase_at: non_erase_at,"),
            ("the first non erase remains sticky and prevents resume",
             "ResumeStep::NonErase(position) => Err(StandingRefusal::NonEraseObserved { position }),", "ResumeStep::NonErase(_) => Ok(0),"),
            ("a non erasure increments the incident metric and names its position",
             "Ok(Scanned::Commits(lsn)) => {", "Ok(Scanned::Commits(_)) => { let lsn = head;"),
            ("a non erasure increments the incident metric and names its position",
             'self.database.options.incidents.record(rtdb_observe::Incident::new(\n                    crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,\n                    crate::errors::SUSPENSION_NON_ERASE_RECORD.name,\n                    format!("The record at {} commits more than erasure under a suspension", lsn.0),\n                ).with_database(self.database.options.database.to_string()));', ""),
            ("the restore parks the admitted version before passing its successor to the seat",
             "stands_at(found, expected_version)", "stands_at(found, found)"),
            ("the restore parks the admitted version before passing its successor to the seat",
             "self.seats.restore(db, version, target, admitted, retry_digest)",
             "self.seats.restore(db, expected_version, target, admitted, retry_digest)"),
            ("the cold restore refuses a head changed since admission",
             "before.version() != version", "before.version() != before.version()"),
            ("the cold restore refuses a head changed since admission",
             "self.seat(db, version, Permit::Own)", "self.seat(db, self.observe(db).await?.ok_or_else(no_head)?.version(), Permit::Own)"),
            ("the restore rechecks standing and the last commit on the seated writer before submitting the cut",
             "admitted.covers(database, ends, last_commit.0)", "admitted.covers_scope(database, ends)"),
            ("the restore rechecks standing and the last commit on the seated writer before submitting the cut",
             "predecessor_epoch: before.writer_epoch()", "predecessor_epoch: epoch"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "standing", "a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
            "selected.verified_through, *verified_through,",
            ("selected.verified_through, selected.verified_through,",),
        )
        self.check_rejected_replacements(
            "standing", "a resume completes only with a writer epoch above the retired ones",
            "if !next_step::completes(successor_epoch, selected.successor_from)",
            ("if !next_step::completes(successor_epoch, *retired_through)", "if false"),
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
             "self.database.seat.records_read = frontier;", "self.database.seat.records_read = through.0;"),
            ("a decided suspension limits drop to the read head or the existing floor",
             "read_frontier::drop_limit(self.seat.records_read, self.require_prefix()?.floor.0)",
             "read_frontier::drop_limit(self.seat.records_read, self.require_prefix()?.head.0)"),
            ("a rolled segment is released only when its reading found erasure",
             "read_frontier::release(reading, self.database.seat.records_read, through.0)",
             "read_frontier::release(reading, 0, through.0)"),
            ("a rolled segment that a suspended writer keeps is judged against the deadline of an open erase",
             "self.database.write_view().page_kept_records(through).await", "Ok(())"),
            ("a park over an unread suspended tail is judged against the deadline of an open erase",
             "                self.page_kept_records(end).await?;\n", ""),
            ("kept suspended records raise their incident through the reclaim port on keeper time",
             "let time = Arc::clone(self.database.log());", "let time = Arc::clone(other.log());"),
            ("kept suspended records raise their incident through the reclaim port on keeper time",
             "        self.database.options.reclaim.page_kept_suspension(&time, self.database.options.database, end.0, erase_by).await;\n", ""),
            ("a park refuses a suspended tail it could not read",
             "read_frontier::park(self.read_suspended(end).await?)", "read_frontier::park(None)"),
            ("a park refuses a suspended tail it could not read",
             "Park::Seal(position) => Ok(position),", "Park::Seal(_) => Ok(None),"),
            ("a park refuses a suspended tail it could not read",
             "                Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,", "                return Ok(None);\n                Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,"),
            ("a drop reads the rolled segments of a suspended writer before it takes the release limit",
             "        self.database.seat_lifecycle().release_read_records(cursor.through()).await?;\n", ""),
            ("a drop reads the rolled segments of a suspended writer before it takes the release limit",
             "drop_scope::within_limit(cursor.through().0, self.database.drop_limit()?.0)", "true"),
            ("a drop reads the rolled segments of a suspended writer before it takes the release limit",
             "packet.verify(self.log.as_ref()).map(Some)", "Ok(Some(unchecked))"),
            ("the release limit includes only whole packets through the read frontier",
             "-> bool { through <= limit }", "-> bool { through >= limit }"),
            ("the release limit includes only whole packets through the read frontier",
             "-> bool { last == through }", "-> bool { last >= through }"),
            ("retirement skips the empty parked prefix",
             "if through == 0 { None } else { Some(through) }", "Some(through)"),
            ("a trim packet has a positive first position and a checked nonempty range",
             "if first == 0 { None } else { first.checked_add(index) }", "first.checked_add(index)"),
            ("the verified trim cursor must end at the packet's last position in its database",
             "    last == through && same_database\n}", "    same_database\n}"),
            ("trim uses the verified cursor of the nonempty committed packet",
             "adapter_step::packet_last(first.0, count, one_database)", "Some(0)"),
            ("trim uses the verified cursor of the nonempty committed packet",
             "if !adapter_step::packet_cursor(self.last.0, cursor.through().0, self.database == cursor.database()) {",
             "if false {"),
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
        law = "only resolution and erasing router changes have the kernel erasure kind"
        for original, replacement in (
            ("Self::Write(_) => RequestKind::Write,", "Self::Write(_) => RequestKind::Erasure,"),
            ("Self::Resolve(_) => RequestKind::Erasure,", "Self::Resolve(_) => RequestKind::Write,"),
            ("if router.erases() => RequestKind::Erasure", "if !router.erases() => RequestKind::Erasure"),
            ("Self::RouterCalibration(_) => RequestKind::Write", "Self::RouterCalibration(_) => RequestKind::Erasure"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_suspension_keeps_the_kind_of_every_recorded_effect(self):
        law = "the append guard checks the exact recorded effect kind"
        for kind in ("Put", "Delete", "DeletePlaced", "Erase", "EraseIid", "EraseVersions", "FamilyErase",
                     "RowsOwed", "CountGroup", "CensusIndex", "FoldExpired", "Place"):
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
             "            if page.is_ok() {\n",
             "            if true {\n"),
            ("changes check the writer scope before polling and after capturing the page",
             "async fn interest_scope_after_snapshot(&self, snapshot: bijection_effects::Tick)",
             "async fn interest_scope_after_snapshot(&self, snapshot: std::time::Instant)"),
            ("changes check the writer scope before polling and after capturing the page",
             'match request.interests.check_authorities(self.opened.wall.now(), |call| call.check_interest_after_snapshot(snapshot)).await {',
             'match request.interests.check_authorities(self.opened.wall.now(), |call| call.check_read_access()).await {'),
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
             "if tx.metadata().has_non_staging_edits() {\n        return true;", "if false {\n        return true;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_an_append_that_names_claimed_objects_needs_a_claim_that_stands(self):
        law = "a group that names claimed objects is sent and told only while no claim on them can have ended"
        for original, mutant in (
            ("if watch.holds() { Ok(watch) } else { Err(missed_deadline()) }", "Ok(watch)"),
            ("if self.claim.as_ref().is_some_and(|claim| !claim.holds()) {", "if false {"),
            (".is_some_and(|passed| claim_holds(self.upper.0, passed, self.end.0))", ".is_some()"),
            ("desk_step::earliest_step(held, frame.write.claim_end.map(|end| end.0))", "held"),
        ):
            self.check_rejected_replacements("group-commit", law, original, (mutant,))

    def test_a_log_is_given_up_before_anything_of_it_goes(self):
        given_up = "a log is given up on its row before a key or a record goes, and only as far as the root and the archive both cover"
        for law, original, mutant in (
            (given_up, 'let row = self.request_trim(basis, accounted).await?;', 'let row = self.log_retirement(cursor.database().uuid()).await?;'),
            (given_up, 'if !accounted.covers(database, through) { return Err(malformed_retirement()); }', ''),
            (given_up, 'row.requested, cursor.through().0) {', 'row.requested, row.requested) {'),
            ('a log counts as trimmed only once Logkeeper answers the root of this trim',
             'let through = step::trim_receipt_step(installed.cursor() == cursor, installed.digest(), basis.digest(), cursor.through().0)\n            .ok_or_else(malformed_retirement)?;', 'let through = cursor.through().0;'),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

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
            ("if !submission.applied_ops().is_some_and(rtdb_query::submit::erases_only) { return None; }",
             "if !rtdb_query::submit::erases_only(submission.kept_ops()) { return None; }"),
            # or any submit derives.
            ("if !submission.applied_ops().is_some_and(rtdb_query::submit::erases_only) { return None; }", "let _ = submission;"),
            # Held copies derived without a hold.
            # Every put in an erase-only record is derived, whatever its table.
            ("log_entry_step::erasure_write(bound, put, derived.contains(table))", "log_entry_step::erasure_write(bound, put, true)"),
            # A member's resolution and a removal of unfinished copies post the changes of the rows that they erase. A record of
            # copies ahead of their erase derives those. Any other order of the database derives nothing.
            ('Effect::FamilyErase { .. } => Some(posted_changes(effects)),', 'Effect::FamilyErase { .. } => None,'),
            ("            _ => None,\n        }),\n    }\n}\n\nfn derived_write", "            _ => Some(posted_changes(effects)),\n        }),\n    }\n}\n\nfn derived_write"),
            # The defect: no put is ever derived, so the backstop refuses the erase's change entries and held copies.
            ("log_entry_step::independent_commit(commits, derived)",
             "log_entry_step::independent_commit(commits, false)"),
            # A router state write is erase work only when it taints the very model this record erases.
            ("log_entry_step::removed_model_taint(taint, matched)", "taint"),
            ("log_entry_step::removed_model_taint(taint, matched)", "matched"),
            (".filter(|effect| !router_taint(effect, &models))", ".filter(|_| true)"),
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
            ("if log_entry_step::beyond_erasure(batch_beyond, record_beyond, structural) {", "if log_entry_step::beyond_erasure(batch_beyond, false, structural) {"),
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
            ("erase_only_refusal(seated.grant, &self.log().scope.db(db.0))", "None::<Anomaly>"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "request admission preserves the suspended refusal for every use except erasure",
            "return attachment.erase_only.clone().map(Err),", ("return None,",),
        )
        law = "ingress answers a held erase-only seat's suspended refusal, never NotHere"
        for original, replacement in (
            ("wake, WakeKind::Demand, not_held, rtdb_writer::adapter_submit::not_seat,",
             "wake, WakeKind::Demand, rtdb_writer::adapter_submit::not_seat, not_held,"),
            ("self.residency.use_holding_for(db_id, kind)?", "self.residency.use_holding_for(db_id, kind).ok().flatten()"),
            ("self.residency.use_holding_for(db_id, kind)?", "self.residency.use_holding_for(db_id, WakeKind::Demand)?"),
            ("self.residency.wake_until(db_id, wake, budget).await?", "self.residency.wake_until(db_id, wake, budget).await.map_err(|_| unavailable())?"),
            ("local_writer(db_id, hold.ok_or_else(unavailable)?)",
             "local_writer(db_id, self.residency.use_holding_for(db_id, WakeKind::Demand).ok().flatten().ok_or_else(unavailable)?)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_a_suspended_submit_exchange_wakes_for_erasure_only_on_an_erase_only_first_submit(self):
        law = 'a suspended database wakes for erasure only on an erase-only submit'
        for original, replacement in (
            # A write submit wakes a suspended database: every session opens as one that only erases;
            ("match self.writer(&admitted, &name, writer_epoch, opens).await? {",
             "match self.writer(&admitted, &name, writer_epoch, WriterVerb::Submit { writes: false }).await? {"),
            # or an erase status bound to a writer epoch wakes for erasure, or one under the database's own authority
            # does not.
            ('verb: WriterVerb::EraseStatus { at_epoch: false },',
             'verb: WriterVerb::EraseStatus { at_epoch: true },'),
            # The session binds a later submit's database, or the submit read ahead is lost, here or on the relay.
            ("let (name, writer_epoch) = (first.database.clone(), asked.copied());",
             "let (name, writer_epoch) = (String::new(), asked.copied());"),
            ("let (name, writer_epoch) = (first.database.clone(), asked.copied());",
             "let (name, writer_epoch) = (first.database.clone(), None);"),
            ('self.local_batch(&admitted, call, first_decoded, deadline).await', 'self.local_batch(&admitted, call, DecodedSubmit::decode(&v1::TransactRequest::default(), 0, admitted.memory())?, deadline).await'),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "a writer is asked again only as the verified step answers for its refusal"
        for original, replacement in (
            # Any refusal, or a call at a writer epoch, wakes for erasure;
            ("error.has_detail(public::SUSPENDED), writer_epoch.is_some(),",
             "true, writer_epoch.is_some(),"),
            ("error.has_detail(public::SUSPENDED), writer_epoch.is_some(),",
             "error.has_detail(public::SUSPENDED), false,"),
            # or the refusal stands even for an erase-only submit.
            ("target = ingress.writer(name, admitted.principal(), admitted.origin(), purpose).await;", "let _ = purpose;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "the wake and the writer classify erasure from the same decoded first frame"
        for original, replacement in (
            ("let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) };",
             "let opens = WriterVerb::Submit { writes: rights.contains(Right::Write) || first.mutations.is_empty() };"),
            # or reads the frame some other way than the writer's lowering.
            ("let first_decoded = DecodedSubmit::decode(&first, first_wire_bytes, admitted.memory())?;",
             "let first_decoded = DecodedSubmit::decode(&SubmitRequest::default(), first_wire_bytes, admitted.memory())?;"),
            ('self.local_batch(&admitted, call, first_decoded, deadline).await',
             'self.local_batch(&admitted, call, DecodedSubmit::decode(&v1::TransactRequest::default(), 0, admitted.memory())?, deadline).await'),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "the writer lowers a submit's branches as the wake lowers them",
            "let ops = decode_ops(request, &rows)?;",
            ("let ops = Vec::new();",),
        )
        self.check_rejected_replacements(
            "suspension", "the writer lowers a submit's branches as the wake lowers them",
            "rtdb_query::submit::erases_only(&plan.ops)",
            ("!plan.ops.is_empty() && plan.ops.iter().all(|op| matches!(op, tx::Mutation::Erase(_)))",),
        )
        self.check_rejected_replacements(
            "suspension", "the hosted writer orders the same transaction that the suspended wake can classify",
            'let (expected_incarnation, mut submit) = transaction.bind(writer.db_log);',
            ('let (expected_incarnation, mut submit) = transaction.bind(rtdb_storage_encoding::coord::LogId::from_bytes([0; 32]));',),
        )

    def test_scoped_delivery_checks_the_captured_page_with_the_conservative_lease(self):
        for shell, law, original, replacement in (
            ("suspension", "reads check the writer scope after capturing each chunk",
             "ReadScope::Captured(at) => self.bound_scope_after_snapshot(at).await", "ReadScope::Captured(_) => self.bound_scope().await"),
            ("suspension", "changes check the writer scope before polling and after capturing the page",
             'let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;\n'
             '        let snapshot = self.opened.monotonic.now();\n',
             'let snapshot = self.opened.monotonic.now();\n'
             '        let (advances, invalid) = self.witness_advances(request.interests, witness_head, request.witness_after.unwrap_or(request.after)).await;\n'),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "let admission = self.seat.admission.suspension;",
             "let admission = WriterAdmission::Serving { retired_through: 0 };"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "drop(self.db_log.led_now().await?);", ""),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "scope_step::pool_allowed(pool.map(|name| name == place.pool.name.as_str()))", "true"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "admission.require_scope_for(place, current, writer_epoch, kind)?;",
             "admission.require_scope_for(place, writer_epoch, writer_epoch, kind)?;"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "self.require_live_seat()?;", ""),
            ("scoped-delivery", "holding batches closes admission before returning the opening",
             "admits: Admits::NothingWhileParking, seated", "admits: Admits::Batches, seated"),
            ("scoped-delivery", "both parking entry points pass through the batch hold",
             "self.hold_batches().map(|opened| opened.at)", "None"),
            ("scoped-delivery", "both parking entry points pass through the batch hold",
             "self.database.seat.phase.begin_parking()", "Ok(Lsn(0))"),
            ("scoped-delivery", "parking holds admission before relinquishing the log and withdraws on an unknown result",
             "let opened = self.begin_parking()?;", "let opened = Lsn(0);"),
            ("scoped-delivery", "parking holds admission before relinquishing the log and withdraws on an unknown result",
             "self.withdraw().await;\n        parked.map_err(MutationError::anomaly)?;", "parked.map_err(MutationError::anomaly)?;\n        self.withdraw().await;"),
            ("scoped-delivery", "parking holds admission before relinquishing the log and withdraws on an unknown result",
             "seat.park(end.through, stored.image.digest())", "seat.park(opened, stored.image.digest())"),
            ("scoped-delivery", "a move checks the parked standing before recording departure at its cut",
             "self.park(db).await?;", ""),
            ("scoped-delivery", "a move checks the parked standing before recording departure at its cut",
             "parked.is_parked(), parked.standing == observed.standing", "true, parked.standing == observed.standing"),
            ("scoped-delivery", "a move checks the parked standing before recording departure at its cut",
             "begin_move(&self.cell, &parked.record, order_of(guard, through.0))", "begin_move(&self.cell, &parked.record, order_of(guard, 0))"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published refusal of versions first",
             "let admitted = Self::bind_read_role(admitted, &request)?;", ""),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published refusal of versions first",
             "peer_read_index(admitted.origin().relayed, &request_metadata, &request)?;", "None;"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published refusal of versions first",
             "request.describes || request.records_all_place_series()", "request.describes"),
            ("scoped-delivery", "read placement keeps the certified seat and peer index and checks the published refusal of versions first",
             "if let Some(status) = version_status.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {",
             "if let Some(status) = None {"),
            ("scoped-delivery", 'the first page binds its checked view and the opening page keeps the announced ceiling',
             'read_handoff(first_view, read_reply_kind(&first))', "read_handoff(None, read_reply_kind(&first))"),
            ("scoped-delivery", 'the first page binds its checked view and the opening page keeps the announced ceiling',
             "opening_ceiling(opening, announced.ceiling_us())", "opening_ceiling(opening, None)"),
            ("scoped-delivery", 'the first page binds its checked view and the opening page keeps the announced ceiling',
             "page.witnessed_hi_micros = Some(hi);", "page.witnessed_hi_micros = Some(0);"),
            ("scoped-delivery", 'the read handoff checks each page before it leaves',
             "read_handoff(view, read_reply_kind(&reply))", "read_handoff(view, ReplyKind::Refusal)"),
            ("scoped-delivery", 'the read handoff checks each page before it leaves',
             'service.check_page(&self.admitted, &self.release, view.as_ref()).await?;\n'
             '                self.trace_page(&reply);',
             "self.trace_page(&reply);"),
            ("certified-read-index", "certified delivery checks live database access before handing off pages",
             '"The caller cannot read this page"))?;\n        self.check_read(admitted, call.database())', '"The caller cannot read this page"))'),
            ("scoped-delivery", 'the read handoff checks each page before it leaves',
             'service.check_page(&self.admitted, &self.release, view.as_ref()).await?;\n            // With zero',
             "// With zero"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_dedicated_turn_stock_order_and_checkpoint_controls(self):
        for law, original, mutants in (
            ('a dedicated grant is booked beside every turn without a recorded end and its exact lease is recorded (P11)',
             'lease_micros: grant.lease_micros,',
             ('lease_micros: 1,',
              'lease_micros: limits.attempt_lease_micros.get(),')),
            ("a local ordering snapshot is kept when its book or redemptions are present even without placement",
             "reservation_step::empty_book(self.through_sequence, self.reservation_fence.is_some())", ("self.reservations.is_empty()",)),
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
            ("checkpointed redemptions restore the recorded lease and an end removes its named turn",
             "turn.lease_micros = Some(lease_micros);", ("",)),
            ("checkpointed redemptions restore the recorded lease and an end removes its named turn",
             "lease_micros: Some(receipt.lease_micros),", ("lease_micros: Some(0),",)),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "listed::every(snapshot.redemptions, ", ("listed::every(Vec::new(), ",)),
            ("a requester's deadline is the book's, which only shortens the turn (SHARD-v2 R40)",
             'book.reserve(basis.database_id(), incarnation, conflict, started.max(now), deadline, limits)',
             ('book.reserve(basis.database_id(), incarnation, conflict, deadline, deadline, limits)',)),
        ):
            self.check_rejected_replacements("reservation-order", law, original, mutants)

    def test_hosted_reservation_evidence_comes_from_the_deciding_conflict(self):
        shell = "reservation-order"
        for law, original, replacement in (
            ("checkpointed redemptions restore the recorded lease and an end removes its named turn",
             "turn.lease_micros = Some(lease_micros);", ""),
            ("A conflict decided below an erase the head reflects records only a widened footprint",
             "if head.reflects_erase_above(deciding.predecessor) { rtdb_tx::reservation::widen(conflict) } else { conflict }", "conflict"),
            ("A widened footprint holds every table and every section the original depends on",
             "TableName::new(&section.table.schema, &section.table.table)))", "None))"),
            ("A widened footprint holds every table and every section the original depends on",
             "BTreeSet::from_iter(sections));", "BTreeSet::from_iter(sections.into_iter().take(1)));"),
            ("A projection names every registry, partition and ranged section it reads",
             "Self::Membership(membership) => (Some(&membership.section), None),", "Self::Membership(_) => (None, None),"),
            ("A projection names every registry, partition and ranged section it reads",
             "Self::Partitioned(partitions) => (None, Some(partitions)),", "Self::Partitioned(_) => (None, None),"),
            ("A projection names every registry, partition and ranged section it reads",
             "Self::Summary(key, _) => (Some(key), None),", "Self::Summary(key, _) => (None, None),"),
            ("Widening a witness visits the sections of every projection",
             "self.projections.iter().flat_map(|part| part.sections.keys())",
             "self.projections.iter().take(1).flat_map(|part| part.sections.keys())"),
            ("A widened footprint holds every table and every section the original depends on",
             "rows.chain(entries).collect()", "rows.collect()"),
            ("Redemption records the lapsed turns before its grant",
             "unrecorded.into_iter().map(lapsed).collect();", "unrecorded.into_iter().take(1).map(lapsed).collect();"),
            ("Every stored turn that ended is recorded, however many",
             "for turns in turns.chunks(group) {", "if let Some(turns) = turns.chunks(group).next() {"),
            ("A turn has ended at its lapse or under a later restore",
             "!standing::stands(*sequence, turn.lapse, now, incarnation)).map(", "turn.lapse <= now.0).map("),
            ("A head checkpoint opens past every lapsed turn",
             "self.database.record_lapsed_turns(writer_epoch).await?;\n        self.stand_on_a_proof(writer_epoch).await", "self.stand_on_a_proof(writer_epoch).await"),
            ("A quiet writer replaces a root that holds a lapsed turn",
             "if flushed.is_none() && self.database.root_holds_lapsed_turn()? {", "if false {"),
            ("checkpointed redemptions restore the recorded lease and an end removes its named turn",
             "Arc::make_mut(&mut self.reservations).remove(&sequence);", "Arc::make_mut(&mut self.reservations).clear();"),
            ("the local order compares the candidate before taking the grant and discards a deferred candidate",
             "order_local_candidate(&candidate, reservation, &reads, &head)?;",
             "let _ = order_local_candidate(&candidate, reservation, &reads, &head);"),
            ("the local order compares the candidate before taking the grant and discards a deferred candidate",
             ("drop(reads);\n"
              "                let admission = admission.finish_staged(candidate.write().retained_batch_bytes())?;"), "drop(reads);"),
            ("the reservation lapse is exclusive at the candidate's ordered time",
             "member_step::reservation_expired(candidate.cut().system_time.0, check.lapse.map(|end| end.0))", "false"),
            ("the local decision checks the turn and judges the candidate before taking the grant",
             "            checked.as_ref(),\n            &kernel,\n            context,\n            None,\n            Preparation::Pinned,",
             "            None,\n            &kernel,\n            context,\n            None,\n            Preparation::Pinned,"),
            ("the local decision checks the turn and judges the candidate before taking the grant",
             "let mut planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read)?",
             "let mut planned = stage_ordered(writer, decision, other_grant, writer_epoch, stream, family_mask_read)?"),
            ("the local grant ends in the same frame and bounds its append",
             "write.admit_before = Some(ticket.lapse());", ""),
            ("a deferred hosted submission orders again after progress or the blocking lapse",
             "RefusalAction::Wait => self.reorder(reordering, applied, error).await?,",
             "RefusalAction::Wait => return Ok(Attempt::Answered(Err(error))),"),
            ("a deferred hosted submission orders again after progress or the blocking lapse",
             "result = applied.local_changed() => if result.is_err() { return Err(expired) },", ""),
            ("a deferred hosted submission orders again after progress or the blocking lapse",
             "park_step::reservation_wait_micros(until, wall)", "park_step::reservation_wait_micros(wall, until)"),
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
             "TicketCheck::Disabled => return Err(rtdb_tx_contract::reservation::reservation_refused(Refusal::Disabled)),",
             "TicketCheck::Disabled => return Ok(()),"),
            ("a conflict from a prior incarnation cannot replay its reservation grant",
             'if !turns_step::current_conflict(conflict.incarnation(), ', 'if !turns_step::current_conflict(incarnation, '),
            ("a conflict from a prior incarnation cannot replay its reservation grant",
             'rtdb_tx_contract::reservation::reservation_restored(basis.database_id(), mark.at, mark.position, Some(mark.cap.0)),',
             'rtdb_tx_contract::reservation::reservation_refused(Refusal::InvalidTicket),'),
            ("a hosted Submit compares its retained receipt before fresh ticket admission",
             "self.database.require_keyed_turn(turn)?;", ""),
            ("a fresh Publish is prepared only under an admitted order and turn",
             "self.require_keyed_turn(&turn).map_err(Anomaly::with_prior_use_unknown)?;", ""),
            ("the single-log book considers only current-incarnation reservations",
             "|(sequence, turn)| standing::stands(*sequence, turn.lapse, now, incarnation)", "|(_, turn)| turn.lapse > now.0"),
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
             "Ok(Receipt { reservation_guard, ..receipt })", "Ok(receipt)"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "Arc::make_mut(&mut self.reservation_redemptions).insert(conflict, receipt)", "None::<ReservationRedemption>"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "self.reservation_redemptions.get(conflict)", "None"),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "listed::every(snapshot.redemptions, ", "listed::every(Vec::new(), "),
            ("a redeemed conflict keeps its first grant even after the turn ends and the checkpoint reopens",
             "reservation_step::retain_receipt(conflict.predecessor, closed) || turns.contains_key(&receipt.sequence);",
             "reservation_step::retain_receipt(conflict.predecessor, closed);"),
            ("A grant that a root could not carry is refused",
             "if next.snapshot_bytes() > MAX_SNAPSHOT_BYTES {", "if false {"),
            ("a new root passes a page name whose unit no key opens",
             "may_skip_name(RootWrite::Published, &error)", "may_skip_name(RootWrite::Fresh, &error)"),
            ("a new root passes a page name whose unit no key opens",
             "may_skip_name(RootWrite::Fresh, &error)", "may_skip_name(RootWrite::Published, &error)"),
            ("a new root passes a page name whose unit no key opens",
             "refusal.code.is(&rtdb_unit_contract::error::IMMUTABLE_OBJECT_CONFLICT)", "false"),
            ("a new root passes a page name whose unit no key opens",
             "Err(error) if may_skip_name(RootWrite::Published, &error) => Ok(None),", "Err(error) => Ok(None),"),
            ("Every root is read back before a page of it is stored",
             "    catalog.require_openable()?;\n    let mut candidate", "    let mut candidate"),
            ("Every root is read back before a page of it is stored",
             "    catalog.require_openable()?;\n    match write_candidate(", "    match write_candidate("),
            ("The writer folds its records before it appends them",
             'judged = Self::fold_conflict_lapses(&head.meta, &records)?;', "let _ = record;"),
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
             "book.resume_above(register.issued_floor());", ("book.resume_above(0);",)),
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
             "TicketStatus::Restored(mark) => Err(rtdb_tx_contract::reservation::reservation_restored(",
             ("TicketStatus::Restored(mark) => Err(rtdb_value::error::Anomaly::cut_undone(",)),
            ("a ticket of the database this one succeeded is refused reservation-succeeded naming the successor and the cut (SHARD-v2 R60 §3)",
             "TicketStatus::Succeeded(succession) => Err(rtdb_tx_contract::reservation::reservation_succeeded(succession)),",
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
             "let fence = book.fenced_through();", ("let fence = None;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_shared_admission_refuses_fresh_dedicated_turn_requests(self):
        shell = "reservation-order"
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

            ("the writer queues a Publish with its turn and orders it again after a deferral (SHARD-v2 R40)",
             "turn: turn.clone(), require_turn_support,", ("turn: Default::default(), require_turn_support,",)),
            ("the writer queues a Publish with its turn and orders it again after a deferral (SHARD-v2 R40)",
             "if let super::Attempt::Answered(result) = self.finish_attempt(\n"
             "                result, &mut reordering, &mut applied, &looked_up,\n"
             "            ).await? {\n                return result;\n            }",
             ("return result;",)),
            ("the writer decides a Publish under the turn it queued (SHARD-v2 R40)",
             "db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, turn, require_turn_support, Some(looked_up))",
             ("db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, Default::default(), require_turn_support, Some(looked_up))",)),
            ("the writer decides a Publish under the turn it queued (SHARD-v2 R40)",
             "db.write_view().submit_packet(receipt, requirement)", ("db.write_view().submit_packet(receipt, CommitRequirement::Standard)",)),
            ("a single-log Publish is decided under its turn, as a submission is (SHARD-v2 R40)",
             ".await\n            .with_turn(turn);", (".await;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_scoped_restore_encodes_the_checked_cut(self):
        law = "the scoped marker records the checked cut proof"
        for original, mutant in (
            ("(self.recorded, self.proof) = history.exact_restore_cut(*to).await?;",
             "(self.recorded, _) = history.exact_restore_cut(*to).await?;"),
            ("cut_time_micros: recorded.map(|time| time.0)", "cut_time_micros: None"),
            ("proof: Some(proof.ok_or_else(invalid_restore)?)", "proof: None"),
            ("step::source_end(at_lsn.0).ok_or_else(invalid_restore)?", "through.0"),
            ("scope_change: restore.scope_change.clone()", "scope_change: None"),
            ("Framed::encode(&restored_section)?", "Framed::encode(&census_section)?"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (mutant,))

    def test_restore_order(self):
        for shell, law, original, mutants in (
            ('restore-order', 'the time and scoped requests enter the same rewind with their own order',
             'self.rewind(Order::Cut { to, scope })', ('self.rewind(Order::AsOf(Timestamp::MIN))',)),
            ('restore-order', 'only an exact order at the head advances it before the rewind judges the cut',
             'let writer_epoch = self.prepare_rewind(&order).await?;', ('let writer_epoch = self.database.authority()?;',)),
            ('restore-order', 'only an exact order at the head advances it before the rewind judges the cut',
             'at_restore_head(Version(to.position))?', ('at_restore_head(Version(0))?',)),
            ('restore-order', 'only an exact order at the head advances it before the rewind judges the cut',
             'rewind_run::Point::Unchanged => return Ok(Rewound::Unchanged),',
             ('rewind_run::Point::Unchanged => (0, Lsn(1)),',)),
            ('restore-order', 'the marker carries the ordered position and the registered root through the append',
             'rewind_run::Point::Back { position, at } => (position, Lsn(at))',
             ('rewind_run::Point::Back { position, at } => (position.saturating_sub(1), Lsn(at))',)),
            ('restore-order', 'the marker carries the ordered position and the registered root through the append',
             'position, cap: point.cap,', ('position: position.saturating_sub(1), cap: point.cap,',)),
            ('restore-order', 'the marker carries the ordered position and the registered root through the append',
             'let through = if scope_change.is_some()', ('let through = if scope_change.is_none()',)),
            ('restore-order', 'the marker carries the ordered position and the registered root through the append',
             '                through.0\n            };', ('                at_lsn.0\n            };',)),
            ('restore-order', 'the rewind checks the cap, flushed root, surviving basis and next position on the live writer',
             'let frontier = state.transactions.head().cut().basis.version();', ('let frontier = state.stream.version(state.head)?;',)),
            ('restore-order', 'the rewind checks the cap, flushed root, surviving basis and next position on the live writer',
             'require_kept_basis(floor.position, position)?;', ('',)),
            ('restore-order', 'the rewind checks the cap, flushed root, surviving basis and next position on the live writer',
             'local_retained_root_covering(frontier)', ('local_retained_root_covering(Version(0))',)),
            ('restore-order', 'both restore routes order against the head that they meet',
             'selected.cut().version()', ('Version(floor.position)',)),
            ('restore-order', 'both restore routes order against the head that they meet',
             'history.ordered_restore(version, true)?', ('history.ordered_restore(Version(0), true)?',)),
            ('restore-order', 'both restore routes order against the head that they meet',
             'order_step::ordered(cut.0, self.restore_head()?.0, rooted)',
             ('order_step::ordered(cut.0, self.restore_head()?.0, true)',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_bounded_replay_and_exact_release(self):
        reopen = "trimmed replay reopens only on a newer bounded root of the same stream"
        release = "replay refuses until the applied position reaches the selected end"
        scan = "continued replay checks its next position before decoding"
        for law, original, mutant in (
            (reopen, "state.stream_fixed.then_some(state.stream)", "None"),
            (reopen, "Self::reopen_after_stop(state, log, codec, catalogs, receipt_retention, end, error, collected)",
             "Self::reopen_after_stop(state, log, codec, catalogs, receipt_retention, end, error, true)"),
            (reopen, "if !replay_step::opening_advances(state.opened.0, newer.opened.0) {", "if false {"),
            (reopen, "if collected && !replay_step::opening_advances(state.opened.0, newer.opened.0)", "if collected"),
            (reopen, "if !replay_order::admits_checkpoint(through.0, end.0) {\n            return Ok(None);",
             "if false {\n            return Ok(None);"),
            (reopen, "stream.check_aligned(state.head, state.version_at(state.head)?)?; }\n        Ok(Some(state))",
             "}\n        Ok(Some(state))"),
            (release, "let collected = rtdb_fold_persisted::errors::is_collected_root_page(&error);", "let collected = true;"),
            (release, "(trimmed(floor), false)", "(trimmed(floor), true)"),
            (reopen, "if !replay_order::admits_checkpoint(through.0, end.0) {\n            return Err(trimmed(",
             "if false {\n            return Err(trimmed("),
            (reopen, "after_trim(unread.0, verify.map(|at| at.0), end.0, floor.0)", "after_trim(unread.0, None, end.0, floor.0)"),
            (release, "state.finish_read(end, verify.is_some())", "state.finish_read(end, false)"),
            (release, "ReplayError::extension(state, at, end, kind)", "ReplayError::extension(state, end, end, kind)"),
            (release, "replay_order::resume(self.head.0, end.0, pending_anchor)", "replay_order::Resume::Current"),
            (scan, "replay_step::read_position(next.0, at.0)", "true"),
            (scan, "let mut retries = 0;", "let mut retries = 1;"),
            (scan, "matches!(refusal, StorageRefusal::Fenced)", "true"),
            (scan, "matches!(stop, WarmStop::Trimmed(_))", "false"),
            (scan, "Self::yield_once().await;", ""),
            (scan, "*stream = None;", ""),
            (scan, "next_frame(frames, next, StorageRefusal::Transient)", "next_frame(frames, end, StorageRefusal::Transient)"),
            (scan, "self.apply_frame(LogView { log, codec }, next, &frame)", "self.apply_frame(LogView { log, codec }, end, &frame)"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (mutant,))

    def test_installed_fork_basis(self):
        law = "the installed root supplies the fork basis and the first frame checks it"
        for original, mutants in (
            ("RegisteredForkBirth::require(", ("RegisteredForkBirth::unchecked(",)),
            ("state.pending_fork = Some(ForkedBirth::new(database.into(), origin, fork.terms)?);", ("state.pending_fork = None;",)),
            ("if entry.fork != self.pending_fork", ("if false",)),
            ("control_order::opens_fork(self.root.is_some(), self.head.0, lsn.0)", ("true", "false")),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_r87_checked_cutover_finishes_roots_and_floor(self):
        for shell, law, original, mutant in (
            ("reader-refuses-below-cutover-floor", "The sealed read floor includes the checked reader boundary",
             "pinned.position, pinned.time_micros, view.admission().floor_in_force(),", "pinned.position, pinned.time_micros, 0,"),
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
             "let selection = self.fork_cut(registered.at_cut(&parent)?, from, ceiling).await?;",
             (("let selection = match self.fork_cut(registered.at_cut(&parent)?, from, ceiling).await {\n"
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
             ('rtdb_fold_persisted::durable_roots::born_object('),
             (('rtdb_fold_persisted::durable_roots::birth_object('),)),
            ("a failed birth closes only the edge its own attempt opened",
             "Ok(_) => { let _ = self.registers.timers().clear(&edge.marker).await; }",
             ("Ok(_) => {}",)),
        ):
            self.check_rejected_replacements("shard-lifecycle-guard", law, original, mutants)

    def test_a_loaded_mirror_is_exact_only_at_the_position_it_opened(self):
        for law, original, mutants in (
            ("writer activation follows replay and an epoch check",
             "through: lease.through.0, preloaded: ledgers_preloaded, founder }",
             ("through: opened.0, preloaded: ledgers_preloaded, founder }",
              "through: lease.through.0, preloaded: ledgers_preloaded, founder: true }")),
            ("writer activation follows replay and an epoch check",
             "if !opening_step::preload_at_root(lease.through.0, lease.root.through.0) { return Ok(false); }",
             ("",)),
        ):
            self.check_rejected_replacements("multi-replay", law, original, mutants)

    def test_a_decision_is_staged_right_after_its_lookup(self):
        shell = "decision-lookup"
        for law, original, mutants in (
            ("the embedded writer dispatches and extends reads at the same head",
             "prefetch(self.head(), self.buffers(), &more, reads, &mut admission)",
             ("prefetch(self.head(), self.buffers(), &more, self.cut(), &mut admission)",)),
            ("the embedded writer encodes and adopts the same prepared decision on a clone",
             "let receipt = next.state.adopt_prepared(&prepared)?;",
             ("let receipt = next.state.adopt_prepared(&other)?;",)),
            ("the embedded writer encodes and adopts the same prepared decision on a clone",
             "next.record(&bytes, &evidence)?;",
             ("next.record(&bytes, &evidence);",)),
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
             "self.is_deciding(&identity), wave_identities.contains(&identity), identity,",
             ("self.is_deciding(&identity), false, identity,", "false, wave_identities.contains(&identity), identity,")),
            ("a decision's append takes the position of the candidate that was staged, with no wait between",
             "    let at = writer.next;\n    let armed_expiry_micros", ("    let at = writer.next;\n    settle(stream).await;\n    let armed_expiry_micros",)),
            ("a decision's append takes the position of the candidate that was staged, with no wait between",
             "    let version = Version(candidate.cut().basis.position());\n    let next", ("    let version = grant.version;\n    let next",)),
            ("a wave member is looked up at the acknowledged head before it is validated",
             "        if !prepared.durable.contains(&receipt_key) { return None; }\n", ("",)),
            ("a wave member is looked up at the acknowledged head before it is validated",
             "        if needs_erasure_admit(request) {\n            return None;\n        }\n", ("",)),
            ("a wave member is looked up at the acknowledged head before it is validated",
             "self.database.retry_transaction(request, input.order, input.premises, Some(prepared)).await?.is_some()",
             ("self.database.retry_transaction(request, input.order, input.premises, Some(prepared)).await?.is_none()",)),
            ("a moved candidate is judged only after its key was looked up at the acknowledged head",
             "        if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {\n            return Ok(MemberResult::Planned(Planned::Answer(Unsent::Current(receipt))));\n        }\n",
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
            ("the embedded writer has one dispatch site",
             "let mut admission = Admission::read(memory)?;",
             ("let mut admission = Admission::read(memory)?; dispatch_request(self.head(), memory, &other, &request, context)?;",)),
            ("only the speculative and embedded heads dispatch decisions", "    let decision = writer.pipeline.stage_decided(candidate)?;",
             ("    let decision = dispatch_request(&head, memory, reads, request, context, facts)?;",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
