"""Mutation controls for the control-plane shells (spec/control-plane.allium): cells, pools, shards, hosts and deployment."""

import json
from pathlib import Path
import re
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class ControlPlaneShellTests(ShellCase):
    def test_writer_turn_evidence(self):
        seat = "the writer turn refreshes the seat before choosing a serving or transient act"
        wake = "only a writing wake admits a transient act and a redirect preserves the pool"
        park = "the transient writer parks even on act failure and releases only a stranded seat"
        certainty = "only the failed act preserves the original certainty of its refusal"
        release = "the unserved seat is rechecked under its own turn"
        for law, original, mutant in (
            (seat, "self.heads.run_hygiene(db).await?;", ""),
            (seat, "step::seat_after_hygiene(tenancy.held(),", "step::seat_after_hygiene(None::<()>,"),
            (seat, "Seat::Serving => return act(WriterSeat::Serving).await,", "Seat::Serving => {}"),
            (wake, "Outcome::Redirect { .. } => Wake::Redirect,", "Outcome::Redirect { .. } => Wake::Writing,"),
            (park, "let acted = act(WriterSeat::Transient).await;", "let acted = act(WriterSeat::Transient).await?;"),
            (park, "step::release_after_park(unserved)", "step::release_after_park(Some(true))"),
            (park, "SealOutcome::Equivocated(_) => false,", "SealOutcome::Equivocated(_) => true,"),
            (certainty, "Failure::Park(error) => error.with_prior_use_unknown(),", "Failure::Park(error) => error,"),
            (certainty, 'quarantined_during("the park after an act").with_prior_use_unknown()',
             'quarantined_during("the park after an act")'),
            (release, "if self.residency.has_unserved_seat(db) {", "if true {"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (mutant,))

    def test_route_follower_sleeps(self):
        for law, original, mutant in (
            ("no pool reads are scheduled until some position has a waiter",
             "has_reads(reads.len())", "has_reads(1)"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_standing_reader_scope(self):
        admission = "the head supplies the suspension scope and original fence for narrowed admission"
        reader = "the reader checks quarantine and resumption before comparing the requested epoch with the head"
        for law, original, mutant in (
            (admission, "writer_epoch: identity.writer_epoch", "writer_epoch: self.retired_through()"),
            (admission, "step::admission(self.retired_through(), closing)", "step::admission(0, closing)"),
            (admission, "(scope, cut.fence())", "(scope, SuspensionFence { time_micros: None, ..cut.fence() })"),
            (reader, "self.require_unquarantined(Db(db.db))?;", ""),
            (reader, "self.require_not_resuming()?;", ""),
            (reader, "require_scope(db, current_epoch.0, writer_epoch)", "require_scope(db, current_epoch.0, current_epoch.0)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (mutant,))

    def test_bridge_writer_ports(self):
        self.check_rejected_replacements(
            "group-commit", "the writer reads the restore time fence of the requested database and propagates lookup errors",
            "self.0.read_restore_time_fence(cell, db).await",
            ("Ok(self.0.read_restore_time_fence(cell, db).await.ok().flatten())",),
        )
        revocations = "the writer reads the requested cell's terminal revocations through the supplied ControlRecords and propagates errors"
        self.check_rejected_replacements(
            "terminal-principal-revocations", revocations, "Self(records)",
            ("Self(ControlRecords::on(records.store().clone()))",),
        )
        self.check_rejected_replacements(
            "terminal-principal-revocations", revocations, "self.0.terminal_principal_revocations(cell).await",
            ('self.0.terminal_principal_revocations(&Cell::new("other")).await',
             "self.0.terminal_principal_revocations(cell).await.or_else(|_| Ok(Arc::new(PrincipalRevocations::empty(cell.as_str().to_owned()))))"),
        )
        for original, mutant in (
            ("self.0.named(cell, db).await?", "self.0.named(cell, db).await.ok().flatten()"),
            ("birth.value.ordering.dedicated()", "None::<rtdb_cell_registers::records::ReservationLimits>"),
            ("attempt_lease_micros: lease.attempt_lease_micros", "attempt_lease_micros: std::num::NonZeroU64::MIN"),
        ):
            self.check_rejected_replacements(
                "reservation-order", "the writer receives only the dedicated attempt lease from the requested birth record",
                original, (mutant,),
            )

    def test_reservation_basis(self):
        for law, original, mutant in (
            ("the birth order grants reservation limits to dedicated FIFO databases alone",
             "Self::Shared => None,", "Self::Shared => Some(limits),"),
            ("the birth order grants reservation limits to dedicated FIFO databases alone",
             "Self::DedicatedFifo(limits) => Some(limits),", "Self::DedicatedFifo(_) => None,"),
            ("a dedicated reservation records only a nonzero attempt lease and rejects other fields",
             "pub attempt_lease_micros: NonZeroU64,", "pub attempt_lease_micros: u64,"),
            ("a dedicated reservation records only a nonzero attempt lease and rejects other fields",
             "#[serde(deny_unknown_fields)]", ""),
        ):
            self.check_rejected_replacements("reservation-order", law, original, (mutant,))

    def test_fork_time_policy_reaches_the_witness(self):
        for law, original, replacement in (
            ('a time window that cannot cover the required clock policy never becomes ForkTime evidence',
             'if !timing_step::covers_rate(policy.max_rate_ppm, baseline.max_rate_ppm) {', 'if false {'),
            ("authority brackets the roster sample",
             "records.active_authority_incarnation(cell).await? == authority", "true"),
            ("navigation reserves before dispatch and finishes on its successor",
             "observed_backlog = Some(reserved);", "drop(reserved);"),
            ("the receiver returns both bounds of the requested witness",
             "policy_floor: witness.policy_floor()", "policy_floor: witness.effective_bounds()"),
            ("node heads forward the requested minimum", "self.seats.fork_time(minimum)", "self.seats.fork_time(Default::default())"),
            ("the pool obtains a fresh witness for the requested minimum",
             "ForkTimeWitness::from_window(witnessed, minimum)",
             "ForkTimeWitness::from_window(witnessed, rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT)"),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (replacement,))

    def test_scoped_text_corpus_mutants(self):
        for law, original, mutant in (
            ("SQL ranking excludes an expired document from exact scores and counts it before expiry",
             "assert_eq!(query(&expired, rank).await?, expected);", "assert_eq!(expected, expected);"),
            ("SQL ranking excludes an expired document from exact scores and counts it before expiry",
             "document(Timestamp(SYSTEM.0 + 1))", "document(SYSTEM)"),
            ("typed ranking drops stale epochs and matches the live corpus across expiry",
             "assert!(!published(expiry));", "assert!(published(expiry));"),
            ("typed ranking drops stale epochs and matches the live corpus across expiry",
             "assert_eq!(ranked(read.rows.answers.pop().unwrap().answer), embedded);", "assert_eq!(embedded, embedded);"),
            ("a non-temporal text read selects physical slices at the pinned cut",
             "ValidSelect::At(cut.system_time.0)", "query.predicate.valid"),
            ("a non-temporal text read selects physical slices at the pinned cut",
             "TextRead::new(*analyzer, terms, &valid, live_at.0)", "TextRead::new(*analyzer, terms, &valid, cut.system_time.0)"),
            ("the text witness observes signed slices current at the applying commit",
             "derive_step::witness_slice_matches(current_text, entry.time, slice.from, slice.to, window.from, window.to)",
             "derive_step::witness_slice_matches(current_text, live_at.0, slice.from, slice.to, window.from, window.to)"),
            ("the text witness observes signed slices current at the applying commit",
             "witness_entry_slice_excluded(entry, current_text, window, live_at)",
             "witness_entry_slice_excluded(entry, false, window, live_at)"),
            ("SQL only selects epochs with full row access",
             "let mut epoch_eligible = access == RowAccess::All\n        && matches!",
             "let mut epoch_eligible = matches!"),
            ("SQL pattern expansion and exact statistics use the admitted versions",
             ".with_admitted_versions(self.admitted.as_ref())", ".with_admitted_versions(None)"),
            ("typed ranking only selects epochs with full row access",
             "page_policy::samples_text(access == RowAccess::All, !query.staged.is_empty(), defined.def.valid_time())",
             "page_policy::samples_text(true, !query.staged.is_empty(), defined.def.valid_time())"),
            ("a page says that its scores may be sampled exactly when it may read the epochs",
             "footprint.text_scores_may_be_sampled = may_be_sampled;",
             "footprint.text_scores_may_be_sampled = used_published_epochs;"),
            ("typed ranking expands and folds through the admitted section view",
             "RowAccess::Hidden => (BTreeSet::new(), Self::Hidden),", "RowAccess::Hidden => (places, Self::Hidden),"),
            ("typed ranking expands and folds through the admitted section view",
             "let (places, ranked) = RankedAccess::scope(places.clone(), captured.visibility_column(&table), access);",
             "let (places, ranked) = (places.clone(), RankedAccess::Unrestricted);"),
            ("typed corpus funds document keys before retaining them",
             "charge(text_w35_step::lookup_charge(entry.key.len()))?;", ""),
            ("an unfunded or incomplete scoped corpus refuses with row visibility",
             '.with_context("feature", "row-visibility".into())', ''),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("scoped-text-corpus", law, original, (mutant,))

    def test_retired_scope_mail_cannot_enter_the_due_queue(self):
        malformed = "DueMarker::from_index(pool, id, &format!(\"{time}/{kind}\")).ok_or_else(|| invalid_key(key))?;"
        self.check_rejected_replacements(
            "scope-mail-deleted", "D4 a malformed key makes no due",
            malformed, (malformed.replace(".ok_or_else(|| invalid_key(key))?", ".unwrap_or_default()"),),
        )
        select = "let selected = DueWork::select(pool, shard, key)?;"
        self.check_forbidden_replacements(
            "scope-mail-deleted", "D4 retired scope mail has no Rust entry point",
            select, ("let selected = post_scope_job(pool, shard, key)?;",),
        )

    def test_only_a_lookup_answers_for_a_key(self):
        self.check_forbidden_replacements(
            "authz-receipt-birth", "only the functions that have a key looked up answer for it",
            "fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::before(refused, Key::Uncompared) }",
            ("fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::answered(refused) }",),
        )

    def test_native_key_birth_selection_mutants(self):
        shell = "authz-receipt-birth"
        for law, original, mutant in (
            ("native admission refusals and cancelled calls leave the retry key unsettled",
             "let cancelled = || unasked(Anomaly::from_code(", "let cancelled = || WriteEnd::answered(Anomaly::from_code("),
            ("native admission refusals and cancelled calls leave the retry key unsettled",
             "let cancelled = || WriteEnd::behind(Anomaly::from_code(", "let cancelled = || WriteEnd::answered(Anomaly::from_code("),
            ("native admission refusals and cancelled calls leave the retry key unsettled",
             "fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::before(refused, Key::Uncompared) }",
             "fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::answered(refused) }"),
            ("native admission refusals and cancelled calls leave the retry key unsettled",
             "status::refused_write(refused, Key::Uncompared)", "status::refused_write(refused, Key::Absent)"),
            ("a name-only Native Transact binds its key to the named birth before the writer admits it",
             "births.bind(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await\n                .map_err(unasked)?;",
             "births.bind(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await\n                .map_err(WriteEnd::answered)?;"),
            ("a name-only Native Transact binds its key to the named birth before the writer admits it",
             "            let origin = births.bind(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await\n                .map_err(unasked)?;\n            let recorded = admitted.recorded(&key, anchor.as_ref(), Some(&transaction));\n            if let Some(receipt) = settle_origin(origin, births.as_ref(), &call.caller.principal, &key, recorded).await?\n            {",
             "            let origin = births.bind(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await\n                .map_err(unasked)?;\n            if let Some(receipt) = Ok::<_, WriteEnd>(None)?\n            {"),
            ("a name-only TxStatus resolves its key's original birth before reading a receipt",
             "let origin = births.resolve(&call.caller.principal, &key, database.database_id(), anchor.as_ref()).await",
             "let origin = Ok::<_, rtdb_value::error::Anomaly>(rtdb_session::key_births::KeyOrigin::Unbound)"),
            ("a Native Transact names an anchor only where the anchor of a key is remembered",
             "            require_home(anchor.as_ref()).map_err(unasked)?;\n        }\n        let receipt = admitted.transact(transaction)",
             "        }\n        let receipt = admitted.transact(transaction)"),
            ("a key is settled only at the anchor it was bound under", "require_anchor(birth, place)?;", ""),
            ("a SQL client key binds to the named birth before its commit is submitted",
             "if let Some(original) = self.original_outcome(&key, (operations.as_slice(), &options), database, needed, principal, placement, cancellation).await? {", "if let Some(original) = None {"),
            ("a SQL client key binds to the named birth before its commit is submitted",
             "        // The bind can wait, so the write's one Permit is minted after it.\n        self.admit_write(database, needed, principal, placement, cancellation).await.map_err(|error| key.unasked(error))?;\n", ""),
            ("a binding another incarnation made is unknown before its database is compared or its receipt read",
             "if birth.namespace() != namespace { return Err(unknown()); }", ""),
            ("a binding another incarnation made is unknown before its database is compared or its receipt read",
             "if let Some(birth) = &birth { require_incarnation(birth, principal.receipt_owner().into_bytes())?; }", ""),
            ("while Control does not answer, only a receipt that the named database decided itself answers a key",
             "KeyOrigin::Unanswered => recorded.await.map(Some).map_err(|error| WriteEnd::behind(unanswered(&error))),", "KeyOrigin::Unanswered => Ok(None),"),
            ("while Control does not answer, only a receipt that the named database decided itself answers a key",
             "settle_step::local_receipt(receipt.basis.database_id(), database, receipt)", "Some(receipt)"),
            ("while Control does not answer, only a receipt that the named database decided itself answers a key",
             "settle_step::local_receipt(receipt.basis.database_id(), database, receipt)", "settle_step::local_receipt(database, database, receipt)"),
            ("a refusal by Control is never taken for silence",
             "Err(Unserved::Refused(error)) => Err(error),", "Err(Unserved::Refused(_)) => Ok(KeyOrigin::Unanswered),"),
            ("a rebound always settles the original receipt and never admits fresh work",
             "KeyOrigin::Current | KeyOrigin::Unbound => Ok(None),", "KeyOrigin::Current | KeyOrigin::Unbound | KeyOrigin::Rebound { .. } => Ok(None),"),
            ("a rebound always settles the original receipt and never admits fresh work",
             "match origin {", "match KeyOrigin::Unbound {"),
            ("a pool node binds the exact Control birth of the named database for its principal's stable actor",
             "let original = self.control.bind_original_receipt_birth(self.caller(principal)?, key, current.clone()).await?;",
             "let original = current.clone();"),
            ("a binding at another database or birth key is rebound",
             "original.database() == database, original.feed_key(), feed_key,",
             "true, original.feed_key(), feed_key,"),
            ("a binding at another database or birth key is rebound",
             "original.database() == database, original.feed_key(), feed_key,",
             "original.database() == database, original.feed_key(), None,"),
            ("a current birth requires the same database and every supplied feed byte",
             "if !same_database { return false; }", ""),
            ("a current birth requires the same database and every supplied feed byte",
             "Some(key) => same_bytes(recorded, key),", "Some(key) => recorded.len() == key.len(),"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "birth.feed_key == rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, birth.database.0)",
             "birth.feed_key == binding.birth.feed_key"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_original_receipt_birth_mutants(self):
        for law, original, mutant in (
            ("only a confirmed fresh round opens the receipt directory",
             "let (position, current) = reader.seat_lifecycle().confirm_fresh_read().await?;", "let position = reader.require_prefix()?.head;"),
            ("only home is accepted without a binding service",
             "settle_step::at_home(anchor)", "true"),
            ("only complete absence releases a rebound key and unreadability preserves prior use unknown",
             "Err(error) => Err((matches!(error.kind, Kind::NotFound(NotFoundKind::KeyExpired)), error)),", "Err(_) => Ok(History::Whole),"),
            ("only complete absence releases a rebound key and unreadability preserves prior use unknown",
             "Ok(OriginalReceipt::Missed(history)) => Ok(history),", "Ok(OriginalReceipt::Missed(_)) => Ok(History::Whole),"),
            ("only complete absence releases a rebound key and unreadability preserves prior use unknown",
             "settle_step::without_receipt(lookup).map_err(Anomaly::with_prior_use_unknown)?", "settle_step::without_receipt(lookup)?"),
            ("only complete absence releases a rebound key and unreadability preserves prior use unknown",
             "Err(refusal(key))", "Err(refusal(Key::Released))"),
            ("the original namespace and anchor are read only at or above the recorded first claim",
             "history_read(original, position, birth.first_claim())", "history_read(original, position, 0)"),
            ("the original namespace and anchor are read only at or above the recorded first claim",
             "if directory.ended() { Original::Ended } else { Original::Live }", "Original::Ended"),
            ("a lost birth is answered by the successor that inherited it, and a miss there is lost and never absent",
             "require_history(Original::Lost, directory.position(), &birth)", "require_history(Original::Ended, directory.position(), &birth)"),
            ("each receipt loss verifies the current database proof before following its successor",
             "verify_loss(DatabaseId::from(at), &proof)", "verify_loss(DatabaseId::from(successor), &proof)"),
            ("each receipt loss verifies the current database proof before following its successor",
             "ContinuedLoss::new(&cut, successor)?", "ContinuedLoss::new(&cut, at)?"),
            ("each receipt loss verifies the current database proof before following its successor",
             "births_step::revisits(earlier.database().as_u128(), successor.as_u128())", "false"),
            ("a lost birth is answered by the successor that inherited it, and a miss there is lost and never absent",
             "losses.last().map(|loss| Db(loss.successor()))", "losses.first().map(|loss| Db(loss.successor()))"),
            ("a lost birth is answered by the successor that inherited it, and a miss there is lost and never absent",
             "directory.inherited(&losses, key, birth.namespace(), birth.anchor())", "directory.lookup(key, birth.namespace(), birth.anchor())"),
            ("a lost birth is answered by the successor that inherited it, and a miss there is lost and never absent",
             "self.require_unchanged(principal, key, &birth, successor, &scope).await?;", ""),
            ("the reply rechecks the key binding, disclosure scope and successor access",
             "again.map(|again| again == *birth)", "again.map(|_| true)"),
            ("the reply rechecks the key binding, disclosure scope and successor access",
             "if self.disclosure(principal, birth).await? != *scope { return Err(unknown()); }", ""),
            ("the reply rechecks the key binding, disclosure scope and successor access",
             "self.require_successor_access(principal, successor, scope).await?;", ""),
            ("a miss after a declared loss names the loss and preserves prior use unknown",
             "\"The original database was lost and the history that survived has no receipt for this key\",\n        ).with_prior_use_unknown(),",
             "\"The original database was lost and the history that survived has no receipt for this key\",\n        ),"),
            ("a successor answers a receipt only when its own lineage places it on the lost history",
             "head.meta.succeeds_loss().map(u128::from_be_bytes)", "last.map(|edge| edge.0)"),
            ("the issued identity supplies the horizon at claim",
             "let horizon = self.issued_key.horizon();\n        if lapsed", "let horizon = Timestamp::MAX;\n        if lapsed"),
            ("the current private binding format uses conditional deletion",
             'OWNER, "principal-receipt-birth", 6', 'OWNER, "principal-receipt-birth", 1'),
            ("the register address includes the realm-checked actor and full issued key",
             "&digest(Purpose::ReceiptOwner, &self.actor), &self.issued_key)", "&[0; 32], &self.issued_key)"),
            ("a binding is named by digests and holds no clear actor or key",
             "if issued_key.nonce().len() != size_of::<ActorDigest>()", "if false"),
            ("a binding is named by digests and holds no clear actor or key",
             "    owner: ActorDigest,\n", "    owner: TenantSelector,\n"),
            ("a client's key leaves its call only as a digest under its own horizon, of its own kind",
             "RetryIdentity { self.ledger_key(KeyKind::Native) }", "RetryIdentity { RetryIdentity::Bounded(self.identity.clone()) }"),
            ("a client's key leaves its call only as a digest under its own horizon, of its own kind",
             "hash.update([kind as u8]);\n", ""),
            ("client and session submissions select distinct ledger key kinds",
             "client_step::ledger_kind(self.resumable(), KeyKind::Client, KeyKind::Session)", "KeyKind::Session"),
            ("a client's key leaves its call only as a digest under its own horizon, of its own kind",
             "identity.ledger_key(kind)", "identity.ledger_key(KeyKind::Native)"),
            ("a binding is refused past the longest window that a writer admits",
             "if !binding_horizon::is_within(horizon.0, wall.0, ahead) {", "if false {"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "rtdb_domain::retry_key::admit_binding(owner.issued_key.horizon(), now)?;", ""),
            ("a node tells when Control has not deleted the expired key births for an hour",
             "if behind > KEY_BIRTHS_LATE {", "if false {"),
            ("a node tells when Control has not deleted the expired key births for an hour",
             "if let Err(error) = outcome {\n                    tracing::debug!", "if let Err(error) = outcome {\n                    return;\n                    tracing::debug!"),
            ("a node tells when Control has not deleted the expired key births for an hour",
             "outcome = self.report_keeper_floor() => outcome,", "outcome = std::future::pending::<Result<()>>() => outcome,"),
            ("a node tells when Control has not deleted the expired key births for an hour",
             "KEY_BIRTHS_LATE_TOTAL, rtdb_cell_registers::errors::DUE_EXECUTOR.name, detail,",
             '"another_metric", rtdb_cell_registers::errors::DUE_EXECUTOR.name, detail,'),
            ("only a bound that Control answers ends the delay of the key births",
             "if let Some(swept) = swept_through_micros {", "if let Some(swept) = Some(self.wall.now().as_micros()) {"),
            ("only a bound that Control answers ends the delay of the key births",
             "if known.through.is_none_or(|through| through < swept) {", "if true {"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "return Ok(original);", "return Ok(birth);"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "CasOutcome::Conflict => read_birth(&register, &key, &owner).await?.ok_or_else(unknown_birth)",
             "CasOutcome::Conflict => Ok(row.birth)"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "let created = self.order_with_terminal_revocations(cell, |snapshot| {\n"
             "                if snapshot.get(&actor).is_some() { return Err(not_admitted()); }\n"
             "                Ok(register.create(&key, &row))\n            }).await.map_err(Anomaly::with_prior_use_unknown)?;",
             "let created = register.create(&key, &row).await.map_err(Anomaly::with_prior_use_unknown)?;"),
            ("the exact actor claims the prepared answer under the current complete observation",
             "control.claim_with_terminal_revocations(cell, |snapshot| {\n            if snapshot.get(&actor).is_some()",
             "control.claim_with_terminal_revocations(cell, |snapshot| {\n            if false"),
            ("opening a directory key claims the actor before lookup and again at reply",
             "let prepared = read_birth(&self.receipt_births(), &key, owner).await;\n        owner.claim(self, cell, prepared).await",
             "read_birth(&self.receipt_births(), &key, owner).await"),
            ("binding a directory key claims its resulting reply after the CAS",
             "}.await;\n        owner.claim(self, cell, prepared).await", "}.await;\n        prepared"),
            ("unreadable or mismatched Control rows give no evidence of vacancy",
             "return Err(unknown_birth());\n    }\n    Ok(Some(row.value.birth))", "return Ok(None);\n    }\n    Ok(Some(row.value.birth))"),
            ("the protected peer checks the live data node before reading or binding",
             "async fn receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity) -> Result<Option<ReceiptBirth>> {\n"
             "        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;\n        self.plane.require_live_node(&peer, &pool).await?;",
             "async fn receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity) -> Result<Option<ReceiptBirth>> {\n"
             "        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;"),
            ("the protected peer checks the live data node before reading or binding",
             "async fn bind_receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity, birth: ReceiptBirth) -> Result<ReceiptBirth> {\n"
             "        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;\n        self.plane.require_live_node(&peer, &pool).await?;",
             "async fn bind_receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity, birth: ReceiptBirth) -> Result<ReceiptBirth> {\n"
             "        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;"),
            ("only Control has direct access to private cell registers",
             "(Node | Follower | Worker | Ingress, CellControlOnly) => Grant::NONE,",
             "(Node | Follower | Worker | Ingress, CellControlOnly) => Grant::read(Scope),"),
            ("member list prefixes exclude the private class",
             "GrantClass::CellAdmin, GrantClass::CellTrustCreateOnly];",
             "GrantClass::CellAdmin, GrantClass::CellTrustCreateOnly, GrantClass::CellControlOnly];"),
            ("member list prefixes exclude the private class",
             ".filter(|class| may_list(grant(principal, *class)))", ""),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (mutant,))
        self.check_forbidden_replacements(
            "authz-receipt-birth", "receipt birth lookup and creation use no timer but the bounded backoff between CAS attempts",
            ("let register = self.receipt_births();\n"
             "        let prepared = async {\n"
             "            if let Some(original)"),
            (("let register = self.receipt_births(); tokio::time::sleep(retention).await;\n"
              "        let prepared = async {\n"
              "            if let Some(original)"),),
        )
        self.check_forbidden_replacements(
            "authz-receipt-birth", "member list does not include a wildcard cell ancestor",
            "let mut prefixes = vec![every(ScopeKind::Pool, Reach::OwnPool)];",
            ("let mut prefixes = vec![every(ScopeKind::Pool, Reach::OwnPool), every(ScopeKind::Cell, Reach::Scope)];",),
        )

    def test_keeper_certified_zone_and_scoped_cas_mutants(self):
        for shell, law, original, mutant in (
            ("keeper-certified-zones", "the deployment reads the regional AZ IDs of exactly the keeper subnets",
             ".availability_zone_id", ".availability_zone"),
            ("keeper-certified-zones", "the pinned cluster receives the same subnets and active and retired anchors",
             'ca_pem                 = local.trust', 'ca_pem                 = var.keepers.enrollment.https_ca_pem'),
            ("keeper-certified-zones", "the pinned cluster receives the same subnets and active and retired anchors",
             'retired_ca_pem         = var.retired_ca_pem', 'retired_ca_pem         = []'),
            ("keeper-certified-zones", "directory configuration refuses labels other than regional AZ IDs",
             "rtdb_domain::names::AvailabilityZoneId::parse(name)\n                .map(|_| name)", "Some(name)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_hold_due_pool_firing_mutants(self):
        """\u00a72.10-H-f (H.2.5 pool firing, H.15.8 first split, H.19 U6 wake): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-close-due', "H.19 G10 a Busy restore re-arms the standing hold issuer's due",
             'dues.arm_hold_fence_close(rtdb_history::attachment::due::HoldFenceClose(standing), issuer).await',
             ('Ok::<(), rtdb_value::error::Anomaly>(())',)),
            ('hold-close-due', "a firing overtakes every opening timed before it, and only then looks for what stands",
             'ForkFence::overtake(self.store.as_ref(), self.family_lineage()).await?;', ('',)),
            ('hold-close-due', "a hold opens only over the slot version it was timed over",
             'fork_fence_step::overtaken(self.timed_over, slot.version)', ('false',)),
            ('hold-close-due', "a firing always writes the slot",
             '|_| Ok(SlotEdit::Write(())))', ('|_| Ok(SlotEdit::Keep(())))',)),
            ('hold-close-due', "H.2.5 the pool fires the due at the issuer's Home",
             'ScopeJobDue::HoldFenceClose(due) => self.fire_hold_fence_close(db, *due).await,',
             ('ScopeJobDue::HoldFenceClose(_) => Ok(FireOutcome::Done),',)),
            ('hold-close-due', 'A hold-close visit reparks a transient seat and retries only an unreachable Home',
             'let parking = acts.park(issuer).await;\n            if parking.is_err() {\n                acts.release_unserved(issuer).await;\n            }',
             ('let parking = acts.park(issuer).await;',)),
            ('hold-close-due', 'A hold-close visit reparks a transient seat and retries only an unreachable Home',
             'Ok(FireOutcome::Later { at: crate::maintenance::pacing::pacing_millis(now.0.saturating_add(5_000_000)) })',
             ('Ok(FireOutcome::Done)',)),
            ('hold-close-due', 'The base hold-close reply decodes only the existing Nothing and Elsewhere results',
             '    /// The visit needs a later attempt to reach Home.\n    Elsewhere,\n}',
             ('    Elsewhere,\n    Waiting,\n}', '    Elsewhere,\n    Until(i64),\n}')),
            ('hold-close-due', 'The retired hold-close wire results refuse before execution',
             'ScopeJobLeft::Until(_) | ScopeJobLeft::Waiting => Err("The peer replied with a retired hold-close result"),',
             ('ScopeJobLeft::Until(_) | ScopeJobLeft::Waiting => Ok(Self::Elsewhere),',)),
            ('hold-close-due', "H.2.5 local hold-close dispatch settles at the held Home",
             'seated.seat.writer().settle_left_family_hold().await?;',
             ('let _ = seated;',)),
            ('hold-close-due', "H.2.5 the hold close binds its issuer before waking and visits the issuer's writer",
             'if issuer != Db(due.0) {',
             ('if false {',)),
            ('hold-close-due', "H.2.5 a forwarded hold close requires a live claim in the addressed issuer's pool",
             'marker.db() != Some(db) || !seats.registers().timers().holds_job_claim(&marker, claimant, now).await?',
             ('!seats.registers().timers().holds_job_claim(&marker, claimant, now).await?', 'marker.db() != Some(db)')),
            ('hold-close-due', "H.2.5 forwarded hold-close dispatch settles at the held Home",
             'seat.writer().settle_left_family_hold().await?;\n        Ok(crate::peer::HoldCloseOutcome::Nothing)',
             ('Ok(crate::peer::HoldCloseOutcome::Nothing)',)),
            ('hold-close-due', "H.2.5 the hold close uses the existing scope-job payload with fixed owner and erase",
             'Self { job: ScopeJobKind::HoldFenceClose, owner: HOME_OWNER, database: issuer, erase: 0 }',
             ('Self { job: ScopeJobKind::HoldFenceClose, owner: 1, database: issuer, erase: 0 }',)),
            ('hold-close-due', "H.2.5 the hold close retains the issuer's h-token queue identity",
             'format!("{}.h0000000000000000-s00000000-{}", Db(issuer), issuer.simple())',
             ('format!("{}.z0000000000000000-s00000000-{}", Db(issuer), issuer.simple())',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_pool_retirement_requires_the_operator_permit_of_the_pool(self):
        for law, original, replacement in (
            ("retirement requires a writing operator permit for the exact pool and re-reads it before the order",
             "retire_permit_admitted(target_ok, permit.writes())", "retire_permit_admitted(true, permit.writes())"),
            ("retirement requires a writing operator permit for the exact pool and re-reads it before the order",
             "retire_permit_admitted(target_ok, permit.writes())", "retire_permit_admitted(target_ok, true)"),
            ("retirement requires a writing operator permit for the exact pool and re-reads it before the order",
             "self.advance_operator(permit).await?;\n        self.desk.retire_pool", "self.desk.retire_pool"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (replacement,))

    def test_retired_extension_and_ended_read_projections(self):
        for law, original, replacement in (
            ("the retired extension envelope carries the exact payload as standard base64",
             "STANDARD.encode(bytes)", "STANDARD.encode([])"),
            ("the retired extension envelope carries the exact payload as standard base64",
             "engine::general_purpose::STANDARD", "engine::general_purpose::URL_SAFE as STANDARD"),
            ("the extension reader propagates both string and base64 errors",
             "String::deserialize(deserializer)?", "String::deserialize(deserializer).unwrap_or_default()"),
            ("the extension reader propagates both string and base64 errors",
             "STANDARD.decode(encoded).map_err(D::Error::custom)", "Ok(STANDARD.decode(encoded).unwrap_or_default())"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (replacement,))

    def test_hosted_database_lifecycle_uses_bound_assignment_authority(self):
        for law, original, replacement in (
            ("hosted database lifecycle binds only a capability admitted on its pool",
             "if capability.pool().as_str() != self.pool.as_str() {", "if false {"),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "self.admit(verb).map_err(Refused::before_order)?;", ""),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             '    } else {\n        Err(Reason::Forbidden(Empty {}))',
             '    } else {\n        Ok(())'),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             'Request::Drop(_) => Verb::Drop,', 'Request::Drop(_) => Verb::Suspend,'),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             'Request::Suspend(_) | Request::SuspendDatabase(_) => Verb::Suspend,', 'Request::Suspend(_) | Request::SuspendDatabase(_) => Verb::Resume,'),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             'capability.admits_lifecycle(needed(verb), wall.now())', 'capability.admits_lifecycle(needed(Verb::Suspend), wall.now())'),
            ("a hosted caller outside the audience, or with a grant for another database, is refused alike for every database",
             "if !reaches_born(capability, actor, database, binding.as_ref(), Wants::Order) { return Err(Reason::Forbidden(Empty {})); }",
             ""),
            ("a hosted caller outside the audience, or with a grant for another database, is refused alike for every database",
             "admits: member.is_some_and(|member| binding.access.admits(Some(member))),",
             "admits: member.is_some(),"),
            ("a hosted caller outside the audience, or with a grant for another database, is refused alike for every database",
             "covers: capability.is_some_and(|capability| capability.covers_database(database.0.into_bytes(), &binding.birth.feed_key)),",
             "covers: true,"),
            ("only a receipt of the same order answers a caller whose database was disposed of, and a key whose receipt can be gone is expired",
             "Err(Reason::Forbidden(_)) => self.require_own_order(key, order).await,",
             "Err(Reason::Forbidden(_)) => Ok(()),"),
            ("only a receipt of the same order answers a caller whose database was disposed of, and a key whose receipt can be gone is expired",
             "if capability.is_some_and(|capability| !capability.may_cover_database(database.0.into_bytes())) {",
             "if false {"),
            ("only a receipt of the same order answers a caller whose database was disposed of, and a key whose receipt can be gone is expired",
             "OutsiderStep::Expired => Err(refusal(&rtdb_cell_registers::errors::receipt_expired())),",
             "OutsiderStep::Expired => Err(Reason::Forbidden(Empty {})),"),
            ("the watermark is read after the receipt that it may have deleted",
             "self.expired_through(pool).await?))",
             "i64::MIN))"),
            ("a hosted suspension checks the audience before the desk, and records who began it",
             "LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n"
             "        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             "LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n        "),
            ("a hosted suspension checks the audience before the desk, and records who began it",
             "began_by: sender(caller, acts),",
             "began_by: SuspensionParty::operator(caller.principal()),"),
            ("the read view of the desk keeps the desk to itself",
             "pub struct DeskReads(Arc<LifecycleDesk>);",
             "pub struct DeskReads(pub Arc<LifecycleDesk>);"),
            ("the read view of the records keeps the records to itself",
             "pub struct RecordReads<'a>(&'a ControlRecords);",
             "pub struct RecordReads<'a>(pub &'a ControlRecords);"),
            ("a hosted resume checks the audience before the desk, and lifts only what its own caller began",
             "            retry_key: req.retry_key.to_vec(),\n"
             "        };\n"
             "        self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             "            retry_key: req.retry_key.to_vec(),\n        };\n        "),
            ("a hosted resume checks the audience before the desk, and lifts only what its own caller began",
             "                by: sender(caller, acts),",
             "                by: SuspensionParty::operator(caller.principal()),"),
            ("a resume is admitted by the suspension that stands before anything is selected",
             "identity.admit_resume(db, suspension, *relied_on, retired_through, fence, &self.pool, &self.cell)?;",
             "identity.admit_resume(db, suspension, false, retired_through, fence, &self.pool, &self.cell)?;"),
            ("a beginner is known by its lifecycle principal",
             "Self::Caller { principal } => Party::Caller(principal.as_bytes()),",
             "Self::Caller { .. } => Party::Cell,"),
            ("a beginner is known by its lifecycle principal",
             "Self::Operator { .. } | Self::Control { .. } => Party::Cell,",
             "Self::Operator { principal } | Self::Control { principal } => Party::Caller(principal.as_bytes()),"),
            ("only a caller without a capability ends the suspension of somebody else",
             "Some(_) => Self::Custodian,",
             "Some(_) => Self::Operator,"),
            ("only a caller without a capability ends the suspension of somebody else",
             "actor.member_in(&realm).is_some_and(|member| binding.access.admits(Some(member)));",
             "actor.member_in(&realm).is_some();"),
            ("only a caller without a capability ends the suspension of somebody else",
             "Ok(if named { Acts::Custodian } else { Acts::Operator })",
             "Ok(Acts::Operator)"),
            ("a hosted restore checks the audience before the desk, and names who sends it",
             "            sender: sender(caller, acts),",
             "            sender: SuspensionParty::operator(caller.principal()),"),
            ("a hosted restore checks the audience before the desk, and names who sends it",
             "self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             ""),
            ("a restore is judged with its sender under the turn",
             "}, &current, last_commit, sender) {",
             "}, &current, last_commit, &SuspensionParty::operator(\"\")) {"),
            ("a hosted drop checks the audience and the grant before the desk",
             "self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;",
             ""),
            ("a grant over one database binds only names that begin with its id",
             '                Some(name),\n            ),',
             '                None,\n            ),'),
            ("a grant over one database creates only the database that it names",
             'PlacedStep::AnotherCaller | PlacedStep::NotGranted => return Err(not_admitted()),',
             'PlacedStep::NotGranted => {}\n            PlacedStep::AnotherCaller => return Err(not_admitted()),'),
            ("a grant over one database creates only the database that it names",
             'capability.covers_database(database.0.into_bytes(), &rtdb_domain::feed_key::at_birth(feed_key, database.0)),',
             'capability.may_cover_database(database.0.into_bytes()),'),
            ("a grant over one database binds only names that begin with its id",
             'name.map(|name| capability.binds_name(name.as_str()))',
             'name.map(|_| true)'),
            ("a drop is judged before the suspension is marked, so a refused one leaves it as it was",
             'self.judge_drop(&observed, unparkable, evidence)?;',
             ""),
            ("a drop is judged before the suspension is marked, so a refused one leaves it as it was",
             "observed.standing.relied_on_by(SuspensionOrder::Drop, next_version)?",
             "observed.standing.relied_on_by(SuspensionOrder::Drop, version)?"),
            ("a rebuild that finds a suspension marks it before it learns the fence",
             "current.relied_on_by(identity.began_by.freeze(), next_version)?",
             "None"),
            ("a restore that was given up has a final answer of its own",
             "public::RESTORE_GIVEN_UP",
             "Kind::Conflict(ConflictKind::Conflict)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "self.role_rights().admits_lifecycle(self.role.coverage.reach(), verb)",
             "self.role_rights().holds_lifecycle(verb)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "self.check(now)?;\n        Ok(self.orders_lifecycle(verb))",
             "Ok(self.orders_lifecycle(verb))"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "RoleRights::assigned(self.role.rights, self.role.access)",
             "RoleRights::assigned(RightSet::ALL, self.role.access)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "self.role_rights().holds_lifecycle(verb)", "self.role_rights().holds_lifecycle(AccessVerb::Read)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "self.role.coverage.admits(AccessTarget::Database { id, birth_key })",
             "self.may_cover_database(id)"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (replacement,))

    def test_every_hosted_lifecycle_request_asks_the_audience_first(self):
        unasked = "a lifecycle request that asks for no audience"
        late = "a lifecycle request that reaches the desk, a placement or a record before its audience"
        for original in (
            "self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;",
            "self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
            'self.require_reach_or_own_order(capability, creator, req.database, &key, OwnOrder::SuspendDatabase(req.database))\n'
            '                    .await.map_err(Refused::before_order)?;',
        ):
            for law in (unasked, late):
                self.check_forbidden_replacements("lifecycle-receipts", law, original, ("",))
        self.check_forbidden_replacements("lifecycle-receipts", "a lifecycle read that holds something which can order",
            "    pub(super) desk: DeskReads,", ("    pub(super) desk: Arc<LifecycleDesk>,",))
        self.check_forbidden_replacements("lifecycle-receipts", "a read view that hands out what it wraps, or an order",
            "    pub fn cell(&self) -> &Cell { self.0.cell() }", ("    pub fn desk(&self) -> &LifecycleDesk { &self.0 }",))
        # A new request that asks nothing, one that asks too late, and one that hides under a wildcard.
        first = "            Request::Suspend(req) => self.dispatch_suspend(caller, creator, capability, acts, req).await,\n"
        self.check_forbidden_replacements("lifecycle-receipts", unasked, first, (
            "            Request::Merge(req) => self.merge(caller, req).await,\n" + first,
        ))
        self.check_forbidden_replacements("lifecycle-receipts", late, first, (
            "            Request::Merge(req) => {\n"
            "                let head = self.desk.read(caller, req.read()).await;\n"
            "                self.require_reach(capability, creator, req.db).await?;\n"
            "                render(head)\n            }\n" + first,
        ))
        self.check_forbidden_replacements("lifecycle-receipts", "a lifecycle dispatch with an arm that names no request", first, (
            "            other => self.extension(caller, other).await,\n" + first,
        ))

    def test_terminal_principal_revocation_mutants(self):
        for law, original, mutants in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', ('unchecked',)),
            (
                "conditional creation and exact conflict readback return the winning terminal row",
                "::Applied(_) => Ok(proposed),\n            SendOutcome::NotApplied => read_revocation(&register, cell, &key).await,",
                ("::Applied(_) => Ok(proposed),\n            SendOutcome::NotApplied => Ok(proposed), ",),
            ),
            (
                "every page adds exactly its supplied key count to the same set",
                "keys = take_page(keys, page.keys)?;",
                ("keys = take_page(BTreeSet::new(), page.keys)?;", ""),
            ),
            (
                "every page adds exactly its supplied key count to the same set",
                "revocations_step::distinct_page(prior, supplied, keys.len())",
                ("true", "revocations_step::distinct_page(prior, supplied, prior + supplied)"),
            ),
            (
                "an unknown create reads the same write and verifies only a settled row",
                "revocations_step::settled_row(found(register.settle(&prepared).await))",
                ("Some(proposed)", "revocations_step::settled_row(found(register.settle(&another).await))"),
            ),
            (
                "an unknown create reads the same write and verifies only a settled row",
                "verify_revocation_row(cell, &key, row)",
                ("Ok(row)",),
            ),
            (
                "both full scans must agree before reading the immutable rows",
                "if keys != scan(&register, &prefix).await? {",
                ("if false {",),
            ),
            (
                "one deadline covers both scans and every verification read",
                "self.store.space().within(crate::timing::ACT_TIMEOUT, async {\n            let register = self.revocations();",
                ("(async {\n            let register = self.revocations();",),
            ),
            (
                "one deadline covers both scans and every verification read",
                "            for key in keys {\n                tokio::task::consume_budget().await;",
                ("            for key in keys {",),
            ),
            (
                "one deadline covers both scans and every verification read",
                "    loop {\n        tokio::task::consume_budget().await;\n        let page",
                ("    loop {\n        let page",),
            ),
            (
                "incomplete listings and unknown or repeated continuations cannot certify absence",
                "page.unreadable, page.missing_names, page.child_prefixes.len()",
                ("0, page.missing_names, page.child_prefixes.len()", "page.unreadable, false, page.child_prefixes.len()",
                 "page.unreadable, page.missing_names, 0"),
            ),
            (
                "only a nonzero row identity at its exact cell and principal key can enter a snapshot",
                "row.revocation_id().as_u128(), row.cell() == cell.as_str(), row",
                ("1, row.cell() == cell.as_str(), row", "row.revocation_id().as_u128(), true, row"),
            ),
            (
                "only a nonzero row identity at its exact cell and principal key can enter a snapshot",
                " && revocation_key(cell, row.principal())? == *key",
                ("",),
            ),
            (
                "current actor admission checks membership and the current terminal row for the exact principal",
                "revocations_step::may_act(principal.is_some(), revoked)",
                ("revocations_step::may_act(true, revoked)", "revocations_step::may_act(principal.is_some(), false)"),
            ),
            (
                "the snapshot draws its canonical principal order from the fold key",
                "self.rows.insert(row.principal, (row, at));",
                ("self.rows.insert([0; 32], (row, at));",),
            ),
            (
                "the snapshot draws its canonical principal order from the fold key",
                "self.rows.rows().map(|(row, _)| row)",
                ("self.rows.rows().map(|(row, _)| row).skip(1)",),
            ),
            (
                "a stored revocation encodes and decodes the very same UUID",
                "Uuid::from_bytes(id.0).serialize(serializer)",
                ("Uuid::nil().serialize(serializer)",),
            ),
            (
                "a stored revocation encodes and decodes the very same UUID",
                "Uuid::deserialize(deserializer).map(UuidKey::from)",
                ("Uuid::deserialize(deserializer).map(|_| UuidKey([0; 16]))",),
            ),
            (
                "row admission forwards the whole identity and returns the stored UUID bytes",
                "Self::identified_by(cell, principal, UuidKey::from(revocation_id))",
                ("Self::identified_by(cell, [0; 32], UuidKey::from(revocation_id))",
                 "Self::identified_by(cell, principal, UuidKey::from(Uuid::nil()))"),
            ),
            (
                "row admission forwards the whole identity and returns the stored UUID bytes",
                "Uuid::from_bytes(self.revocation_id.0)",
                ("Uuid::nil()",),
            ),
            (
                "restamping preserves every key and row and replaces only the observation",
                "self.rows.iter().map(|(principal, (row, _))| (*principal, (row.clone(), at)))",
                ("self.rows.iter().skip(1).map(|(principal, (row, _))| (*principal, (row.clone(), at)))",
                 "self.rows.iter().map(|(_, (row, _))| ([0; 32], (row.clone(), at)))"),
            ),
            (
                "a complete observation must preserve every immutable ordered row before producing a delta",
                "preserves(view.get(&held.principal()).map(|row| row == held))",
                ("view.get(&held.principal()).is_some_and(|row| row != held)", "view.get(&held.principal()).is_none()",
                 "preserves(view.get(&held.principal()).map(|_| true))"),
            ),
            (
                "a complete observation must preserve every immutable ordered row before producing a delta",
                "!self.0.rows().all(|(held, _)|",
                ("!self.0.rows().any(|(held, _)|",),
            ),
            (
                "a complete observation must preserve every immutable ordered row before producing a delta",
                "addition(self.get(&row.principal()), row)",
                ("Some(row)", "addition(None, row)"),
            ),
            (
                "a complete scan is accepted under the latest observation guard",
                "match seeing(observed.covers(accepted),",
                ("match seeing(true,", "match seeing(accepted.covers(&observed),"),
            ),
            (
                "a private Control order keeps its cell observation guard through the conditional write",
                "let outcome = use_current(current)?.await;\n        drop(held);\n        outcome",
                ("let write = use_current(current)?;\n        drop(held);\n        write.await",),
            ),
            (
                "the register assembly starts with its supplied store and a fresh observation guard",
                "shared, revocation_observations: Arc::default(),",
                ("shared: RegisterStore::in_memory(), revocation_observations: Arc::default(),",),
            ),
            (
                "all Control facades from one register assembly share accepted observations",
                ".with_revocation_observations(Arc::clone(&self.revocation_observations));",
                (".with_revocation_observations(Arc::default());",),
            ),
            (
                "writers can read and only Control can conditionally create terminal rows",
                "(Control, CellTrustCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),",
                ("(Control, CellTrustCreateOnly) => Grant::write(Scope, Write::Conditional, Scope),",),
            ),
            (
                "the bucket denies writes by other principals and all swaps and deletions at the revocation prefix",
                'delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], resources.clone(), None))',
                ('delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObject"], resources.clone(), None))', ""),
            ),
        ):
            self.check_rejected_replacements("terminal-principal-revocations", law, original, mutants)

    def test_root_observation_cell_mutants(self):
        for law, original, mutant in (
            ("observations use the authenticated source cell and signer pool",
             "let cell = CellName::try_from(self.cell.as_str().to_owned())?;\n        let pool = PoolName",
             "let cell = CellName::try_from(self.pool.as_str().to_owned())?;\n        let pool = PoolName"),
            ("a bearer of another cell or pool, or one that would retire pools, is refused",
             "claims.cell == *policy.cell(), subject", "true, subject"),
            ("a bearer of another cell or pool, or one that would retire pools, is refused",
             "claims.pool_ceiling.admits(policy.pool()), claims", "true, claims"),
            ("a bearer of another cell or pool, or one that would retire pools, is refused",
             "claims.rights.contains(Right::RetirePool), current", "false, current"),
            ("advancing one cell's observation cannot use another cell's higher version",
             "last.cell() == roots.cell(), last.pool() == roots.pool(),", "true, last.pool() == roots.pool(),"),
            ("the pool signer is taken only from a fresh observation",
             "Observation::Fresh { started, signer, .. } if started.until(POLICY_REFRESH, &self.monotonic).is_some() =>",
             "Observation::Fresh { signer, .. } =>"),
        ):
            self.check_rejected_replacements("authz-root-observation-cell", law, original, (mutant,))

    def test_operator_plane_has_one_complete_service_and_preserves_client_lifecycle(self):
        def methods(package):
            schema = (ROOT / f"rust/proto/rtdb.{package}.v1.proto").read_text()
            return set(re.findall(r"^\s*rpc (\w+)\(", schema, re.M))

        commands = methods("operator")
        self.assertTrue({"Create", "Drop", "Fork", "Restore", "Move", "Drain", "RetirePool", "FinishBlock"} <= commands)
        self.assertEqual(commands & (methods("admin") | methods("maintenance")), set())
        self.assertEqual(methods("admin"), {"DatabaseStatus", "AdvanceRetentionFloor", "CreateDatabase", "DeleteDatabase",
                                            "ForkDatabase", "RestoreDatabase", "SuspendDatabase", "ResumeDatabase",
                                            "FailoverRegion"})
        self.assertEqual(methods("peer"), {"Mark", "PoolWatch", "FeedPosition", "Route", "RouteChanges",
                                           "RouteSnapshot", "PoolEnvelope"})
        wire = (ROOT / "rust/crates/wire/src/operator_client.rs").read_text()
        listed = wire.split("macro_rules! control_methods {", 1)[1].split("\n}\n", 1)[0]
        controls = dict(re.findall(r"^ +\w+ ([A-Z_]+) (\w+)\(\w+\) -> \w+,$", listed, re.M))
        self.assertIn("    control_methods!(paths);", wire)
        self.assertIn("    control_methods!(control_clients);", wire)
        alone = dict(re.findall(r'pub const (\w+): &str = "/rtdb\.operator\.v1\.Operator/(\w+)";', wire))
        self.assertEqual(set(alone), set(re.findall(r'unary!\(\w+, operator_paths::(\w+),', wire)))
        self.assertEqual(set(controls) & set(alone), set())
        routes = controls | alone
        self.assertEqual(set(routes.values()), commands)
        server = (ROOT / "rust/crates/adapter-services/src/admin/operator.rs").read_text()
        self.assertEqual(sorted(routes), sorted(re.findall(r"^    \(path::(\w+), (?:command|authorized)!", server, re.M)))

    def test_operator_authority_mutants(self):
        for law, original, mutant in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', 'unchecked'),
            ("only a same-cell operator certificate admits a connection",
             'let actor = CertifiedOperator::verify(self.control.trust(), chain, now)?;', 'unchecked'),
            ("administration requires a live operator of the exact cell",
             'actor.cell.as_str(), cell.as_str(), &operation.target', 'cell.as_str(), cell.as_str(), &operation.target'),
            ("administration requires a live operator of the exact cell",
             'permit.advance(accepted, now)?;', 'unchecked'),
            ("expired authority is refused at equality",
             '!operator_step::is_live(now.as_micros(), certificate_cutoff(self.actor.not_after).as_micros())', 'unchecked'),
            ("expired authority is refused at equality",
             'certificate_cutoff(self.actor.not_after).as_micros())', 'self.actor.not_after.as_micros())'),
            ("every permit use checks current terminal membership of the same cell",
             'accepted.get(&self.actor.revocation_principal()).is_some()', 'unchecked'),
            ("the actor retains its named principal across renewal",
             '.chain_update(self.name.as_bytes())', 'unchecked'),
            ("each admin operation carries its typed target, write effect and exact request digest",
             'request: rtdb_trust::operator::request_digest(request)?', 'request: [0; 32]'),
            ("Control authorizes each exact admin command under current revocations",
             'self.authorize_operator(actor, administration::operation(&request)?).await?',
             'self.authorize_operator(actor, administration::operation(&Request::ReadStoreAdmission {})?).await?'),
            ("both receipts and the lifecycle desk use the certified actor",
             'principal: permit.actor().principal()', 'unchecked'),
            ("Move admits the certified actor before its desk can answer a no-op",
             'data_pool(to_pool.as_str())?;\n                self.require_operator(operator).await?;', 'unchecked'),
            ("admin checks current terminal membership at dispatch and release",
             'behind_what_stands(operator.permit.writes(), self.advance_operator(&operator.permit).await)?;', 'let _ = operator;'),
            ("terminal use claims under the same lock as observation advancement",
             'self.revocation_observations.claim(&observed, use_current)', 'unchecked'),
            ("operator Create provisions the certified creator without additional grants",
             'key_digest: actor.proved_key()', 'key_digest: [0; 32]'),
            ("the operator listener performs mutual TLS before constructing the actor",
             'actor: operator_actor(&certified)', 'unchecked'),
            ("the listener names the actor by the certified name, key and cutoff",
             'WallTime::from_system_time(operator.not_after())', 'WallTime::MAX'),
            ("the actor carries the certified name, key and cutoff",
             'pub fn from_handshake(cell: CellName, name: String, key: KeyDigest, not_after: WallTime) -> Self {\n        Self { cell, name, key, not_after }',
             'pub fn from_handshake(cell: CellName, name: String, key: KeyDigest, not_after: WallTime) -> Self {\n        Self { cell, name, key: [0; 32], not_after }'),
            ("maintenance rechecks the Control registration before each action",
             'self.agent.admits_control(peer).await', 'unchecked'),
            ("Control rechecks the operator permit before sending maintenance",
             'plane.advance_operator(permit).await', 'unchecked'),
            ("a block flush checks the grant before lookup and the current attachment before use",
             'check_attachment(&principal, &database, node,', 'unchecked'),
            ("operator requests check retired fields before dispatch",
             'checked_codec(), limit, limit', 'ProstCodec::default(), limit, limit'),
            ("operator requests check retired fields before dispatch",
             '(ROUTES[at].1)(self.clone(), http)', '(ROUTES[0].1)(self.clone(), http)'),
            ('block flush passes the sole configured account',
             'step::flush_account(false, values.next(), values.next().is_some())', 'step::flush_account(false, values.next(), false)'),
            ('pool retirement uses the requested pool and mode under one permit',
             'retire_pool(permit, pool, mode, body.retry_key)', 'retire_pool(permit, pool, rtdb_cell::lifecycle::desk::PoolRetirement::BeginDrain, body.retry_key)'),
            ("operator replies check retired fields before release",
             'OperatorClient<F>, CheckedReplyCodec, CheckedReplyCodec::new', 'OperatorClient<F>, ProstCodec, ProstCodec::new'),
            ("each typed RPC advances its permit before release",
             'advance_operator(&$p).await', 'unchecked'),
            ("a write call of the operator service ends as a typed write status",
             'Write, WriteStatus, WriteStatus::into_status,', 'Write, Status, std::convert::identity,'),
            ("a node that ended a maintenance call without a typed error leaves it open",
             '.map_err(WriteStatus::of_node)', '.map_err(WriteStatus::refused)'),
            ("an operator's Move of a database that this node does not hold is no success",
             'HandedOver::NotHeld => Err(Anomaly::from_code(', 'HandedOver::NotHeld => Ok(()), _ => Err(Anomaly::from_code('),
            ("a handover that failed behind its fence may have moved the database",
             'Err(MayStand::behind(refused.unwrap_or_else(dispatch_unavailable)).into_anomaly())', 'Err(refused.unwrap_or_else(dispatch_unavailable))'),
            ("a failed withdrawal leaves the move outcome uncertain after release",
             'stopped.map_err(Anomaly::with_prior_use_unknown)?;', 'stopped?;'),
            ("a failed withdrawal leaves the move outcome uncertain after release",
             'self.release(db).await;\n        stopped.map_err', 'stopped.map_err'),
            ("a failed park checks release of the original tenure under the database turn",
             'occupancy.releases(seated.writer_epoch())', 'occupancy.releases(0)'),
            ("a failed park checks release of the original tenure under the database turn",
             'behind_what_stands(closed, parked)', 'parked'),
            ("vacancy or another epoch releases the original tenure while adapter handoff retains it",
             'Self::Occupied(held) => held.0 != epoch,', 'Self::Occupied(_) => false,'),
            ("vacancy or another epoch releases the original tenure while adapter handoff retains it",
             'Self::HandedOff => false,', 'Self::HandedOff => true,'),
            ("vacancy or another epoch releases the original tenure while adapter handoff retains it",
             'Self::Vacated => true,', 'Self::Vacated => false,'),
            ("only the owner of an edit can say that it was not applied",
             'Fate::Unknown { .. } => RefusalEffect::MayHaveApplied', 'Fate::Unknown { .. } => RefusalEffect::NotApplied'),
            ("only the owner of an edit can say that it was not applied",
             'None => Self(unsettled_write_status(status))', 'None => Self(status)'),
        ):
            self.check_rejected_replacements("operator-authority", law, original, (mutant,))
        forged = "let actor = rtdb_trust::operator::OperatorActor::from_handshake(&forged);"
        forbid = next(check for check in json.loads((RULES / "operator-authority.json").read_text())["checks"]
                      if "forbid" in check)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "operator-authority.json"
            manifest.write_text(json.dumps({"checks": [forbid]}))
            for relative in ("rust/crates/adapter-services/src/admin/root_admin.rs", "rust/crates/trust/src/operator.rs",
                             "rust/crates/cell/src/control.rs"):
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text((ROOT / relative).read_text())
            self.assertEqual(check_shell(SourceTree(root), manifest), [])
            control = root / "rust/crates/cell/src/control.rs"
            control.write_text(control.read_text() + "\nfn forged() {\n    " + forged + "\n}\n")
            self.assertTrue(any("forbidden an operator actor built outside the admitted operator channel" in failure
                                for failure in check_shell(SourceTree(root), manifest)))

    def test_cell_peer_admission_mutants(self):
        for shell, law, original, mutant in (
            ("tenure-fences", "the framed TLS dial independently checks the cell",
             "if !peer_step::may_connect(same_cell(&peer.scope.cell, &own.scope.cell), peer.scope.same_pool(&own.scope), peer.shares_home(&own)) {",
             "if false {"),
            ("n1-idle-floor", "The listener verifies the presented chain and installs its certificate expiry",
             "if !peer_step::may_connect(same_cell(&peer.scope.cell, &own.scope.cell), peer.scope.same_pool(&own.scope), peer.shares_home(&own)) {",
             "if false {"),
            ("cell-ingress", "the ingress dials an authenticated member of the exact pool in its own cell",
             "self.admission.admit(stream, Usage::Server)", "unchecked_channel(stream)"),
            ("terminal-principal-revocations", "only a same-cell operator certificate admits a connection", 'let actor = CertifiedOperator::verify(self.control.trust(), chain, now)?;', "unchecked"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_cell_and_health_work_class_mutants(self):
        for law, original, mutant in (
            ("Cell counts calls to the real protected log port",
             "self.opens.fetch_add(1, Ordering::Relaxed);", ""),
            ("denied Route opens no logs in either world",
             "assert_eq!((before_access.opens(), after_access.opens()), (0, 0));", ""),
            ("denied archive feeds preserve the baseline in both worlds",
             "assert_eq!((before_access.opens(), after_access.opens()), opens_before);", ""),
            ("the permitted archive feed exercises the counted log port",
             "assert!(after_access.opens() > opens_before.1);", ""),
            ("the absent world has the same public probes",
             "assert_eq!(healthy, absent);", ""),
            ("the failed private world has the same public probes",
             "assert_eq!(failed, absent);", ""),
            ("authenticated metrics requests find no route",
             'http::Method::GET, "metrics", http::StatusCode::NOT_FOUND',
             'http::Method::GET, "metrics", http::StatusCode::OK'),
        ):
            self.check_rejected_replacements("cell-health-work-classes", law, original, (mutant,))

    def test_authority_cut_mutants(self):
        holder = ("let holder = desk.key_holder(caller, key, self.plane.chain_judge(&pool)).await"
                  ".map_err(Anomaly::with_prior_use_unknown)?;\n        ")
        for call in (holder + "let birth = records.receipt_birth(", holder + "holder.require_covered(&birth)?;\n"):
            guarded = ("records.require_active_authority_cut(cell).await.map_err(Anomaly::with_prior_use_unknown)?;\n"
                       "        let desk = &self.plane.desk;\n        " + call)
            self.check_rejected_replacements(
                "authz-receipt-birth", "the protected peer checks the live data node before reading or binding",
                guarded, ("let desk = &self.plane.desk;\n        " + call,),
            )
        for original, mutant in (
            ("desk.told_birth(&holder, &pool, birth).await", "Ok(birth)"),
            ("holder.require_covered(&birth)?;\n", "\n"),
            ("desk.told_birth(&holder, &pool, Some(bound)).await", "Ok(Some(bound))"),
        ):
            self.check_rejected_replacements(
                "authz-receipt-birth", "the protected peer checks the live data node before reading or binding",
                original, (mutant,),
            )
        for law, original, mutant in (
            ("Control-only register keys are cell scoped",
             "Self::CellControlOnly => ScopeKind::Cell,", "Self::CellControlOnly => ScopeKind::Pool,"),
            ("provider custody follows the authority-cut locator",
             "let authority_cut = cell_family(ControlFamily::AuthorityCut.declaration()).resource();",
             "let authority_cut = cell_family(ControlFamily::PrincipalReceiptBirth.declaration()).resource();"),
            ("provider custody restricts observation and order to Control",
             "vec![authority_cut.clone()], Condition::OutsideControl)", "vec![authority_cut.clone()], Condition::Node)"),
            ("provider custody denies removing either the cut object or any version",
             'vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], vec![authority_cut], None)',
             'vec!["s3:DeleteObject"], vec![authority_cut], None)'),
            ("the mounted policy denies removal of the exact cut family without exception",
             'cell-control/rtdb-cell-records/authority-cut/*"])}},',
             'cell-control/rtdb-cell-records/principal-receipt-birth/*"])}},'),
            ("the authority transition is in one nondeletable Control-only register",
             'WriteDiscipline::Cas, OWNER, "authority-cut", 1',
             'WriteDiscipline::CasThenDelete, OWNER, "authority-cut", 1'),
            ("cut addresses exclude predecessor identity and every item supplies evidence",
             "(item.family, item.owner, item.resource)", "(item.family, item.owner, item.resource, item.predecessor)"),
            ("cut addresses exclude predecessor identity and every item supplies evidence",
             "address(left) < address(right)", "address(left) <= address(right)"),
            ("cut addresses exclude predecessor identity and every item supplies evidence",
             "&item.owner, &item.resource, &item.predecessor", "&item.owner, &item.resource, &item.owner"),
            ("the cut measures and strictly orders the exact successor roster",
             "self.successor_owners.len(),", "1,"),
            ("the cut measures and strictly orders the exact successor roster",
             "self.successor_owners.is_sorted_by(|left, right| left < right)",
             "self.successor_owners.is_sorted_by(|left, right| left <= right)"),
            ("the old inventory requires a complete scan of every family",
             "!Family::ALL.iter().all(|family| self.complete_scans.get(family).is_some_and(nonzero))",
             "!self.complete_scans.values().all(nonzero)"),
            ("terminal revocations and folds can only be imported or quarantined",
             "Self::Quarantined(proof) => (Disposed::CarriedOn, proof)", "Self::Quarantined(proof) => (Disposed::Retired, proof)"),
            ("activation validates the matching inventory including fenced holders",
             "self.legacy.iter().map(|(item, _)| item).eq(plan.legacy.iter())", "true"),
            ("activation validates the matching inventory including fenced holders",
             "self.legacy.iter().all(|(item, disposition)| disposition.valid(item.family))", "true"),
            ("activation requires both exact inventories and every disposition and predecessor",
             "same_inventory && same_owners && disposed && installed", "same_inventory && same_owners && installed"),
            ("activation validates the matching inventory including fenced holders",
             "disposes(how, family, nonzero(&proof))", "disposes(how, Family::Writers, nonzero(&proof))"),
            ("the same plan and installed successor predecessors precede the activation CAS",
             "HeldCut::Closing { same_plan: held == plan }", "HeldCut::Closing { same_plan: true }"),
            ("the same plan and installed successor predecessors precede the activation CAS",
             "activating(held.map(|cut| cut.compared(plan, Some(closure))), unavailable())", "Ruling::Write(())"),
            ("the same plan and installed successor predecessors precede the activation CAS",
             "self.installed.iter().map(|(owner, _)| owner).eq(plan.successor_owners.iter())", "true"),
            ("the same plan and installed successor predecessors precede the activation CAS",
             "self.installed.iter().all(|(_, predecessor)| nonzero(predecessor))", "true"),
            ("an active epoch reopens only against the exact authenticated successor predecessor",
             "incarnation != plan.successor || closure.installed.binary_search(&(owner, restored_predecessor)).is_err()",
             "incarnation != plan.successor"),
            ("a fresh plan follows two complete scans that find no authority record",
             "if !self.scan_authority_records(cell).await?.is_empty() {", "if false {"),
            ("the fresh scan covers every pool scope of each pool-scoped evidence family",
             'let pool_keys = self.store().list_all(&format!("{}/{}/", RegisterNamespace::ROOT, ScopeKind::Pool)).await?;',
             "let pool_keys: Vec<String> = Vec::new();"),
            ("only the recorded fresh plan completes without legacy closure evidence",
             "plan.legacy.len(),", "0,"),
            ("only the recorded fresh plan completes without legacy closure evidence",
             "plan.successor_owners == [owner]", "true"),
            ("bootstrap requires zero legacy items and the sole fresh grant root",
             "    legacy_count == 0 && sole_grant_root && empty_scans\n}", "    sole_grant_root && empty_scans\n}"),
            ("any other closing plan stays closed",
             "let Some(closure) = fresh_closure(cell, &plan) else { return Ok(AuthorityEpoch::LegacyClosed) };",
             "let closure = CutClosure { legacy: Vec::new(), installed: Vec::new() };"),
            ("the register checks the root snapshot before both encoding and admission",
             "if !valid_snapshot(incarnation, roots) {", "if false {"),
            ("the register checks the root snapshot before both encoding and admission",
             "if !valid_snapshot(incarnation, &roots) {", "if false {"),
            ("root admission receives the exact incarnation and checked set",
             "incarnation.as_u128(), roots.valid(), roots.version(), usize::from(roots.issuer().is_some())",
             "incarnation.as_u128(), roots.valid(), roots.version(), 0"),
            ("root admission receives the exact incarnation and checked set",
             "roots.valid(), roots.version()", "true, roots.version()"),
            ("the empty predecessor stays unpublished",
             "roots_step::is_published(roots.version())", "true"),
            ("a root edit needs the installed stream predecessor",
             ".ok_or_else(epoch_closed)?;", ".unwrap_or_else(|| unreachable!());"),
            ("a successor keeps the observed incarnation",
             "GrantRootRegisters::new(&self.grants.registers).encode(observed.incarnation, &value)?", "GrantRootRegisters::new(&self.grants.registers).encode(Uuid::nil(), &value)?"),
            ("the installed predecessor never changes incarnation",
             "roots_step::installed_epoch(held, incarnation.as_u128())", "held.is_some()"),
            ("a data host observes the stream it read",
             "PoolPolicy::new(cell, pool, held.value.roots, signer).in_stream(stream)", "PoolPolicy::new(cell, pool, held.value.roots, signer)"),
            ("the stream predecessor is installed before activation",
             "install_epoch(cell, plan.successor).await?;", ""),
            ("a root monitor never switches streams",
             "last.stream().map(|stream| roots.stream() == Some(stream)),", "None,"),
            ("the permit captures the lease and both version coordinates of its observation",
             "positions: observation.versions(),", "positions: PolicyVersions::default(),"),
            ("the permit captures the lease and both version coordinates of its observation",
             "roots: Arc::clone(role.source()),", "roots: other_source,"),
            ("a configured grant id commits the account, key and contents",
             "rights: rights.bits(), control,", "rights: 0, control,"),
            ("Control opens the authority epoch before its first grant root",
             "let active = match plane.open_authority_epoch().await? {",
             "let active = match Ok::<_, Anomaly>(rtdb_cell::records::AuthorityEpoch::LegacyClosed)? {"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.check()?;\n                }\n                let grant = policy.grant_on(database);",
             "let _ = cell;\n                }\n                let grant = policy.grant_on(database);"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.check()?;\n                }\n                Some(policy.grant_on(database).control)",
             "let _ = cell;\n                }\n                Some(policy.grant_on(database).control)"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.check()?;\n                }\n                if let Some(credentials) = refresh {",
             "let _ = cell;\n                }\n                if let Some(credentials) = refresh {"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "Some(policy.grant_on(database).control)", "Some(DatabaseControl::Granted)"),
            ("the configured grant digest binds the actor to the deciding entry and its name",
             "let (key, grant) = self.deciding(database);", "let (key, grant) = self.deciding(\"*\");"),
            ("the configured grant digest binds the actor to the deciding entry and its name",
             "grant.digest(actor, key)", "grant.digest(actor, database)"),
            ("configured access requires the observed digest in an active stream",
             "self.roots.configured_policy, digest)", "self.roots.configured_policy, &[0; 32])"),
            ("configured access requires the observed digest in an active stream",
             "decision::agreement(self.stream.is_some(),", "decision::agreement(true,"),
            ("Control records the configured policy after the assignment-root genesis",
             "plane.record_configured_policy(configured_access.policy_digest(&realm)?).await?;", "let _ = (&configured_access, &realm);"),
            ("the grant-root set carries accepted terminal revocations without removing or replacing a row",
             "for row in &self.revocations {\n            carried.observe(row.clone())?;\n        }",
             "for row in &self.revocations[..0] {\n            carried.observe(row.clone())?;\n        }"),
            ("the grant-root set carries accepted terminal revocations without removing or replacing a row",
             "!decision::extends_revocations(carried.delta(accepted)?.len())", "false"),
            ("a data host reads terminal revocations from its grant-root observation",
             "for row in self.roots.revocations() {", "for row in self.roots.revocations().iter().take(0) {"),
            ("a carry of revocations that lost to another publication is repeated over the set that won",
             "held = roots_step::revocation_retry_step(lost_to, winner.value.version(), winner, error)?;", "return Err(error);"),
            ("Control start carries its accepted terminal revocations",
             "plane.carry_terminal_revocations().await?;", ""),
            ("Control carries what the published grant roots lack at a steady pace",
             "plane.run_revocation_carry(cancellation).await;", "let _ = (&plane, cancellation);"),
            ("a carry of revocations that keeps failing reaches an operator",
             "let open = failed.iter().map(|_| ()).collect();", "let open = BTreeSet::new();"),
            ("a configured session authorizes the requested rights on the attached database",
             "principal.authorize_scoped(database.name(), needed)", "principal.authorize_scoped(database.name(), RightSet::only(Right::Read))"),
        ):
            self.check_rejected_replacements("authz-authority-cut", law, original, (mutant,))

    def test_public_health_uses_listener_lifecycle_mutants(self):
        for law, original, mutant in (
            ("the bound listener passes only its shutdown signal to public probes",
             "let health = Arc::new(HealthApplication { checks: HealthChecks::new(cancellation.clone()) });",
             "let health = Arc::new(HealthApplication { checks: HealthChecks::new(node.clone()) });"),
            ("the three public routes delegate to the process probe source",
             '"/healthz/alive" => Probe::Alive,',
             '"/healthz/alive" => Probe::Ready,'),
            ("public readiness reads the listener shutdown signal",
             "checks_step::response(checks_step::Probe::Ready, self.shutdown.is_cancelled())",
             "checks_step::response(checks_step::Probe::Ready, false)"),
            ("public liveness reports the running listener",
             "checks_step::response(checks_step::Probe::Alive, false)",
             "checks_step::response(checks_step::Probe::Ready, false)"),
        ):
            self.check_rejected_replacements("public-health", law, original, (mutant,))

    def test_founder_edits_use_the_verified_cas_predecessor(self):
        shell = "founder-authority"
        for law, original, mutants in (
            ("A committed founder is signed by the key certified for a same-cell Control process",
             "|| signer.key != key.digest()", ("|| false",)),
            ("A committed founder is signed by the key certified for a same-cell Control process",
             "signer.scope.cell.as_str() != cell.as_str()", ("false",)),
            ("A family member inherits the live signed declaration of its immutable founder",
             "birth_records::lineage_of(domain, member.0).await.map(Db)",
             ("birth_records::lineage_of(domain, member.0).await.map(|_| member)",)),
            ("A family member inherits the live signed declaration of its immutable founder",
             "records.founder_authority(cell, member_founder(domain, member).await?).await",
             ("records.founder_authority(cell, member).await",)),
            ("Control creates a founder only for an unrouted free id and reopens the founder for an occupied id",
             "if records.read_route(&cell, db).await?.is_some() {",
             ("if false {",)),
            ("Control creates a founder only for an unrouted free id and reopens the founder for an occupied id",
             "match read_birth_slot(&records, &cell, db).await? {",
             ("match BirthSlot::Free {",)),
            ("Hosted Create installs the founder authority before sending the lifecycle act",
             "self.commission(pool, db, FounderBirth { name, access, statement, claim: *claim }).await?;",
             ("",)),
            ("Hosted Create installs the founder authority before sending the lifecycle act",
             "records.create_founder_authority(&cell, db, pool, initial_bound, control).await?;",
             ("",)),
            ("Control selects the initial founder bound from the exact birth reservation",
             "named.and_then(|birth| birth.provisioned).filter(|birth| &birth.pool == pool)",
             ("named.and_then(|birth| birth.provisioned)",)),
            ("Control selects the initial founder bound from the exact birth reservation",
             "declaration.stale_work_bound_micros",
             ("None",)),
            ("Operator Create submits the declared bound to receipt admission",
             "founder: FounderProvision::Declare { stale_work_bound_micros, id_chosen: false },",
             ("founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: false },", "founder: FounderProvision::Declare { stale_work_bound_micros, id_chosen: true },",)),
            ("The admitted Create records and reopens its exact founder provision before dispatch",
             "stale_work_bound_micros: *stale_work_bound_micros,",
             ("stale_work_bound_micros: None,",)),
            ("The admitted Create records and reopens its exact founder provision before dispatch",
             "let act = if first { act } else { act.retried() };",
             ("let act = if created_fresh { act } else { act.retried() };",)),
            ("Control selects the initial founder bound from the exact birth reservation",
             "reserved.stale_work_bound_micros == request.stale_work_bound_micros,",
             ("true,",)),
            ("The create-only founder entry starts at revision one with the selected bound",
             "let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), initial_bound)?;",
             ("let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), StaleWorkBound::Undeclared)?;",)),
            ("A lowering retains the typed outcome without replacing the signed declaration",
             "FounderEditOutcome::Lowered => FounderOutcome::BoundLowered,",
             ("FounderEditOutcome::Lowered => FounderOutcome::Accepted(self.authority.clone()),",)),
            ("An operator raise keeps the exact client stamp and retry key under the Control principal",
             "key: rtdb_storage_encoding::ordered_hex::hex_bytes(&retry_key),",
             ("key: Uuid::new_v4().to_string(),",)),
            ("Control reopens each authenticated CAS predecessor and refuses rollback or equivocation",
             "current.entry_revision().get(), &current == previous,", ("current.entry_revision().get(), true,",)),
            ("An exact retained founder key returns its own disposition before checking the fresh predecessor",
             "next.action(receipt, request, current.entry_revision())", ("next.action(receipt, request, request.expected_revision)",)),
            ("An exact retained founder key returns its own disposition before checking the fresh predecessor",
             "return decision.open(cell, db, &trust)", ("return Ok(current)",)),
            ("An exact retained founder key returns its own disposition before checking the fresh predecessor",
             "FounderEdit::RaiseStaleWorkBound(bound).apply(current)?",
             ("FounderEdit::RaiseStaleWorkBound(bound).apply(previous)?", "FounderEdit::RaiseStaleWorkBound(0).apply(current)?",)),
            ("One tagged founder replacement commits the verified edit and original decision and collects only expired receipts",
             "self.decisions.retain(|held| live_decision(held.key.issued_at_millis, watermark));",
             ("self.decisions.clear();", "self.decisions.retain(|held| held.key.issued_at_millis >= watermark);")),
            ("One tagged founder replacement commits the verified edit and original decision and collects only expired receipts",
             "self.decisions.push(decision.clone());", ("",)),
            ("One tagged founder replacement commits the verified edit and original decision and collects only expired receipts",
             "next.record(watermark, &installed);", ("", "next.record(0, &installed);")),
            ("An exact retained founder key returns its own disposition before checking the fresh predecessor",
             "decision.request.expected_revision.get(), decision.request.bound_micros",
             ("request.expected_revision.get(), decision.request.bound_micros", "decision.request.expected_revision.get(), request.bound_micros")),
            ("One tagged founder replacement commits the verified edit and original decision and collects only expired receipts",
             "return installed.open(cell, db, &trust);",
             ('let watermark = self.founder_receipt_watermark(&next.receipt_pool).await?;\n'
              '                receipt.check_admission(now_millis, max_future_skew_millis, watermark)?;\n'
              '                return installed.open(cell, db, &trust);',
              "return Ok(current);")),
            ("Birth opens the committed founder entry for the exact database and pool",
             "let founder = self.records.open_founder_birth(&self.cell, db, &self.pool).await?;",
             ("let founder = self.records.open_founder_birth(&self.cell, Db(uuid::Uuid::nil()), &self.pool).await?;",)),
            ("A founder write answers only at the trust revision its entry stands over",
             "if entry_settles(next.authority.trust_revision.get(), current.revision.get()) {", ("if true {",)),
            ("One tagged founder replacement commits the verified edit and original decision and collects only expired receipts",
             "self.settle_founder(cell, db, control).await?;\n                return installed", ("return installed",)),
            ("Only an accepted decision for this signed founder receives the renewed signature",
             "FounderOutcome::Accepted(held) => Some(held == previous)", ("FounderOutcome::Accepted(_) => Some(true)",)),
            ("Only an accepted decision for this signed founder receives the renewed signature",
             "decision.renew(&next.authority, &signed);", ("decision.renew(&signed, &signed);", "")),
            ("A retry checks the requested successor even after later rotations",
             "expected_revision.checked_add(1)", ("current.revision.checked_add(1)",)),
            ("A retry checks the requested successor even after later rotations",
             "observed.value.at(successor)", ("observed.value.at(current.revision)",)),
            ("A trust rotation extends the recorded predecessor under the current signing authority",
             "predecessor: Some(current.digest())", ("predecessor: None",)),
            ("History opening checks a continuous chain of trust revisions",
             "revision.predecessor == predecessor, canonical_roots", ("true, canonical_roots",)),
            ("Founder settlement requires current Control authority for the founder and ownership of the retry key",
             "caller.as_control(Some(receipt)) != CallerStep::Held", ("caller.as_control(None) != CallerStep::Held",)),
            ("a stale-work raise only changes the bound and advances the one revision by exactly one",
             "..current.clone()",
             ("..FounderAuthority::birth(current.cell.clone(), current.founder, current.stale_work_bound)?",)),
            ("a stale-work raise only changes the bound and advances the one revision by exactly one",
             "raise(held, requested, current.entry_revision.get())", ("raise(None, requested, current.entry_revision.get())",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_founder_birth_and_decode_check_the_same_database_rule(self):
        law = "The canonical founder birth body records the selected bound at revision one"
        for original, mutants in (
            ("founder_authority_step::names_database(u128::from_be_bytes(database))", ("true",)),
            ("founder_authority_step::names_database(u128::from_be_bytes(founder))", ("true",)),
            ("|| value.canonical_body() != body", ("",)),
        ):
            self.check_rejected_replacements("founder-authority", law, original, mutants)

    def test_pool_adoption_retries_maintenance(self):
        for original, mutant in (
            ("self.stage_moved_dues(&guard, pending.id()).await?;", ""),
            ("self.stage_moved_dues(&guard, pending.id()).await?;", "self.stage_moved_dues(&guard, uuid::Uuid::nil()).await?;"),
            ("Take::Stands => {}",
             "Take::Stands => return Ok(SealOutcome::Sealed { version: expected_version, lsn: through.0, writer_epoch: record.last_epoch() }),"),
            ("Some(State::Writing(_)) => LogAt::Taken,", "Some(State::Writing(_)) => LogAt::Source,"),
            ("reader.load_newest_root().await?;", ""),
            ("reader.due_report(Disposition::Parked)", "reader.due_report(Disposition::Serving)"),
            ("reader.applied_index_stages(&opener.buffers(), &opener.settings().memory).await?", "Vec::new()"),
        ):
            self.check_rejected_replacements(
                "pool-due-move", "a retried move arms what an earlier attempt left out", original, (mutant,),
            )

    def test_a_pool_move_never_completes_with_a_source_only_due(self):
        for law, original, mutants in (
            ("the writer park uses the same merge and home-history certification as the Cold park",
             "let writer_epoch = self.database.prepare_park().await?;",
             ("let writer_epoch = self.database.authority()?;",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "self.own.log.adopt(DatabaseId::from(db.0))", ("source.log.adopt(DatabaseId::from(db.0))",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "guard.check().await?;\n        let record = self.records.read_standing", ("let record = self.records.read_standing",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "held.is_order_of(&order_of(&guard, 0))", ("true",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "record.revision() != expected_version", ("record.revision() < expected_version",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "let through = Lsn(pending.through);", ("let through = Lsn(expected_version);",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "source.log.tip(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)? != through",
             ("false", "self.own.log.tip(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)? != through")),
            ("the destination pulls only the checked parked version from its admitted source",
             "movement_step::is_as_parked(tip.0, root.cursor().through().0, through.0)",
             ("movement_step::is_as_parked(through.0, root.cursor().through().0, through.0)",
              "movement_step::is_as_parked(tip.0, through.0, through.0)")),
            ("publication and cleanup follow successful adoption",
             "CarryTold::Adopted(end_position),\n                    Ok(_) => CarryTold::Odd,",
             ("CarryTold::Adopted(end_position),\n                    Ok(_) => CarryTold::Adopted(0),",)),
            ('a source hands over and clears exactly the dues that follow the database that moved',
             'if marker.moving_database() != Some(db) { continue; }', ('',)),
            ("a handed over due is removed only at the generation that was listed",
             "self.clear_generation(marker, *generation, Clearing::Dispose).await?", ("self.clear_disposed(marker).await?",)),
            ("a database's obligations move with it, and what is owed to its pool stays",
             "Self::Erasure | Self::Collect | Self::Maintenance | Self::PinExpiry",
             ("Self::Erasure | Self::Maintenance | Self::PinExpiry",
              "Self::Erasure | Self::Collect | Self::PinExpiry")),
            ("a database's obligations move with it, and what is owed to its pool stays",
             "| Self::RowExpiry | Self::FinishErase | Self::AfterErase | Self::ScopeJob | Self::IndexActivation => true,",
             ("=> true, Self::RowExpiry => false, Self::FinishErase | Self::AfterErase | Self::ScopeJob | Self::IndexActivation => true,",
              "| Self::RowExpiry | Self::FinishErase | Self::AfterErase | Self::ScopeJob => true, Self::IndexActivation => false,")),
            ("a database's obligations move with it, and what is owed to its pool stays",
             "Self::Dispose | Self::RegisterDisposal => false,", ("Self::Dispose | Self::RegisterDisposal => true,",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "let held = matches!(self.due_place(&work.marker).await, Ok(DuePlace::Held));",
             ("let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()); let held = false;",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "if held {\n            if let Some(waiting) = timers.retime",
             ("if false {\n            if let Some(waiting) = timers.retime",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Away, Ok(())),",
             ("Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Here, Ok(())),",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "DuePlace::Held => return Ok(FireOutcome::NotYet),\n            DuePlace::Elsewhere(pool) => {",
             ("DuePlace::Held => return Ok(FireOutcome::NotYet),\n            DuePlace::Elsewhere(_) if false => {",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "Some(db) => self.executor.due_place(db).await,", ("Some(_) => Ok(DuePlace::Here),",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "return self.executor.maintain(db, &MaintenanceWork::ActivateIndex(expiry)).await;",
             ("return Ok(FireOutcome::Done);",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "DueKind::RowExpiry => DuePurpose::RowExpiry { at_micros },",
             ("DueKind::RowExpiry => return Ok(FireOutcome::Done),",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "let end = claim_end(fired, after);",
             ("let end = claim_end(fired, PlaceAfter::Here);",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "observed.record.value.moving().is_some()", ("false",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "records.holds_incoming_dues(&self.cell, &self.pool, db).await?", ("false",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "if observed.left() {", ("if false {",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "records.read_route(&self.cell, db).await?.map(|route| route.value.pool)",
             ("records.read_route(&self.cell, db).await.unwrap_or(None).map(|route| route.value.pool)",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "Ok(DuePlace::left(&self.pool, routed))", ("Ok(DuePlace::Held)", "Ok(DuePlace::Here)")),
            ("a due that follows its database is written where the route names, and is armed only while the route stays",
             "_ => self.write_dues(&placed.pool, dues).await?,", ("_ => self.write_dues(unrouted.unwrap_or(&placed.pool), dues).await?,",)),
            ("a due that follows its database is written where the route names, and is armed only while the route stays",
             "if after == placed { return Ok(placed.pool); }", ("return Ok(placed.pool);",)),
            ("a due that follows its database has no other way into a queue",
             "if marker.kind.follows_database() {", ("if false {",)),
            ("a due whose database is elsewhere ends here only after it is armed there",
             "let placed = self.registers.arm_database_dues(&self.cell, db, Some(pool), &[due]).await?;", ("let placed = pool.clone();",)),
            ("a due whose database is elsewhere ends here only after it is armed there",
             "if placed == self.pool { FireOutcome::NotYet } else { FireOutcome::HandedOver }", ("FireOutcome::HandedOver",)),
            ("the source of a move arms what it holds in the destination, checks the move, and then removes the generation it read",
             "if registers.arm_database_dues(cell, db, None, &dues).await? != *guard.destination() {", ("if false {",)),
            ("the source of a move arms what it holds in the destination, checks the move, and then removes the generation it read",
             "guard.check().await?;", ("",)),
            ("the source of a move arms what it holds in the destination, checks the move, and then removes the generation it read",
             "let to = guard.destination();", ("let to = guard.source();",)),
            ("the source of a move arms what it holds in the destination, checks the move, and then removes the generation it read",
             "for expiry in &owed.index_stages {", ("for expiry in owed.index_stages.iter().take(1) {",)),
            ("a request for dues is judged for a live member of the asking pool, then counted, then decided from the records",
             "Needs::AskingPool => Membership::admits_published_peer(records, cell, wall, peer).await,", ("Needs::AskingPool => Ok(true),",)),
            ("a request for dues is judged for a live member of the asking pool, then counted, then decided from the records",
             "self.asked.take(&from, asked.works.len())?;", ("",)),
            ("every refusal before the right is proved is the same one",
             "Ok(asker) if may_ask(asker) => asker,", ("Ok(asker) => asker,",)),
            ("only a holder in the asking pool reaches the founder check",
             "self.holds(from, asked.asker).await?", ("self.holds(from, asked.database).await?", "self.holds(&self.pool, asked.asker).await?")),
            ("only a holder in the asking pool reaches the founder check",
             "named.map(|home| home == *pool), record.value.standing()?.is_ended()",
             ("Some(true), record.value.standing()?.is_ended()", "named.map(|home| home == *pool), true")),
            ("only a holder in the asking pool reaches the founder check",
             "asked_dues_step::family_check(held)", ("asked_dues_step::family_check(true)",)),
            ("a routed database must show departure instead of a terminal observation",
             "if routed { None }", ("if !routed { None }", "if routed { Some(true) }")),
            ("a routed database must show departure instead of a terminal observation",
             "let departed = if ended { false }", ("let departed = if !ended { false }",)),
            ("a held relative needs the same founder unless the target was disposed",
             "let kinship = if self.disposed(asked.database).await?", ("let kinship = if self.disposed(asked.asker).await?",)),
            ("a held relative needs the same founder unless the target was disposed",
             "self.same_family(asked.asker, asked.database).await?", ("self.same_family(asked.asker, asked.asker).await?",)),
            ("the asking pool and full request size are checked before the record reads",
             "from == &self.pool, asked.works.len(), WORKS_PER_REQUEST",
             ("false, asked.works.len(), WORKS_PER_REQUEST", "from == &self.pool, 1, WORKS_PER_REQUEST")),
            ("another member needs coverage or a review of its own birth and head",
             "evidence.covered.contains_key(&member.0)", ("true", "evidence.covered.contains_key(&database.0)")),
            ("another member needs coverage or a review of its own birth and head",
             "self.review_evidence(member, database).await?", ("asked_dues_step::Review::Covered",)),
            ("another member needs coverage or a review of its own birth and head",
             "Ok(asked_dues_step::reviewable(review))", ("Ok(true)",)),
            ("another member needs coverage or a review of its own birth and head",
             "member.0.as_u128(), database.0.as_u128()", ("database.0.as_u128(), database.0.as_u128()",)),
            ("arming uses all owed work for this database after the disposal check",
             "for &work in &asked.works", ("for &work in asked.works.iter().take(1)",)),
            ("only a move from the asking pool for this database supplies departure evidence",
             "self.records.has_move_from(&self.cell, from, asked.database).await?",
             ("true", "self.records.has_move_from(&self.cell, &self.pool, asked.database).await?",
              "self.records.has_move_from(&self.cell, from, asked.asker).await?")),
            ("the follow-up time comes from the requested purpose and the written entry",
             "rtdb_erasure::frame_review_due(&entry, member)", ("Timestamp(0)",)),
            ("a follow-up without a written ledger entry is an error and not a finished one",
             "LedgerSays::Unshown => return Err(unknown()),", ("LedgerSays::Unshown => return Ok(None),",)),
            ("a pool that is asked arms only what it holds, looks again, and asks no third pool",
             "if placed.pool != *own { return Err(unsettled(db)); }", ("",)),
            ("a pool that is asked arms only what it holds, looks again, and asks no third pool",
             "if self.placed(cell, db, None).await? == placed { Ok(()) } else { Err(unsettled(db)) }", ("Ok(())",)),
            ("a process asks the other pools for their dues",
             "let registers = registers.with_peers(Arc::new(other_pools));", ("",)),
        ):
            self.check_rejected_replacements("pool-due-move", law, original, mutants)

    def test_the_route_journal_never_skips_or_reapplies_a_route_change(self):
        for law, original, mutants in (
            ("a route change settles the journals tip before confirming its step",
             "let observed = self.settled_route_tip(cell, pool).await?;\n        self.commit_route_batch",
             ("let observed = None;\n        self.commit_route_batch",)),
            ("a route change settles the journals tip before confirming its step",
             "if !phase_step::confirms(intent.nonce == nonce, intent.pool == *pool) || !confirmed.insert(nonce) {",
             ("if !phase_step::confirms(true, intent.pool == *pool) || !confirmed.insert(nonce) {",
              "if !phase_step::confirms(intent.nonce == nonce, true) || !confirmed.insert(nonce) {",
              "if !phase_step::confirms(intent.nonce == nonce, intent.pool == *pool) {")),
            ("a route change is journalled at the position after the settled tip",
             "let first = next_position(observed)?.0;",
             ("let first = next_position(None)?.0;", "let first = next_position(observed)?.next().0;")),
            ("the position successor advances exactly once", "let next = tip.next();", ("let next = tip;", "let next = tip.next().next();")),
            ("an append compares against the permanent tip tag",
             "let expected = Expected::at(&key, observed.map(|bounds| &bounds.tag))?;", ("let expected = Expected::at(&key, None)?;",)),
            ("a snapshot advances to the accepted tip only after publication",
             "read(&self.route_page_key(cell, pool, page.tip())?).await?.is_some() {",
             ("read(&self.route_page_key(cell, pool, page.tip())?).await?.is_none() {",)),
            ("a snapshot advances to the accepted tip only after publication",
             "Ok(RoutePosition(page.first.position.0 - 1))", ("Ok(RoutePosition(page.tip().0 - 1))",)),
            ("publication follows settlement",
             "self.settle_route_entry(cell, entry).await?;", ("let _ = self.settle_route_entry(cell, entry).await;",)),
            ("the floor is committed before trimming from it",
             "self.trim_route_journal(cell, pool, floor).await?;", ("self.trim_route_journal(cell, pool, next.page.tip()).await?;",)),
            ("the page is contiguous and bounded before committing",
             "page.following.len() >= ROUTE_PAGE_ENTRIES", ("false",)),
            ("the page is contiguous and bounded before committing",
             "!follows_in_page(first, index as u64, entry.position.0)", ("false",)),
            ("a pending tip is emitted only at the next feed position",
             "phase_step::take_entry(after.0, &mut expected.0, entry.position.0, tip.0, limit, &mut changes, entry)",
             ("phase_step::take_entry(after.0, &mut expected.0, tip.0, tip.0, limit, &mut changes, entry)",)),
            ("a pending tip is emitted only at the next feed position",
             "let Some(page) = page else { return self.route_gap(cell, pool, after, expected).await };",
             ("let Some(page) = page else { continue };",)),
            ("a pending tip is emitted only at the next feed position",
             ".chain(stream::iter(bounds.map(|bounds| Ok(Some(bounds.page)))))",
             (".chain(stream::empty())",)),
            ("a settle applies an entry only over the exact state it names",
             ".is_some_and(|intent| intent.nonce == projection.intent)", (".is_some()",)),
            ("a claim applies over a vacancy no other vacancy matches",
             "let intent = RouteIntent { nonce: self.store.fresh_uuid()?, pool, write };",
             ("let intent = RouteIntent { nonce: Uuid::nil(), pool, write };",)),
            ("the journal deletes only entries below a floor it raised first",
             "if Self::route_page_tip(&key)? >= floor {", ("if Self::route_page_tip(&key)? > floor {", "if false {")),
            ("a cursor below the floor is refused with the floor",
             "phase_step::resume(after.0, floor.0, tip.0, limit)",
             ("phase_step::resume(after.0, 0, tip.0, limit)",)),
            ("a pending tip is emitted only at the next feed position",
             "phase_step::Resume::Read(first) => ControlFlow::Continue((tip, RoutePosition(first))),",
             ("phase_step::Resume::Read(first) => ControlFlow::Continue((tip, RoutePosition(first).next())),",)),
            ("the feed delivers consecutive positions and no other",
             "phase_step::Progress::Gap => return self.route_gap(cell, pool, after, expected).await,",
             ("phase_step::Progress::Gap => continue,",)),
            ("the feed delivers consecutive positions and no other",
             "phase_step::Progress::Done => return Ok(RouteChanges::Page(changes)),",
             ("phase_step::Progress::Done => continue,",)),
            ("only a contiguous delivery grows the page and the last entry is retained",
             "match deliver(after, *expected, position, tip, changes.len(), limit)",
             ("match deliver(after, position, position, tip, changes.len(), limit)",)),
            ("only a contiguous delivery grows the page and the last entry is retained",
             "Delivery::Skip => Progress::More,\n        Delivery::Gap => Progress::Gap,",
             ("Delivery::Skip => { changes.push(entry); Progress::More },\n        Delivery::Gap => Progress::Gap,",)),
            ("only a contiguous delivery grows the page and the last entry is retained",
             "Delivery::Last => {\n            changes.push(entry);", ("Delivery::Last => {",)),
            ("only a contiguous delivery grows the page and the last entry is retained",
             "Delivery::Append => {", ("Delivery::Append => { *expected += 1;",)),
            ("a snapshot's first page reports a settled journal position",
             "let position = self.snapshot_route_tip(cell, pool).await?;",
             ("let position = self.route_tip(cell, pool).await?;",)),
            ("a snapshot's first page reports a settled journal position",
             "if !phase_step::in_scope(scope) {", ("if false {",)),
            ("a listing tells a database whose route does not decode apart from one that left",
             "Indexed::Unknown(why) => unread.push(UnreadRoute { database, why }),", ("Indexed::Unknown(_) => {}",)),
            ("a route listing names each database whose route does not decode",
             "unread: page.unread.iter().map(wire_unread).collect(),", ("unread: Vec::new(),",)),
            ("a pool stays while a route that may name it does not decode",
             "(database, Indexed::Held(_) | Indexed::Unknown(_)) => return Ok(Some(database)),\n                    (_, Indexed::Elsewhere) => {}",
             ("(database, Indexed::Held(_)) => return Ok(Some(database)),\n                    (_, Indexed::Elsewhere | Indexed::Unknown(_)) => {}",)),
            ("the balancer passes over a database whose route does not decode and says so",
             "for unread in &snapshot.unread { self.passes_over(unread.database, pool); }", ("",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_unborn_receipt_keeps_the_complete_retirement(self):
        shell = "fork-discard-fence"
        self.check_forbidden_replacements(
            shell, "the fence adapter cannot revive the retired keyed fork discard protocol",
            "pub struct FenceClaim {", ("pub struct DiscardOrder {",),
        )
        encode = "an unborn receipt writes the child, feed key, reservation and decision in order"
        decode = "an unborn receipt reads its own tag and both commitments with no trailing bytes"
        lengths = "the receipt counts each name and the feed key in two bytes"
        child = "the receipt opens the cell, domain, pool and database in order"
        for law, original, mutants in (
            (encode, "cell.as_str(), domain.as_str(), name.as_str()", ("cell.as_str(), name.as_str()",)),
            (encode, "out.extend_from_slice(db.as_bytes());", ("",)),
            (encode, "put(&mut out, feed_key.as_bytes());", ("",)),
            (encode, "out.extend_from_slice(decision);", ("out.extend_from_slice(reservation);",)),
            (decode, "bytes.strip_prefix(TAG)?", ("bytes",)),
            (decode, "let (reservation, decision) =", ("let (decision, reservation) =",)),
            (decode, "if !step::is_whole(rest.len())", ("if false",)),
            (lengths, "length_bytes(part.len())", ("length_bytes(0)",)),
            (lengths, "length_of(prefix[0], prefix[1])", ("length_of(prefix[1], prefix[0])",)),
            (child, "let (cell, domain, pool) =", ("let (cell, pool, domain) =",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_retirement_and_destination_admission_share_a_pool_cas(self):
        for law, original, mutants in (
            ("an empty scan authorizes retirement only against that pools observed tip",
             "if let Some(left) = self.pool_still_needed(cell, pool).await? {", ("if let Some(left) = None::<LeftInPool> {",)),
            ("an empty scan authorizes retirement only against that pools observed tip",
             "if self.append_route_page(cell, pool, observed, page, tenure).await? {\n            return Ok(Some(position));",
             ("if self.append_route_page(cell, pool, None, page, tenure).await? {\n            return Ok(Some(position));",)),
            ("destination admission selects the destination partition",
             "Ok(()) => (to.clone(), RouteWrite::Admit),", ("Ok(()) => (source.route.pool.clone(), RouteWrite::Admit),",)),
            ("destination admission refuses a closure seen after settlement",
             "match self.require_open_route_pool(cell, pool).await {", ("match Ok(()) {",)),
            ("destination admission refuses a closure seen after settlement",
             "if !pool_takes(intent.write.act(&slot.value.state), closed) {",
             ("if false {", "if !pool_takes(intent.write.act(&slot.value.state), false) {")),
            ("starting a drain fences incoming admission in the same bounds",
             "if self.append_route_page(cell, pool, observed, page, tenure).await? {\n            return Ok(Some(appender::JournalReply::Draining(position)));",
             ("if self.append_route_page(cell, pool, None, page, tenure).await? {\n            return Ok(Some(appender::JournalReply::Draining(position)));",)),
            ("a source marker matches the moved database's id",
             "&& observed.value.serving() == Some(db)\n        {\n            guard.check().await?;\n            if self.put_name(guard.from, name, Some(&observed), &NameRecord::Moved",
             ("&& observed.value.serving().is_some()\n        {\n            guard.check().await?;\n            if self.put_name(guard.from, name, Some(&observed), &NameRecord::Moved",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_a_named_database_generation_survives_disposal_and_advances_on_rebuild(self):
        for law, original, mutants in (
            ("a replacement advances the durable generation of a name",
             "Generation::Next => next_name_generation(held),", ("Generation::Next => Ok(held),",)),
            ("a replacement advances the durable generation of a name",
             "previous_generation: *generation, generation: after(*generation)?,",
             ("previous_generation: *generation, generation: *generation,",)),
            ("a replacement advances the durable generation of a name",
             "pool: pool.clone(), predecessor,\n                            previous_generation: *generation, generation: next_name_generation(*generation)?,",
             ("pool: pool.clone(), predecessor,\n                            previous_generation: *generation, generation: *generation,",)),
            ("a later claim advances the durable generation left by disposal",
             "database: db, pool: pool.clone(), generation: next_name_generation(*generation)?,",
             ("database: db, pool: pool.clone(), generation: first_name_generation(),",)),
            ("disposing a name retains its numeric generation under the observed tag",
             "self.route_names().cas(Expected::held(&binding.tag), &RouteNameBinding::Vacant { generation }).await?;",
             ("self.route_names().delete_tagged(&binding.tag).await?;",)),
            ("the named incarnation orders the same observed restore marker below the durable birth generation",
             "let generation = (u128::from(birth.get()) << 64) | u128::from(marker);",
             ("let generation = u128::from(marker);", "let generation = u128::from(birth.get()) << 64;")),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_one_route_appender_per_pool_orders_under_its_tenure(self):
        for law, original, mutants in (
            ("the register facade preserves the configured route appender",
             "self.route_appender = Some(route_appender);", ("self.route_appender = None;",)),
            ("the register facade preserves the configured route appender",
             "Some(appender) => records.with_route_appender(appender.clone()),", ("Some(_) => records,",)),
            ("the pool rendezvous winner fences the previous appender before ordering",
             "let owns = self.authority.owns(pool).await?;", ("let owns = true;",)),
            ("the pool rendezvous winner fences the previous appender before ordering",
             "step::acquisition(owns, self.instance.as_u128(), observed)", ("step::acquisition(true, self.instance.as_u128(), observed)",)),
            ("the pool rendezvous winner fences the previous appender before ordering",
             "step::Acquisition::Moved => return Err(tenure_moved(pool)),", ("step::Acquisition::Moved => return Ok(None),",)),
            ("the pool rendezvous winner fences the previous appender before ordering",
             "bounds.tag = journal.cas(Expected::held(&bounds.tag), &bounds.value)",
             ("bounds.tag = journal.cas(Expected::at(&key, None)?, &bounds.value)",)),
            ("one appender runs a batch per pool",
             "if queue.is_empty() && !busy.contains(&pool) {", ("if queue.is_empty() {",)),
            ("queued route changes compare under the acquired tenure",
             "commit_route_batch(&self.cell, pool, observed.as_ref(), Some(self.instance), intents)",
             ("commit_route_batch(&self.cell, pool, observed.as_ref(), None, intents)",)),
            ("queued retirement scans after settling the acquired tip",
             "&self.cell, pool, observed.as_ref(), Some(self.instance), &mut drained,",
             ("&self.cell, pool, None, Some(self.instance), &mut drained,",)),
            ("the private append request only crosses between control members",
             "Request::AppendRoutes { .. } => Asks::Routes,",
             ("Request::AppendRoutes { .. } => Asks::Records,",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_route_journal_intents_cannot_be_forged_by_a_node(self):
        self.check_rejected_replacements(
            "route-journal", "database route intents, name bindings and immutable journal pages are control-written",
            'Self::Route => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 6),',
            ('Self::Route => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route", 6),',),
        )
        self.check_rejected_replacements(
            "route-journal", "database route intents, name bindings and immutable journal pages are control-written",
            'Self::RouteName => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-name", 1),',
            ('Self::RouteName => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::Cas, "route-name", 1),',),
        )

    def test_database_placement_is_independent_of_name_reuse(self):
        self.check_rejected_replacements(
            "route-journal", "the placement register is keyed by database id",
            "ControlFamily::Route.key(cell.as_str(), &[&database.to_string()])",
            ("ControlFamily::Route.key(cell.as_str(), &[])",),
        )
        self.check_rejected_replacements(
            "route-journal", "name reuse retains the predecessor route",
            "NameAuthority::Local { .. } | NameAuthority::Directory => Predecessor::Retained,",
            ("NameAuthority::Local { .. } | NameAuthority::Directory => Predecessor::Lost,",),
        )

    def test_a_crashed_move_resumes_its_retry_without_reappending(self):
        for law, original, mutants in (
            ("move retries own the reserved source destination and retry key",
             "(Claim::GoOn | Claim::Wait, _) => return Err(conflict(db)),",
             ("(Claim::GoOn | Claim::Wait, _) => RouteStep::Done(MoveReservation::Lost),",)),
            ("the route tells an order of a move by its pool, its destination and its identity where it stands",
             "own: reserved == to && relocation == order,", ("own: reserved == to,", "own: relocation == order,", "own: true,")),
            ("a move publishes only on behalf of its own admitted retry",
             "if source.route.pool == *from && owner == relocation =>",
             ("if owner == relocation =>", "if source.route.pool == *from =>")),
            ("a source-scoped receipt prevents a second reservation after an answered move",
             "receipt.value.outcome.is_some()", ("false",)),
            ("source sealing requires completed destination admission",
             "MoveReservation::Selected(selected) => {", ("_ => {",)),
            ("move publication and source marking happen after the replayable receipt",
             "let settled = settled(&outcome);", ("let settled = Settled::Moved;",)),
            ("the route reservation releases a terminal loser after receipt settlement",
             "LifecycleOutcome::Refused { .. } => Settled::Refused,", ("LifecycleOutcome::Refused { .. } => Settled::Other,",)),
            ("a move dispatch failure becomes a loser only on a refusal by its source",
             "    } else {\n        CarryTold::Failed(error)", ("    } else {\n        CarryTold::Excluded(error)",)),
            ("a published route is marked at its source before its reservation is released",
             "RouteTold::Marked,\n            _ => RouteTold::Odd,", ("RouteTold::Marked,\n            _ => RouteTold::Marked,",)),
            ("a published route is marked at its source before its reservation is released",
             "{ RouteTold::Held } else { RouteTold::Over }", ("{ RouteTold::Over } else { RouteTold::Over }",)),
            ("A peer can act only for its selected source stamp, pools and phase",
             "source.route.stamp() == proof.source && selected == Some(proof.destination)\n                    && &source.route.pool == self.from && to == self.to",
             ("selected == Some(proof.destination) && &source.route.pool == self.from && to == self.to",
              "source.route.stamp() == proof.source && &source.route.pool == self.from && to == self.to"),),
            ("the source rechecks the route before recording the parked move",
             "guard.check().await?;\n                Told::Fenced(self.record_leaving(guard, &observed).await?)",
             ("Told::Fenced(self.record_leaving(guard, &observed).await?)",)),
            ("the source rechecks the route before recording the parked move",
             "order_of(guard, through.0)",
             ("order_of(guard, 0)",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_held_routes_keep_each_cursor_and_release_exactly_one_waiter(self):
        prefix = "a shared route reader passes only its held page suffix or its own refusal"
        for law, original, mutant in (
            (prefix, "held_offset(start.0, after.0, entries.len())", "held_offset(start.0, start.0, entries.len())"),
            (prefix, "page_part(offset, entries.len(), limit)", "page_part(0, entries.len(), limit)"),
            (prefix, ".skip(offset).take(count)", ".take(count).skip(offset)"),
            (prefix, "held_refusal(start.0, after.0, refusal)", "held_refusal(start.0, start.0, refusal)"),
            ("the follower asks from the earliest held cursor in each pool",
             "interest.positions.first_key_value()", "interest.positions.last_key_value()"),
            ("one waiter slot registers one cursor and its matching drop guard before sleeping",
             "let _interest = Interest { view: self, pool, after };", "let _ = Interest { view: self, pool, after };"),
            ("subscriptions stay on the pool and position requested",
             "*count = head_access_step::joined(*count, MAX_WAITERS)?;", "*count = 1;"),
            ("releasing a route interest preserves every other waiter",
             "head_access_step::remaining_interest(*count)", "head_access_step::remaining_interest(1)"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_the_route_feed_reads_only_under_read_on_the_whole_cell(self):
        self.check_rejected_replacements(
            "route-journal", "the route feed reads only under Read on the whole cell",
            "rights_on(AccessTarget::Cell, watch.wall.now())", ("rights_on(AccessTarget::Pool, watch.wall.now())",),
        )
        self.check_rejected_replacements(
            "route-journal", "every route feed poll is authorised",
            "use proto::route_changes_reply::Outcome;\n        self.reads_the_cell()?;", ("use proto::route_changes_reply::Outcome;",),
        )
        self.check_rejected_replacements(
            "route-journal", "a held route read rechecks Read before returning the page",
            "self.reads_the_cell()?;\n        let outcome = match changes", ("match changes",),
        )
        self.check_rejected_replacements(
            "route-journal", "every route listing page is authorised",
            "-> Reply<proto::RouteSnapshotPage> {\n        self.reads_the_cell()?;", ("-> Reply<proto::RouteSnapshotPage> {",),
        )

    def test_route_journal_calls_dispatch_decoded_requests(self):
        self.check_rejected_replacements(
            "route-journal", "route journal calls dispatch decoded requests",
            "backend.route_snapshot(decoded).await",
            ("backend.route_snapshot(request).await",),
        )

    def test_create_places_one_birth_in_an_open_pool_of_the_requested_class(self):
        for law, original, mutants in (
            ("placement uses fresh headroom and the requested class of open pools",
             "if records.pool_class(&pool).await?.as_ref() != Some(wanted.class) {", ("if false {",)),
            ("placement uses fresh headroom and the requested class of open pools",
             "match records.require_open_route_pool(self.desk.cell(), &pool).await {", ("match Ok(()) {",)),
            ("placement uses fresh headroom and the requested class of open pools",
             "let weight = self.placement_weight(wanted, &pool, now)?;", ("let weight = 1.0;",)),
            ("placement uses fresh headroom and the requested class of open pools",
             'may_bear(covers_pool(wanted.cover, pool), room)', ('may_bear(true, room)',)),
            ("placement weighs only current enumerated coverage and refuses to certify an unknown shortfall",
             "let saturated_bound = available_nodes + unreadable as f64;",
             ("let saturated_bound = available_nodes;",)),
            ("placement weighs only current enumerated coverage and refuses to certify an unknown shortfall",
             "} else if unreadable == 0 {\n            PlacementCapacity::Insufficient",
             ("} else if true {\n            PlacementCapacity::Insufficient",)),
            ("placed creation dispatches only through the reserved pool and name",
             "let pool = reserved.pool.clone();", ("let pool = self.choose_pool(&wanted, db).await?.unwrap_or(reserved.pool.clone());",)),
            ("placed creation dispatches only through the reserved pool and name",
             "if !goes_on(route.is_some(), covers_pool(&cover, &pool)) { return Err(uncovered().into()); }", ("",)),
            ("placed creation dispatches only through the reserved pool and name",
             "records.reserve_create_name(cell, &pool, request.name.as_str(), db).await?;", ("let _ = db;",)),
            ("only the caller that reserved a birth continues it under a later key",
             "self.held_until_micros.is_some(), self.owner.principal == owner.principal)", ("self.held_until_micros.is_some(), true)", "true, self.owner.principal == owner.principal)",)),
            ("a birth that finished and moved is not dispatched to its old pool",
             "&& route.value.pool != pool {", ("&& false {",)),
            ("the unbound timer ends no birth that its caller can still continue",
             "Told::Time(if self.births_open().await? {", ("Told::Time(if false {",)),
            ("the unbound timer ends no birth that its caller can still continue",
             "if self.finish_birth_locked(db, &caller.name, &view).await? { Told::Named }", ("if false { Told::Named }",)),
            ("the unbound timer ends no birth that its caller can still continue",
             "BirthClaim::Provisioned { local: birth.pool == self.pool, until: birth.held_until_micros }",
             ("BirthClaim::Provisioned { local: true, until: birth.held_until_micros }",
              "BirthClaim::Provisioned { local: birth.pool == self.pool, until: Some(i64::MAX) }")),
            ("the unbound timer ends no birth that its caller can still continue",
             "BirthClaim::Genesis { local: pool == self.pool }", ("BirthClaim::Genesis { local: true }", "BirthClaim::Absent")),
            ("the unbound timer ends no birth that its caller can still continue",
             "terminal_w50_step::caller(claim, caller)", ("terminal_w50_step::caller(BirthClaim::Absent, caller)",)),
            ("the unbound timer ends no birth that its caller can still continue",
             'Some(self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?.lo_micros())',
             ('Some(self.heads.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros())',)),
            ("the timer of an unborn birth stays armed while the id is kept",
             'UnboundEnd::Awaited { .. } | UnboundEnd::Held => FireOutcome::Later {',
             ('UnboundEnd::Awaited { .. } | UnboundEnd::Held => FireOutcome::Superseded, _ => FireOutcome::Later {',
              'UnboundEnd::Awaited { .. } => FireOutcome::Later {')),
            ("a placed create refuses a taken name and arms its timer before it writes a birth record",
             'if let Err(refused) = records.require_create_name(cell, &pool, request.name.as_str(), db).await {', ('if let Err(refused) = Ok::<(), Anomaly>(()) {',)),
            ("a placed create refuses a taken name and arms its timer before it writes a birth record",
             'self.desk.reserve_birth(&pool, db, &record).await?;', ('records.create_named(cell, db, &record).await?;',)),
            ("the timer of a birth is armed before its record, which is written in time for it",
             'self.dispatcher.arm_birth(pool, db, &DispatchBudget::standard(&self.monotonic)).await?;', ('',)),
            ("the timer of a birth is armed before its record, which is written in time for it",
             '() = self.monotonic.sleep(crate::lifecycle::BIRTH_RECORDED_WITHIN) =>', ('() = std::future::pending() =>',)),
            ("the timer of a birth is armed before its record, which is written in time for it",
             'self.records.require_open_route_pool(&self.cell, pool).await?;\n            self.records.create_named(', ('self.records.create_named(',)),
            ("the unbound timer spends no id under which nothing was recorded",
             'Observation::Began => Told::Began(self.heads.birth_began(db).await?),', ('Observation::Began => Told::Began(false),', 'Observation::Began => Told::Began(!self.heads.birth_began(db).await?),',)),
            ("what an attempt writes after its unborn id was disposed of has a timer that no disposal clears",
             'arm_late_birth(&self.registers, &self.own, self.databases.opener(), &self.pool, self.node.as_str(), db).await?;', ('',)),
            ("a birth attempt spends one bound on its timer, its record and its birth",
             'outlived = self.heads.birth_outlived() => return Err(outlived),', ('',)),
            ("a birth attempt spends one bound on its timer, its record and its birth",
             "Act::Arm => Told::Armed(self.heads.arm_unbound_birth(db).await?),", ("Act::Arm => Told::Armed(None),",)),
            ("a birth attempt spends one bound on its timer, its record and its birth",
             "records: claim != IdClaim::Genesis, names: takes_name,", ("records: false, names: takes_name,",)),
            ("a disposal arms the timer of a late birth before it clears the timer of the attempt",
             'self.keep_late_birth(db).await?;', ('',)),
            ("a disposal arms the timer of a late birth before it clears the timer of the attempt",
             'marker.kind == DueKind::Unbound)) { return Ok(()); }', ('marker.kind == DueKind::Unbound)) { return Ok(()); } return Ok(());',)),
            ("Control arms the timer of a birth by the time of the pool's keepers",
             'Some(&expires_at.to_string())', ('None',)),
            ("Control arms the timer of a birth by the time of the pool's keepers",
             'birth_deadline(now, crate::lifecycle::RESERVED_BIRTH_BOUND.as_micros())', ('birth_deadline(now, 0)',)),
            ("no birth record is written under an id that already has a head slot",
             'return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, format!("{db} has a standing")));', ('',)),
            ("a declared create arms its timer before its birth record",
             'self.reserve_birth(pool_ref, planned, birth).await?;', ('self.records.create_named(&self.cell, planned, birth).await?;',)),
            ("a first claim that meets the birth of the same reservation is answered as its retry",
             'let own = owns_retry.then(', ('let own = first.then(',)),
            ("only an unfinished declaration of the same birth keeps an id for genesis",
             'genesis_step::awaited(record.created, record.database.pool)', ('Some(record.database.pool)',)),
            ("a birth is told only after its head was published",
             "self.bind_born(db, name).await?;\n                Told::Published", ("Told::Published",)),
            ("a birth is told only after its head was published",
             "if !view.standing.is_unbound() { return Ok(Told::Found(Found::Published)); }", ("return Ok(Told::Found(Found::Published));",)),
            ("a birth is told only after its head was published",
             "SealOp::CommitStanding { expected_version: version, next_standing: standing.bound() }",
             ("SealOp::CommitStanding { expected_version: version, next_standing: standing }",)),
            ("the unbound timer ends no published birth",
             "terminal_w50_step::owner(reserved, named, serves)",
             ("terminal_w50_step::owner(false, named, serves)", "terminal_w50_step::owner(reserved, named, false)")),
            ("the unbound timer ends no published birth",
             "terminal_w50_step::head_state(view.standing.is_ended(), view.standing.is_unbound())", ("terminal_w50_step::head_state(view.standing.is_ended(), true)",)),
            ("an End without an order compares a head that nobody was told of",
             "return if observed.standing.is_unbound() { Ok(()) }", ("return if true { Ok(()) }",)),
            ("a birth that finds its database ended frees the name only after a drop",
             "NameNext::Serves | NameNext::Keep => {}\n            NameNext::Free => self", ("NameNext::Serves | NameNext::Keep | NameNext::Free => self",)),
            ("an anomaly alone never tells that another birth holds an id",
             "ForbiddenLeaf::Forbidden => Reason::Forbidden(Empty {}),",
             ("ForbiddenLeaf::Forbidden => Reason::DatabaseIdTaken(Empty {}),",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_class_balance_replays_the_same_admitted_work_across_tenures(self):
        for law, original, mutants in (
            ("a class successor inherits the exact work of the prior tenure",
             "work: previous.as_ref().and_then(|record| record.value.work.clone()),", ("work: None,",)),
            ("only the exact class tenure orders and advances work",
             "tenures.cas(Expected::held(&held.tag), &value)", ("tenures.cas(Expected::at(&key, None)?, &value)",)),
            ("only the exact class tenure orders and advances work",
             "tenures.cas(Expected::held(&work.tag), &ClassTenure", ("tenures.cas(Expected::at(&key, None)?, &ClassTenure",)),
            ("adoption under its exact route reservation precedes the class publication phase",
             "if self.execute_balance_move(&plan).await? { Some(BalanceWork::Publish(plan)) }",
             ("if true { Some(BalanceWork::Publish(plan)) }",)),
            ("a failed class move releases admission only after its source refused the move",
             "&authority, Judge::Always, budget).await? {", ("&authority, Judge::Never, budget).await? {",)),
            ("a failed class move releases admission only after its source refused the move",
             "                let name = work.name.clone();\n                self.desk.settle_route(Settled::Refused,",
             ("                self.note_given_back(work);\n                let name = work.name.clone();\n                self.desk.settle_route(Settled::Refused,",)),
            ("the source weighs quarantine and refusal on the observed standing",
             "retired: observed.standing.retired_move(order_of(guard, 0).id()),",
             ("retired: false,",)),
            ("the source weighs quarantine and refusal on the observed standing",
             "quarantined: observed.standing.is_quarantined(),",
             ("quarantined: false,",)),
            ("the source carries its checked observation through parking and fencing",
             "retired: observed.standing.retired_move(order_of(guard, 0).id()),",
             ("retired: false,",)),
            ("the source carries its checked observation through parking and fencing",
             "guard.check().await?;\n                Told::Fenced(self.record_leaving(guard, &observed).await?)",
             ("Told::Fenced(self.record_leaving(guard, &observed).await?)",)),
            ("the source carries its checked observation through parking and fencing",
             "parked.standing == observed.standing",
             ("true",)),
            ("a source refuses a move over the record it read before it checked the route",
             "settle(db, self.records.refuse_move(&self.cell, &observed.record, id)).await?;",
             ("self.sealed(&observed).await?;",)),
            ("a source refuses a move over the record it read before it checked the route",
             "settle(db, self.records.refuse_move(&self.cell, &observed.record, id)).await?;",
             ("let observed = self.observe(db).await?.ok_or_else(|| unborn(db))?;\n                settle(db, self.records.refuse_move(&self.cell, &observed.record, id)).await?;",)),
            ("refusal retires the matching move and restores its source in one conditional write",
             "StandingEvent::RetireMove { id, fenced: recorded }",
             ("StandingEvent::RetireMove { id, fenced: None }",)),
            ("refusal retires the matching move and restores its source in one conditional write",
             "let next = prior.value.move_refused(id)?;",
             ("let next = prior.value.clone();",)),
            ("move preparation and completion compare the prior standing tag",
             "let expected = Expected::at(&key, Some(&prior.tag))?;\n        Ok(Recorded::Written(self.standings().cas(expected, &next).await?))",
             ("let expected = Expected::at(&key, None)?;\n        Ok(Recorded::Written(self.standings().cas(expected, &next).await?))",)),
            ("the leave plan stops on refusal before parking or fencing",
             "} else if stance.retired {\n        Some(Why::Retired)",
             ("} else if stance.retired {\n        None",)),
            ("a client's Move is put to its source only where that excludes it, and a stopped one after any failure",
             "Judge::Always, name, source.pool.clone(),", ("Judge::Excluded, name, source.pool.clone(),",)),
            ("a client's Move is put to its source only where that excludes it, and a stopped one after any failure",
             "Judge::Excluded, name, source, destination,", ("Judge::Always, name, source, destination,",)),
            ("a balance move that was given back is not ordered again before its wait is over",
             "if self.waits_after_return(route.database, &to) { return Ok(None); }", ("",)),
            ("a balance move that was given back is not ordered again before its wait is over",
             "all.insert((work.db, work.to.clone()), next);", ("",)),
            ("retirement checks the selected order and rereads the move after a release conflict",
             "retire_run::Told::Selected { step, head: observed }",
             ("retire_run::Told::Selected { step: MoveStep::Adopted, head: observed }",)),
            ("retirement checks the selected order and rereads the move after a release conflict",
             "now.value.moving().map(|held| held.id() == asked.id())",
             ("Some(false)",)),
            ("a standing read refuses a moving or departed database",
             "observed.record.value.require_not_moving()?;",
             ("",)),
            ("retirement clears adopted dues before release and confirms an uncertain release",
             "(Stage::Looking(_), Told::Seen { gone: true }) => Next::Done(Ok(())),",
             ("(Stage::Looking(_), Told::Seen { .. }) => Next::Done(Ok(())),",)),
            ("a failed or missing standing read never proves the selected move gone",
             "Err(_) => false,",
             ("Err(_) => true,",)),
            ("a failed or missing standing read never proves the selected move gone",
             "Some(None) | Some(Some(false)) => true,",
             ("None | Some(None) | Some(Some(false)) => true,",)),
            ("a move is lost only once its source refused it, and otherwise stays eligible for a retry",
             "Ok(refused @ LifecycleOutcome::Refused { .. }) => CarryTold::Refused(refused),\n                Ok(_) => CarryTold::Odd,",
             ("Ok(refused) => CarryTold::Refused(refused),",)),
            ("only the exact admitted class order releases its destination",
             "if held == order && source.route.pool == *from => RouteStep::AbortAdmitted",
             ("if source.route.pool == *from => RouteStep::AbortAdmitted",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_pool_pressure_moves_only_into_measured_spare_capacity(self):
        for law, original, mutants in (
            ("class balancing wakes on membership changes",
             "if self.changes.changed().await.is_err() { Due::Over }", ("if std::future::pending::<bool>().await { Due::Over }",)),
            ("a hot database selects an open destination with spare headroom in the domain",
             "step::takes_database(pool == source, candidate_domain == domain, accepts)",
             ("step::takes_database(pool == source, true, accepts)", "step::takes_database(pool == source, candidate_domain == domain, Some(true))")),
            ("journal pressure uses the elapsed advance of the settled position",
             "total: per_minute(tip.0 - previous_tip.0)", ("total: per_minute(tip.0)",)),
            ("demand after admission must leave the destination below the balancing threshold",
             "load_sum(self.demand.total, incoming)", ("self.demand.total",)),
            ("demand after admission must leave the destination below the balancing threshold",
             "None => incoming == 0,", ("None => true,",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_move_recovery_requires_the_durable_loser_and_its_due(self):
        for law, original, mutant in (
            ("due recovery proceeds independently of client replay or membership changes",
             "self.recovery.tick().await;", "std::future::pending::<()>().await;"),
            ("due recovery releases only an admitted Move with a matching durable loser receipt",
             "record.value.planned == Some(db) && matches!(record.value.outcome,",
             "matches!(record.value.outcome,"),
            ("due recovery releases only an admitted Move with a matching durable loser receipt",
             "Some(LifecycleOutcome::Refused { code, .. }) if code == crate::errors::MOVE_CONFLICT.name)\n        })",
             "Some(LifecycleOutcome::Refused { .. }))\n        })"),
            ("due recovery cancels a balance reservation only toward a closed pool",
             "if matches!(admission, Admission::SourceReserved) && !self.route_pool_open(cell, to).await? {",
             "if matches!(admission, Admission::SourceReserved) {"),
            ("due recovery cancels a balance reservation only toward a closed pool",
             "self.cancel_closed_reservation(cell, db, relocation).await?;", ""),
            ("due recovery cancels a balance reservation only toward a closed pool",
             "return Ok(Some(unfinished));", "return Ok(None);"),
            ("the recovery takes up the moves of every class as well as those of clients",
             "Relocation::Balance(order) => plane.end_left_balance(&found, *order, budget).await,",
             "Relocation::Balance(_) => Ok(false),"),
            ("a balance move that no class work names is ended, and any other is left to its holder",
             "let step = left_step(held.as_ref(), order, found.published);",
             "let step = left_step(None, order, found.published);"),
            ("a balance move is reserved only once the class record names it",
             "work: Some(work.clone()) };\n                let Some(tag) =",
             "work: Some(work.clone()) };\n                if let BalanceWork::Move(plan) = &work { self.execute_balance_move(plan).await?; }\n"
             "                let Some(tag) ="),
            ("a balance move that no class work names is ended, and any other is left to its holder",
             "if step == LeftMove::Leave { return Ok(false); }", ""),
            ("due recovery cancels a balance reservation only toward a closed pool",
             "admission: Admission::SourceReserved, .. } if held == order => RouteStep::Admit,",
             "admission: Admission::SourceReserved, .. } => RouteStep::Admit,"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_quarantine_and_move_refusal_compare_the_observed_standing(self):
        law = "quarantine marks the observed standing and Move refusal preserves an adopted move"
        for original, mutant in (
            ("let incident = self.records.read_quarantine_evidence(&self.cell, db, &mark.evidence_digest).await?;", ""),
            ("incident_stands(observed.standing.is_ended(), incident.writer_epoch, last)",
             "incident_stands(false, last, last)"),
            ("self.records.replace_standing(&self.cell, &observed.record, &next)",
             "self.records.replace_standing(&self.cell, &observed.record, &observed.standing)"),
            ("refusal_selection_step(held, observed.left())", "refusal_selection_step(held, false)"),
            ("standing.retired_move(id), standing.is_quarantined(), selected)",
             "standing.retired_move(id), standing.is_quarantined(), None)"),
            ("self.records.refuse_move(&self.cell, &observed.record, id)", "Ok(())"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_an_unnamed_fork_publishes_only_for_its_reservation_owner(self):
        for law, original, mutants in (
            ("a reserved birth alone can publish after admission closes",
             "(reference.pool.clone(), RouteWrite::PublishBirth)", ("(reference.pool.clone(), RouteWrite::ReserveBirth)",)),
            ("a timer blocks retirement even when it lacks a queue entry",
             "None => (first.strip_prefix(armed.as_str()).unwrap_or(&first).to_owned(), None),", ("None => return Ok(None),",)),
            ("a named move checks the current birth generation and serving name before reservation",
             "self.require_free_to_leave(cell, database, &placed.route, name.as_deref()).await?;", ("",)),
            ('a pool retires only after a drain and a fresh scan for routes and timers',
             "if !draining {", ("if false {",)),
            ('a pool retires only after a drain and a fresh scan for routes and timers',
             "if let Some(database) = self.route_in_pool(cell, pool).await? {", ("if let Some(database) = None {",)),
            ('a pool retires only after a drain and a fresh scan for routes and timers',
             "if let Some(timer) = self.armed_timer(pool).await? {", ("if let Some(timer) = None {",)),
            ("a name returns only the generation bound to the requested database",
             "if bound == database => Some(generation),", ("if true => Some(generation),",)),
            ("a database publishes only a reservation of the requested pool and reuses only its own route",
             "if reference.pool() == pool => RouteStep::PublishBirth,", ("=> RouteStep::PublishBirth,",)),
            ("a database publishes only a reservation of the requested pool and reuses only its own route",
             "if placed.route.pool == *pool => RouteStep::Done(placed.route.clone()),", ("=> RouteStep::Done(placed.route.clone()),",)),
            ("retiring a lost route accepts only its source pool or its recorded successor",
             "if *database == successor => RouteStep::Done(()),", ("=> RouteStep::Done(()),",)),
            ("vacating a bound name compares the observed tag and retains its generation",
             "&RouteNameBinding::Vacant { generation }).await?;", ("&RouteNameBinding::Vacant { generation: NonZeroU64::MIN }).await?;",)),
            ("source sealing requires completed destination admission",
             ") -> AfterApply<LifecycleOutcome> {", (") -> Result<LifecycleOutcome> {",)),
            ('a birth claims its route in the act that binds its name',
             'self.records.bind_name(&self.cell, &self.pool, name, db, RouteClaim::Claim).await?,', ("{},",)),
            ("unpublished forks do not yield an admission birth key",
             "binding.filter(|binding| binding.access.admits(member))",
             ("binding",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_cell_account_edits_require_control_and_compare_the_revision(self):
        for law, original, mutant in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', 'unchecked'),
            (
                "the home account is outside the member family",
                "if account == home {",
                "if false {",
            ),
            (
                "an account edit compares the observed revision",
                "|record| record.state == state,",
                "|_| true,",
            ),
        ):
            self.check_rejected_replacements("member-account-control", law, original, (mutant,))

    def test_issuer_follows_the_home_membership_authority(self):
        for law, original, mutant in (
            (
                "every member issuance reads the current account and requires Open",
                "Ok(current.is_some_and(|record| record.state == CellAccountState::Open))",
                "Ok(current.is_some())",
            ),
            (
                "the point read uses the home bucket owner and the supplied register key",
                ".expected_bucket_owner(self.owner.as_str())\n            .key(&key)",
                ".key(&key)",
            ),
            (
                "the account source passes the requested account key to the point reader",
                "self.registers.read(key.as_str())",
                'self.registers.read("other")',
            ),
            (
                "cell account records can only be written by Control",
                'Statement::deny(foreign, foreign_actions, resources.clone(), Condition::OutsideControl)',
                'Statement::deny(foreign, foreign_actions, resources.clone(), Condition::Node)',
            ),
            (
                "cell account closure records cannot be deleted",
                'delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObject", "s3:DeleteObjectVersion"], resources.clone(), None))',
                'delete.map(|sid| Statement::deny(sid, vec!["s3:DeleteObjectVersion"], resources.clone(), None))',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                "vec![Resource::TypedRegisters], Condition::Unconditional",
                "vec![Resource::Root(Store::Registers, \"rtdb/*\")], Condition::Unconditional",
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'vec![Resource::Root(Store::Log, "*")], Condition::Unconditional',
                'vec![Resource::Root(Store::Log, "head/*")], Condition::Unconditional',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Self::TypedRegisters => vec![typed_registers_path()],',
                'Self::TypedRegisters => vec!["rtdb/*".into()],',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Resource::TypedRegisters => typed_registers_path(),',
                'Resource::TypedRegisters => "rtdb/*".into(),',
            ),
            (
                "protected node compare and set remains refused",
                "node_protected(), Condition::NodeCompareAndSet",
                "node_protected(), Condition::CreateOnly",
            ),
            (
                "protected node deletes remain refused",
                "node_protected(), Condition::Node)",
                "vec![Resource::TypedRegisters], Condition::OutsideControl)",
            ),
            (
                "cell policy scopes use the physical register prefix",
                'locator.path(template_binding(locator.scope), literal)',
                'format!("rtdb/cell/{}/*", template_binding(locator.scope))',
            ),
            (
                "member invocation is restricted to the organization and IAM function URL",
                "principal_org_id       = local.member_org\n  function_url_auth_type = \"AWS_IAM\"",
                "function_url_auth_type = \"AWS_IAM\"",
            ),
            (
                "RAM shares the member gateway only with the dedicated cell OU",
                "principal          = \"arn:${local.partition}:organizations::${var.cell_accounts.organization_management_account_id}:ou/${local.member_org}/${local.member_ou}\"",
                "principal          = \"arn:${local.partition}:organizations::${var.cell_accounts.organization_management_account_id}:organization/${local.member_org}\"",
            ),
            (
                "the member RAM resources are the Cell Transit Gateways",
                "resource_arn       = data.aws_ec2_transit_gateway.members[each.key].arn",
                'resource_arn       = aws_security_group.role["node"].arn',
            ),
            (
                "the member RAM trust lists are the Cell managed prefix lists",
                "resource_arn       = data.aws_ec2_managed_prefix_list.trusted[each.key].arn",
                'resource_arn       = aws_security_group.role["node"].arn',
            ),
            (
                "the second Lambda permission is restricted to function URL calls",
                "principal_org_id         = local.member_org\n  invoked_via_function_url = true",
                "principal_org_id         = local.member_org\n  invoked_via_function_url = false",
            ),
            (
                "a denied issuer point read is the typed storage denial, never absence",
                "ReadFailure::Denied => Err(Anomaly::from(rtdb_unit_contract::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() })),",
                "ReadFailure::Denied => Ok(None),",
            ),
            (
                "a denied issuer point read is the typed storage denial, never absence",
                "ReadFailure::Denied => Err(Anomaly::from(rtdb_unit_contract::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() })),",
                "ReadFailure::Denied => Err(unavailable(error)),",
            ),
            (
                "a denied issuer point read is the typed storage denial, never absence",
                "let denied = bijection_object_store::s3_denied(status, service.and_then(ProvideErrorMetadata::code));",
                "let denied = false;",
            ),
            (
                "only a 404 with NoSuchKey proves an issuer record is absent",
                "match step::read_failure(status, denied, matches!(service, Some(GetObjectError::NoSuchKey(_)))) {",
                "match step::read_failure(Some(404), denied, matches!(service, Some(GetObjectError::NoSuchKey(_)))) {",
            ),
            (
                "only a 404 with NoSuchKey proves an issuer record is absent",
                "match step::read_failure(status, denied, matches!(service, Some(GetObjectError::NoSuchKey(_)))) {",
                "match step::read_failure(status, denied, true) {",
            ),
            (
                "the issuer requests a complete S3 record",
                ".customize().interceptor(bijection_object_store::s3::CompleteS3Read)",
                "",
            ),
            (
                "the issuer holds only point-read grants of its admission records and no list grant",
                'Statement::allow(read.into(), vec!["s3:GetObject"], vec![access.resource()], None)',
                'Statement::allow(read.into(), vec!["s3:GetObject", "s3:ListBucket"], vec![access.resource()], None)',
            ),
        ):
            self.check_rejected_replacements("member-account-issuer", law, original, (mutant,))

    def test_member_transit_routes_only_ipv6_aggregates(self):
        shell = "member-network-ipv6"
        for law, original, mutant in (
            ("the transit contract validates only canonical IPv6 aggregates",
             'strcontains(cidr, ":") && cidrhost(cidr, 0) == split("/", cidr)[0]',
             'cidrhost(cidr, 0) == split("/", cidr)[0]'),
            ("the trusted IPv6 prefix list equals the routed gateway ranges",
             "toset([for entry in self.entries : entry.cidr]) == local.member_peer_cidrs",
             "length(self.entries) > 0"),
            ("gateway defaults disable route propagation",
             'default_route_table_propagation == "disable"', 'default_route_table_propagation == "enable"'),
            ("the member routes each peer aggregate using the IPv6 destination",
             "destination_ipv6_cidr_block = each.value.cidr", "destination_ipv6_cidr_block = null"),
            ("the member checks subnet coverage using its IPv6 CIDR",
             'tonumber(split("/", subnet.ipv6_cidr_block)[1]) >= tonumber(split("/", cidr)[1])', "true"),
            ("transit admission uses the single IPv6 prefix list",
             "prefix_list_id    = var.cell.network.trusted_prefix_lists.ipv6", "prefix_list_id    = null"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            shell, "cell transit has no configured attachment propagation",
            'resource "aws_ec2_transit_gateway_route" "peer"',
            ('resource "aws_ec2_transit_gateway_route_table_propagation" "peer"',),
        )
        self.check_forbidden_replacements(
            shell, "member transit has no IPv4 route",
            "destination_ipv6_cidr_block = each.value.cidr", ("destination_cidr_block = each.value.cidr",),
        )
        self.check_forbidden_replacements(
            shell, "IPv4 CIDRs appear only in AWS HTTPS egress rules",
            "security_group_id            = aws_security_group.role[each.value.target].id\n"
            "  referenced_security_group_id = aws_security_group.role[each.value.source].id",
            ("security_group_id            = aws_security_group.role[each.value.target].id\n"
             '  cidr_ipv4                    = "0.0.0.0/0"',),
        )
        for law in ("the Cell permits local IPv4 egress only on HTTPS", "members permit local IPv4 egress only on HTTPS"):
            self.check_rejected_replacements(
                shell, law, "from_port         = 443\n  to_port           = 443",
                ("from_port         = 1\n  to_port           = 65535",),
            )
        self.check_forbidden_replacements(
            shell, "local IPv4 is outside the member subnet precondition",
            'cidrhost("${split("/", subnet.ipv6_cidr_block)[0]}/${split("/", cidr)[1]}"',
            ('cidrhost("${split("/", subnet.cidr_block)[0]}/${split("/", cidr)[1]}"',),
        )
        self.check_forbidden_replacements(
            shell, "local IPv4 is outside the serving subnet precondition",
            "can(cidrhost(subnet.ipv6_cidr_block, 0))", ("can(cidrhost(subnet.cidr_block, 0))",),
        )

    def test_store_ingress_requires_group_membership_at_each_client_boundary(self):
        shell = "member-network-ipv6"
        for law in ("only store_client reaches the NLB", "only store_client reaches the PrivateLink endpoint"):
            self.check_rejected_replacements(
                shell, law, "referenced_security_group_id = aws_security_group.store_client.id",
                ('prefix_list_id = data.aws_ec2_managed_prefix_list.trusted["ipv6"].id',
                 'cidr_ipv6 = "::/0"', 'cidr_ipv4 = "10.0.0.0/8"',
                 'referenced_security_group_id = aws_security_group.role["node"].id'),
            )
        self.check_rejected_replacements(
            shell, "only the NLB reaches the edge task",
            'security_group_id            = aws_security_group.role["ingress"].id\n'
            '  referenced_security_group_id = aws_security_group.nlb.id',
            ('security_group_id            = aws_security_group.role["ingress"].id\n'
             '  referenced_security_group_id = aws_security_group.store_client.id',),
        )
        self.check_rejected_replacements(
            shell, "the Store service requires both named principals and acceptance",
            "allowed_principals         = var.ingress.endpoint_principals\n  acceptance_required        = true",
            ('allowed_principals = ["*"]\n  acceptance_required = true',
             "allowed_principals = var.ingress.endpoint_principals\n  acceptance_required = false"),
        )
        self.check_rejected_replacements(
            shell, "the cell accepts the endpoint with its sole restricted group",
            "security_group_ids  = [aws_security_group.endpoint.id]",
            ("security_group_ids = [aws_security_group.endpoint.id, aws_security_group.other.id]",),
        )
        nlb = 'resource "aws_security_group" "nlb" {'
        self.check_forbidden_replacements(
            shell, "Store groups have no second ingress rule", nlb,
            tuple('resource "aws_vpc_security_group_ingress_rule" "extra" {\n'
                  f'  security_group_id = aws_security_group.{group}.id\n'
                  '  cidr_ipv6 = "::/0"\n}\n' + nlb for group in ('nlb', 'role["ingress"]')),
        )
        endpoint = 'resource "aws_security_group" "endpoint" {'
        self.check_forbidden_replacements(
            shell, "the PrivateLink endpoint has no second ingress rule", endpoint,
            ('resource "aws_vpc_security_group_ingress_rule" "extra" {}\n' + endpoint,),
        )
        self.check_forbidden_replacements(
            shell, "Store admission cannot bypass standalone ingress rules", nlb,
            (nlb + '\n  ingress {\n    ipv6_cidr_blocks = ["::/0"]\n  }',
             'resource "aws_security_group_rule" "extra" {}\n' + nlb),
        )

    def test_one_edge_port_reaches_the_ingress_task(self):
        shell = "member-network-ipv6"
        self.check_rejected_replacements(
            shell, "the edge has one TCP port through the NLB and task",
            'port              = local.edge_port', ('port              = 443',),
        )
        self.check_forbidden_replacements(
            shell, "the edge has no second network listener",
            'shutdownGraceSecs: 20', ("shutdownGraceSecs: 20\n        flightListen: '[::]:3000'",),
        )

    def test_store_dns_and_member_listener_binds_use_ipv6(self):
        shell = "member-network-ipv6"
        self.check_rejected_replacements(
            shell, "Store has one wildcard AAAA alias to the NLB",
            'type    = "AAAA"', ('type    = "CNAME"', 'type    = "A"'),
        )
        self.check_forbidden_replacements(
            shell, "Store publishes no A or CNAME record", 'type    = "AAAA"',
            ('type    = "AAAA"\n  type = "A"', 'type    = "AAAA"\n  type = "CNAME"'),
        )
        self.check_rejected_replacements(
            shell, "the NLB dials IPv6 targets", 'ip_address_type      = "ipv6"',
            ('ip_address_type      = "ipv4"',),
        )
        self.check_forbidden_replacements(
            shell, "deployment listeners never bind an IPv4 literal", "worker:\n          peer: '[::]:${local.peer_port}'",
            ("worker:\n          peer: '0.0.0.0:${local.peer_port}'",),
        )
        self.check_rejected_replacements(
            shell, "every IPv6 TCP socket binds IPv6-only", "    socket.set_only_v6(true)?;",
            ("    socket.set_only_v6(false)?;", "    "),
        )

    def test_ipv4_is_refused_at_member_address_admission(self):
        shell = "member-network-ipv6"
        for law, original, mutant in (
            ("native and mapped IPv4 return the member address refusal",
             "endpoint_step::refusal_code(error, errors::MEMBER_IPV4, errors::ADDRESS_KIND)",
             "endpoint_step::refusal_code(error, errors::ADDRESS_KIND, errors::ADDRESS_KIND)"),
            ("socket addresses use the member contract",
             "member_address(address).map(drop).map_err(member_address_refusal)", "Ok(())"),
            ("literal endpoints use the member contract",
             "Advertisement::Refused(error) => Err(member_address_refusal(error)),",
             "Advertisement::Refused(_) => Ok(()),"),
            ("TCP member addresses reach the domain family check",
             "Self::Tcp(addr) => require_member_address(*addr),", "Self::Tcp(_) => Ok(()),"),
            ("all DNS answers are checked before dialing",
             "for addr in &addrs {\n        addr.require_member_family()?;\n    }", ""),
            ("a concrete member bind is checked before the transport is opened",
             "addr.require_member_family()?;\n        self.0.bind(addr).await", "self.0.bind(addr).await"),
            ("peer TLS checks the remote IP before admitting identity",
             "stream.peer_addr().require_member_family()?;", ""),
            ("an advertised IP is checked before publication",
             "rtdb_domain::member_endpoint::check_member_endpoint(&endpoint)?;", ""),
            ("peer record admission returns address refusal",
             "let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;", "let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await.ok().flatten();"),
            ("a listed member is checked before routing can use it",
             "            record.role.require_data_advertisement()?;\n            if record.node != *node {",
             "            if record.node != *node {"),
            ("data advertisement admission refuses Control and checks each endpoint",
             "Self::Control { .. } => return Err(Anomaly::from_code(", "Self::Control { .. } => Err(Anomaly::from_code("),
            ("data advertisement admission refuses Control and checks each endpoint",
             "std::iter::once(addr).chain(client)", "std::iter::once(addr)"),
            ("membership snapshots check addresses on both restore and gossip",
             "if let Err(error) = record.role.require_data_advertisement() {", "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            "membership", "control dispatch compares the selected live roster registration after TLS and before exchange",
            "pool_of(&peer.scope), peer.role == PoolRole::Control, peer.node.to_string() == member.node().as_str(),",
            ("pool_of(&peer.scope), peer.role == PoolRole::Control, true,",),
        )
        self.check_rejected_replacements(
            "membership", "data peer admission checks the authenticated scope and tests the lease after the exact key read",
            "let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;\n        let now = rtdb_cell_registers::timing::wall_millis(wall);",
            ("let now = rtdb_cell_registers::timing::wall_millis(wall);\n        let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;",),
        )
        self.check_rejected_replacements(
            shell, "each deployed role runs on the member network",
            "let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));",
            ("let network: Arc<dyn Network> = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));",),
            occurrences=5,
        )

    def test_rtdb_consumes_logkeepers_ipv6_configuration(self):
        shell = "member-network-ipv6"
        self.check_rejected_replacements(
            shell, "the Logkeeper module consumes the Cell's trusted IPv6 list",
            "trusted_prefix_list_ids   = toset([var.trusted_prefix_lists.ipv6])",
            ("trusted_prefix_list_ids   = toset([])",),
        )
        self.check_forbidden_replacements(
            shell, "Logkeeper owns keeper admission", 'module "keepers" {',
            ('resource "aws_vpc_security_group_ingress_rule" "keeper_trusted" {}\n\nmodule "keepers" {',),
        )
        self.check_rejected_replacements(
            shell, "the log client dials the addresses of the admitted bootstrap members",
            "KeeperEndpoint { member, addresses: entry.addresses }",
            ("KeeperEndpoint { member, addresses: Vec::new() }",),
        )
        self.check_forbidden_replacements(
            shell, "RTDB has no keeper family fallback",
            "ClusterConfig::new(cluster, endpoints, policy)",
            ("ClusterConfig::new(cluster, preferred_by(Family::Ipv4, endpoints), policy)",),
        )

    def test_logkeeper_head_writes_stay_within_the_nodes_storage_domain(self):
        shell = "logkeeper-head-domains"
        for law, original, mutant in (
            ("the cell IAM domain comes from the declared storage domain",
             'domain      = var.storage.domain', 'domain      = "other"'),
            ("the cell renders member head grants in its single storage domain",
             'domain        = local.domain', 'domain        = "other"'),
            ("member register grants preserve action conditions and match the account scoped role",
             'op => merge(try(jsondecode(grants[0].rule).Condition[op], {}), try(local.member_conditions[jsondecode(grants[0].roles)[0]][op], {}))',
             'op => try(jsondecode(grants[0].rule).Condition[op], {})'),
            ("member register grants preserve action conditions and match the account scoped role",
             'jsonencode([grant.rule, grant.roles]) => grant...', 'jsonencode([grant.rule]) => grant...'),
            ("pool domain inspection reads the durable binding",
             'let binding = records.pool_domain(&pool).await?.ok_or_else(||',
             'let binding = Some(Domain::new("main")).ok_or_else(||'),
            ("the old names are gone before the pools and their processes are listed, and the new ones are bound last",
             'if let Err(running) = self.require_stopped(&pool, clock).await {', 'if let Err(running) = Ok::<(), Anomaly>(()) {'),
            ("a domain without media that has pools takes none but by its move",
             'if let Err(pools) = step::initial_media(pools) {', 'if let Err(pools) = step::initial_media(Vec::<Pool>::new()) {'),
            ("a pool with another domain is refused before its media are read",
             'map(|bound| (bound == record, bound))', 'map(|bound| (true, bound))'),
            ("a process confirms its media after it advertised itself, and only a confirmation lets it enter",
             'result = self.records.confirm_pool_domain(&self.pool, opened) => result.err(),',
             '_ = self.records.confirm_pool_domain(&self.pool, opened) => None,'),
            ("a process confirms its media after it advertised itself, and only a confirmation lets it enter",
             'return Ok(false);\n                    }\n                    result = self.records.confirm_pool_domain',
             'return Ok(true);\n                    }\n                    result = self.records.confirm_pool_domain'),
            ("a process confirms its media after it advertised itself, and only a confirmation lets it enter",
             'return Ok(false);\n                }\n                result = self.renew()', 'return Ok(true);\n                }\n                result = self.renew()'),
            ("a process that waits to enter takes no work",
             'if self.opened.is_some() && !self.entered.load(Ordering::Acquire) { mark_draining(&mut role, true); }', ''),
            ("a process that may not enter tells it as an incident and ends",
             'let _ = rtdb_net::timeout(self.monotonic.as_ref(), self.config.ttl, self.withdraw()).await;\n                    return Err(error);', 'continue;'),
            ("a process that runs has entered",
             'if !self.enter(&cancellation).await? { return Ok(()); }', 'let _ = self.enter(&cancellation).await;'),
            ('a node replays its served log only after the records of its pool name that log',
             'self.records.record_served_log(&self.pool(), node).await?;\n        claims.open().await?;', 'claims.open().await?;\n        self.records.record_served_log(&self.pool(), node).await?;'),
            ("no component starts before the process entered its pool",
             '() = entered.cancelled() => {}', '() = std::future::ready(()) => {}'),
            ("only an entry, or a process that enters no pool, lets the components start",
             'if !self.enters { self.entered.cancel(); }', 'self.entered.cancel();'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for law, original, mutant in (
            ("the log's grants are rendered for the registered domain alone",
             "module.keepers.client_policies[local.domain].writer", "module.keepers.client_policies[var.cell].writer"),
            ("the log's grants are rendered for the registered domain alone",
             "follower = module.keepers.client_policies[local.domain].reader",
             "follower = module.keepers.client_policies[local.domain].reader\n      control = module.keepers.client_policies[local.domain].control"),
            ("Control attaches the registered domain's Logkeeper statements unchanged",
             "module.keepers.client_policies[local.domain].control", "module.keepers.client_policies[var.cell].control"),
            ("Control attaches the registered domain's Logkeeper statements unchanged",
             "Statement = local.control_statements", "Statement = local.registers_policy.control"),
            ("the scope is the registered domain with both key copies",
             "(local.domain) = {", "(var.cell) = {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            shell, "the cell template and IAM renderer contain no Logkeeper object prefixes",
            '"Action": ["s3:PutObject"], "Resource": ${jsonencode(["${registers}/registers/rtdb/pool/*/self/*"])}',
            (
                '"Action": ["s3:PutObject"], "Resource": ${jsonencode(["${log_registers}/head/*"])}',
                '"Action": ["s3:GetObject"], "Resource": ${jsonencode(["${log_registers}/head-annex/${domain}/*"])}',
                '"Action": ["s3:ListBucket"], "Condition": {"StringLike": {"s3:prefix": ["head/"]}}',
                '"Action": ["s3:GetObject"], "Resource": ${jsonencode(["${log_registers}/destroyed-stores/*"])}',
            ),
        )
        self.check_forbidden_replacements(
            shell, "the pool template contains no Logkeeper object prefixes",
            '"Sid": "NodePoolSelfWrite", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": ${jsonencode(["${registers}/registers/rtdb/pool/${pool}/self/*"])}',
            ('"Sid": "NodePoolSelfWrite", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": ${jsonencode(["${registers}/head/*"])}',),
        )

    def test_member_storage_authority_stays_with_the_cell_and_account(self):
        for law, original, mutant in (
            (
                "storage membership is scoped to the cell OU",
                "\"ForAnyValue:StringEquals\" = { \"aws:PrincipalOrgPaths\" = var.cell_accounts.organization_path }",
                "\"ForAnyValue:StringLike\" = { \"aws:PrincipalOrgPaths\" = \"*\" }",
            ),
            (
                "the pool tag is scoped to the authenticated cell account",
                "StringLike = { \"aws:PrincipalTag/rtdb_pool\" = \"m-$${aws:PrincipalAccount}-*\" }",
                "StringLike = { \"aws:PrincipalTag/rtdb_pool\" = \"m-*\" }",
            ),
            (
                "member grants bind the tagged pool to its process role ARN",
                "ArnLike = { \"aws:PrincipalArn\" = \"arn:${local.partition}:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}\" }",
                "ArnLike = { \"aws:PrincipalArn\" = \"*\" }",
            ),
            (
                "a member follower can only decrypt through S3",
                "role == \"follower\" ? [\"kms:Decrypt\"] : [\"kms:GenerateDataKey\", \"kms:Decrypt\"]",
                "[\"kms:GenerateDataKey\", \"kms:Decrypt\"]",
            ),
            (
                "member grants extend the existing key bucket policy",
                "jsondecode(data.aws_iam_policy_document.bucket[\"replica_${each.key}\"].json).Statement,",
                "[],",
            ),
            (
                "the recovery key stays in the home account",
                "data.aws_caller_identity.replica.account_id == local.account",
                "true",
            ),
            (
                "only the home account can obtain the control certificate",
                "prefix == \"rtdb\", home, reserved, code)",
                "prefix == \"rtdb\", true, reserved, code)",
            ),
            (
                "the issuer rejects another accounts pool namespace",
                "member_pool_owner_admitted(home, owner.is_some(), owner == Some(account))",
                "member_pool_owner_admitted(home, owner.is_some(), owner.is_some())",
            ),
        ):
            self.check_rejected_replacements("member-storage", law, original, (mutant,))

    def test_pool_feed_cancellation_wins_a_pending_page_read(self):
        law = "cancellation wins over a pending keeper page before its position is installed"
        for original, mutant in (
            ("&mut Cancel(cancellation))", "&mut ())"),
            ("Ok(page) => self.take_in(page),", "Ok(page) => { self.subscription.position = None; self.take_in(page) }"),
        ):
            self.check_rejected_replacements("pool-feed", law, original, (mutant,))

    def test_witness_registration_preserves_the_scope_and_its_source(self):
        law = "registration passes the captured rows and original selection separately"
        for original, mutant in (
            ("footprint.row_scope().map(|(places, _)| places)", "None"),
            ("|| footprint.membership().is_some()", "|| false"),
            ("Root::Membership => {}", "Root::Membership => root.include(&digest, &data, None),"),
            ("for place in places {", "for place in &selection.partition_in {"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (mutant,))

    def test_pool_feed_sweep_judges_the_held_cursor_before_repairing(self):
        self.check_rejected_replacements(
            "pool-feed", "a prior undelivered advance is judged before the next observation",
            "observe_head(overdue, change, incomplete())", ("observe_head(false, change, incomplete())",),
        )
        self.check_rejected_replacements(
            "pool-feed", "only a transient head application refusal waits for the next sweep",
            "Err(reason) => Err(reason),", ("Err(_) => Ok(()),",),
        )
        repeated = "a repeated feed change is skipped only when the held head covers its version and committed position"
        for original, mutant in (
            ("head_progress(from, state.and_then(|state| state.committed.as_ref()).and_then(|cut| cut.position))", "u64::MAX"),
            ("committed: change.through.0", "committed: 0"),
            ("version: change.head_version", "version: 0"),
            ("held_point(Some(state), 0, 0).covers(told_point(change))", "true"),
            ("self.apply_feed_change(reader, change, cursors, changes).await", "Ok(Applied::Consumed)"),
        ):
            self.check_rejected_replacements("pool-feed", repeated, original, (mutant,))

    def test_pool_feed_sweep_rechecks_unproved_cursors_and_routes_refusals(self):
        self.check_rejected_replacements(
            "pool-feed", "a sweep separates unheld requests from resumed cursors lacking proof",
            ".map(|held| held.admitted)", (".map(|_| true)",),
        )
        self.check_rejected_replacements(
            "pool-feed", "a resumed head checks coverage before a missing report can name the requested database",
            "let head = if unproved.contains(&database) {", ("let head = if false {",),
        )
        self.check_rejected_replacements(
            "pool-feed", "a resumed head checks coverage before a missing report can name the requested database",
            "matches!(change, Ok(None)), self.by_id.contains(&database)",
            ("change.is_err(), self.by_id.contains(&database)", "matches!(change, Ok(None)), true"),
        )
        self.check_rejected_replacements(
            "pool-feed", "subscription endings route every keeper fault and only cancellation suppresses the refusal",
            "FeedEnd::Unavailable { .. } => return Some(Reason::Unavailable(Empty {})),", ("FeedEnd::Unavailable { .. } => return None,",),
        )
        self.check_rejected_replacements(
            "pool-feed", "subscription endings route every keeper fault and only cancellation suppresses the refusal",
            "FeedEnd::Corrupted => FeedFault::Corrupted,", ("FeedEnd::Corrupted => return None,",),
        )
        self.check_rejected_replacements(
            "pool-feed", "subscription endings route every keeper fault and only cancellation suppresses the refusal",
            "FeedEnd::Unread(error) => return Some(refusal(&error)),", ("FeedEnd::Unread(_) => return None,",),
        )

    def test_pool_envelope_preserves_the_cell_gate_and_the_published_estimates(self):
        self.check_rejected_replacements(
            "membership", "the serving envelope checks the principal before reading its publication",
            "CellRead::Envelope, self.principal.role_session(), false",
            ("CellRead::Envelope, None, false", "CellRead::Journal, self.principal.role_session(), false"),
        )
        self.check_rejected_replacements(
            "membership", "writer estimates and headroom come from one published pool",
            "writer_capacity.and_then(|capacity| capacity.submits_per_second())",
            ("writer_capacity.and_then(|capacity| capacity.submits_per_batch_milli)", "Some(0)"),
        )

    def test_pool_feed_close_reports_unavailable(self):
        self.check_rejected_replacements(
            "pool-feed",
            "only a delivered page keeps the receiver and its cancellation guard",
            "pool_feed_step::receive(received, (pages, running), Reason::Unavailable(Empty {}))",
            ("pool_feed_step::receive(received, (pages, running), Reason::Forbidden(Empty {}))",),
        )

    def test_pool_feed_horizons_are_scoped_to_delivered_shards(self):
        sweep = "a sweep takes its databases and the pages that named them together"
        birth = "a page carries the advanced cursor and derives its version only from the same database's birth"
        cut = "the scoped head carries the sampled cut without a stamp and only declared loss permits rollback"
        for law, original, mutant in (
            (
                "a page claims completeness only with a sweep's claim",
                "named_in_pages: claim.as_ref().map(Claim::pages),",
                "named_in_pages: None,",
            ),
            (sweep, "let pages = state.pages;", "let pages = state.pages + 1;"),
            (sweep, "watch.time.time_window().await.ok()?.lower()", "watch.time.time_window().await.ok()?.upper()"),
            (sweep, "pool_feed_step::sweep_cut(at.bound_us(), at.skew_us())", "at.bound_us()"),
            (sweep, "if let Some(at) = start {", "{ let at = start.unwrap_or_default();"),
            (
                "an advance is told only to a reader that the audience of its database admits",
                "cursors.get(&id).map(|held| held.admitted)",
                "cursors.get(&id).map(|_| true)",
            ),
            (birth, "advance_cursor(&mut state, change, &head)?;", ""),
            (birth, "if packet.database().uuid() != change.db.db {", "if false {"),
            (birth, "Ok((Some(line), detail))", "Ok((None, detail))"),
            (birth, "line.version(Lsn(cut.position))", "line.version(Lsn(0))"),
            (birth, "cursor: Some(state),", "cursor: None,"),
            (cut, "position: Some(through), time_micros: None", "position: Some(through), time_micros: Some(0)"),
            (cut, "pool_watch_step::head_stands(held, head.version)", "true"),
            (cut, "pool_watch_step::takes_cut(prior, change.through.0, lost)", "pool_watch_step::takes_cut(prior, change.through.0, true)"),
            (cut, "state.committed = Some(head.cut.clone().ok_or_else(incomplete)?);", "state.committed = None;"),
            (
                "a cursor that a request brought proves no audience",
                "HeldCursor { cursor, admitted: false, _memory: None }",
                "HeldCursor { cursor, admitted: true, _memory: None }",
            ),
            (
                "a page is counted before it is sent",
                "watch.release_feed(node, renewed, target_ranges)",
                "Ok(())",
            ),
            (
                "a page is counted before it is sent",
                "    *pages += 1;\n",
                "",
            ),
            (
                "a database that only the request named passes the decision of the head answers and the feed's intervals before its head is read",
                "watch.covered_birth(&self.node, &self.principal, database).await? else { return Ok(None) };",
                "watch.pool.is_empty().then(Vec::new) else { return Ok(None) };",
            ),
            (
                "a database that only the request named passes the decision of the head answers and the feed's intervals before its head is read",
                "if !self.ranges.iter().any(|range| range.contains(&birth)) {",
                "if false {",
            ),
            (
                "a database asked for by id that is not served is told as not covered",
                "FirstRead::Missing => {\n                    not_covered.insert(database);",
                "FirstRead::Missing => {",
            ),
            (
                "a database asked for by id that is not served is told as not covered",
                "pool_feed_step::first_read(head, told.contains(&database))",
                "pool_feed_step::first_read(head, false)",
            ),
            (
                "a database asked for by id that is not served is told as not covered",
                "told.remove(&database);",
                "",
            ),
            (
                "a head that could not be read shows nothing",
                "if !matches!(head, Ok(Some(_))) {",
                "if head.is_err() {",
            ),
            (
                "a full subscription page carries no horizon from its undelivered tail",
                "shard_horizons: Vec::new(), not_covered: Vec::new(),\n                                        }, full,",
                "shard_horizons: wire_horizons(&ranges, sweeps), not_covered: Vec::new(),\n                                        }, full,",
            ),
            (
                "a full subscription page carries no horizon from its undelivered tail",
                "}, full, delivered.as_ref(), delivered.as_ref()).await;",
                "}, full, delivered.as_ref(), Some(&feed_page.position)).await;",
            ),
        ):
            self.check_rejected_replacements("pool-feed", law, original, (mutant,))

    def test_pool_feed_reads_every_head_after_a_gap_and_a_page_carries_what_it_passes(self):
        gap = "a page moves only the cursor of its keeper, and one that does not go on from there leaves every head to read"
        gone = "a keeper that leaves while it refuses leaves every head to read"
        ring = "the reading after a gap passes only the databases that its page reads"
        named = "every selected database that a commit or a gap names is read before the page carries its position"
        end = "a feed page reports More unless no head is left to read and every keeper that answered had nothing more"
        refused = "a refused keeper moves no cursor, and a page that no keeper answered fails"
        wait = "a wait moves the position only past commits that the selection does not tell of, so it can be cancelled anywhere"
        for law, original, mutants in (
            (gap, "        if !continued {\n", ("        if false {\n",)),
            (gap, 'KeeperPoint::Joined => page.from.source == self.keeper && page.from.sequence == 0,', ("KeeperPoint::Joined => true,",)),
            (gap, 'KeeperPoint::At { store, wal_seq } => page.continues(FeedCursor { source: self.keeper, store, sequence: wal_seq }),',
             ('KeeperPoint::At { wal_seq, .. } => page.from.source == self.keeper && page.from.sequence == wal_seq,',)),
            (gap, "self.cursors.iter_mut().find(|held| held.keeper == keeper)", ("self.cursors.first_mut()",)),
            (gone, "            self.position.owe_heads();\n", ("",)),
            (gone, "page_step::departure(self.refused.contains_key(&keeper), self.current.contains(&keeper))",
             ("page_step::departure(self.refused.contains_key(&keeper), true)",)),
            (ring, "position.set_ring(ring_step::taken(ring, next));", ("position.set_ring(None);",)),
            (named, "let changes = self.tell(selection, wanted).await?;",
             ("let changes = self.tell(selection, wanted).await.unwrap_or_default();",)),
            (named, "changes.extend(told.map_err(FeedPollError::Unread)?.into_iter().flatten());",
             ("changes.extend(told.into_iter().flatten().flatten());",)),
            (named, "wanted.extend(reading.named.iter().map(|(db, named)| (*db, Some(*named))));", ("",)),
            (named, "owed.into_iter().map(|db| (db, None)).collect();", ("BTreeMap::new();",)),
            (named, "claim: Some(commit.through)", ("claim: None",)),
            (named, "self.source.observe(db, feed_key, named.and_then(|named| named.claim))",
             ("self.source.observe(db, feed_key, None)",)),
            ("a new keeper starts at its first row and joins at most once",
             "!self.holds(*keeper)", ("true",)),
            ("the last turn is behind all keepers that did not have a turn",
             "read.contains(&held.keeper)", ("!read.contains(&held.keeper)",)),
            ("the position refuses duplicate keeper cursors before reading its ring",
             "!keepers.insert(cursor.keeper.0)", ("false",)),
            ("a resumed position consumes the entire tagged body",
             "!cursor_step::body_complete(body.len())", ("false",)),
            ("a keeper missing from an incomplete roster cannot be dismissed",
             "if !roster.complete {", ("if false {",)),
            ("a wait rechecks the roster before reading another commit",
             "joined, self.complete, missing", ("joined, true, missing",)),
            ("a page charges commits before filtering the databases they name",
             'page_step::charge_commits(self.left, page.hints.len())', ("self.left",)),
            ("a gap reserves the head share before any keeper is read",
             "page_step::commit_budget(budget, position.owes_heads())", ("budget",)),
            ("a short round passes the turn of exactly the keepers read",
             "reading.position.pass_turn(&read);", ("reading.position.pass_turn(&[]);",)),
            ("a single database gap reads that head before clearing the debt in the returned position",
             "return Ok(vec![*db]);", ("return Ok(Vec::new());",)),
            ("a quiet wait sleeps but follows more unselected commits immediately",
             "if page_step::rests(last) {", ("if false {",)),
            (end, "page_step::caught_up(reading.position.owes_heads(), reading.open().is_empty())",
             ("reading.open().is_empty()", "!reading.position.owes_heads()", "changes.is_empty()")),
            (end, "        if page.is_current() {\n            self.current.insert(keeper);",
             ("        if page.commits.is_empty() {\n            self.current.insert(keeper);",)),
            ("a page that goes backwards or holds too many commits is no answer",
             'page_step::admit_commits(page.from.sequence, page.next.sequence, page.hints.len(), max)',
             ('page_step::admit_commits(0, page.next.sequence, page.hints.len(), max)',
              'page_step::admit_commits(page.from.sequence, page.next.sequence, 0, max)')),
            (refused, "self.refused.insert(keeper, cause);", ("self.current.insert(keeper);",)),
            (refused, "return Err(FeedPollError::KeeperRefused(cause));\n        }\n        reading.dismiss",
             ("tracing::warn!(?cause);\n        }\n        reading.dismiss",)),
            (wait, "Ok(if cursor.is_continued_by(page) {", ("Ok(if true {",)),
            (wait, "Some(self.names_selected(selection, page).await?)", ("Some(false)",)),
            (wait, "let (next, advance) = page_step::wait_page(poll, selected, page.is_current());",
             ("let (next, advance) = page_step::wait_page(poll, Some(false), page.is_current());",)),
            (wait, "            if advance {\n                position.take(keeper, &page);",
             ("            if true {\n                position.take(keeper, &page);",)),
        ):
            self.check_rejected_replacements("pool-feed", law, original, mutants)

    def test_an_oversized_cell_item_settles_alone_unless_it_exceeds_transport(self):
        law = "a Cell page accepts an oversized first item and defers the next unless the item alone exceeds transport"
        self.check_rejected_replacements(
            "pool-feed", law, "room(self.first.is_none(), self.bytes, bytes, target, transport_bytes)",
            ("room(false, self.bytes, bytes, target, transport_bytes)", "room(self.first.is_none(), 0, bytes, target, transport_bytes)",
             "room(self.first.is_none(), self.bytes, bytes, target, usize::MAX)"),
        )

    def test_a_cell_byte_spill_keeps_the_initial_live_keeper_sample(self):
        self.check_rejected_replacements(
            "pool-feed", "a byte spill reads again from the same sample of the keepers with a smaller limit",
            "read.feed.read_page(&selection, Some(&from), limit)", ("read.feed.read_page(&selection, start, limit)",),
        )

    def test_pool_feed_never_stands_past_a_change_it_does_not_carry(self):
        self.check_rejected_replacements(
            "pool-feed",
            "a poll page never stands past a change it does not carry",
            "limit = pool_watch_step::retry_limit(index, limit).ok_or_else(incomplete)?;",
            ("let _ = index;\n            return Ok(AppliedPage { changes, from, position: page.position, end: page.end });",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a poll page never stands past a change it does not carry",
            "Applied::PageFull => return Ok(Some(index)),",
            ("Applied::PageFull => continue,", "Applied::PageFull => return Ok(None),"),
        )
        self.check_forbidden_replacements(
            "pool-feed",
            "a spill or a missing predecessor must never expire a cursor",
            "Applied::PageFull => return Ok(Some(index)),",
            ("Applied::PageFull => return Err(expired()),", "Applied::AwaitingPredecessor => return Err(expired()),"),
        )
        full_law = "a full subscription page is delivered at the position it was read from, never past its undelivered changes"
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "}, full, delivered.as_ref(), delivered.as_ref()).await;",
            ("}, full, delivered.as_ref(), Some(&feed_page.position)).await;",),
        )
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "let full = std::mem::take(&mut changes);",
            ("break;\n                                        #[allow(unreachable_code)]\n                                        let full = std::mem::take(&mut changes);",),
        )
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "*delivered = Some(feed_page.position.clone());",
            ("let _ = &delivered;",),
        )

    def test_drop_deadlines_state_the_configured_bound(self):
        shell = "drop-deadline"
        default = "rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND"
        for law, original, mutants in (
            ("the drop deadline uses checked native erasure arming and refuses overflow",
             "legal_erase_by_bound(admitted, legal_erasure_bound)",
             ("legal_erase_by_bound(admitted, std::time::Duration::ZERO)",)),
            ("every drop a desk admits is stamped with the bound the desk was configured with (K11)",
             "DropRecord::stamp(fork_time_lo_micros, self.legal_erasure_bound, origin, basis)",
             (f"DropRecord::stamp(fork_time_lo_micros, {default}, origin, basis)",
              "DropRecord::stamp(fork_time_lo_micros, std::time::Duration::ZERO, origin, basis)")),
            ("a drop a node ends itself is stamped with that node's configured bound (K11)",
             "DropRecord::stamp(lo, self.legal_erasure_bound,",
             (f"DropRecord::stamp(lo, {default},",)),
            ("the control plane's drop is stamped through its desk's configured bound (K11)",
             "let record = self.desk.drop_record(lo_micros, origin, basis, rtdb_cell_registers::records::DropCounters::ordered(owed_counters_abandoned))?;",
             (f"let record = DropRecord::stamp(lo_micros, {default}, origin, holds);",
              "let record = self.desk.drop_record(lo_micros, DropOrigin::default(), basis, rtdb_cell_registers::records::DropCounters::ordered(owed_counters_abandoned))?;")),
            ("a node's lifecycle acts take the bound its storage domain is configured with (K11)",
             "databases.opener().legal_erasure_bound(),",
             (f"{default},",)),
            ("a node's lifecycle desk takes the deployment's stated legal erasure bound (K11)",
             "storage_configuration.domain_storage.legal_erasure_bound,",
             (f"{default},",)),
            ("the control process's desk takes the deployment's stated legal erasure bound (K11)",
             "&effects, legal_erasure_bound,",
             ("&effects, rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND,",)),
            ("the control process parses the bound its deployment states, and no other (K11)",
             "let legal_erasure_bound = rtdb_host_config::config::parse_duration(&self.legal_erasure_bound)",
             (f"let legal_erasure_bound = {default}; let _ = (&self.legal_erasure_bound)",)),
            ("the control process refuses a zero bound (K11)",
             "if legal_erasure_bound.is_zero() {\n            return Err(",
             ("if false {\n            return Err(",)),
            ("the control process's bound is a required field with no default (K11)",
             "\n    pub legal_erasure_bound: String,",
             ("\n    pub legal_erasure_bound_gone: String,",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        law = "no erase or drop deadline path has a default: the bound is stated by the deployment, never inherited (K11)"
        for original, mutants in (
            ("pub legal_erasure_bound: String,",
             ("#[serde(default)]\n    pub legal_erasure_bound: String,",)),
            ("let legal_erasure_bound = rtdb_host_config::config::parse_duration(&self.legal_erasure_bound)",
             ("let legal_erasure_bound = rtdb_host_config::config::parse_duration(&self.legal_erasure_bound).unwrap_or(fallback); let _ = legal_erasure_bound",
              "let legal_erasure_bound = self.legal_erasure_bound_secs; let _ = rtdb_host_config::config::parse_duration(&self.legal_erasure_bound)")),
            ("pub legal_erasure_bound: Duration,",
             ("pub legal_erasure_bound: Duration,\n    pub legal_erasure_bound_secs: u64,",)),
            ("pub async fn admit(\n        &self,\n        caller: &CallerScope,",
             ("fn stray_bound() { let legal_erasure_bound = configured.unwrap_or_default(); }\n"
              "    pub async fn admit(\n        &self,\n        caller: &CallerScope,",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("a drop's deadline never carries the default bound: it comes from the configured bound or the stamped record (K11)",
             "DropRecord::stamp(lo, self.legal_erasure_bound,",
             (f"DropRecord::stamp(lo, {default},",)),
            ("a drop's deadline never carries the default bound: it comes from the configured bound or the stamped record (K11)",
             "pub struct ControlPlane {",
             ("fn stray(now: Timestamp) { rtdb_domain::erasure_time::legal_erase_by(now); }\npub struct ControlPlane {",)),
            ("a drop's deadline never carries the default bound: it comes from the configured bound or the stamped record (K11)",
             "pub struct DueReportRecord {",
             ("const STRAY: i64 = LEGAL_ERASURE_BOUND;\npub struct DueReportRecord {",)),
            ("no erase or drop deadline is a literal thirty days: it comes from the configured bound or the stamped record (K11)",
             "pub struct ControlPlane {",
             ("const DROP_BOUND_SECS: u64 = 30 * 24 * 60 * 60;\npub struct ControlPlane {",
              "const DROP_BOUND_SECS: u64 = 30 * 86_400;\npub struct ControlPlane {",
              "const DROP_BOUND_SECS: u64 = 2_592_000;\npub struct ControlPlane {")),
            ("no erase or drop deadline is a literal thirty days: it comes from the configured bound or the stamped record (K11)",
             "const LEGAL_ERASURE_BOUND_SECS: u64 = rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND.as_secs();",
             ("const LEGAL_ERASURE_BOUND_SECS: u64 = 30 * 24 * 60 * 60;",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
        self.check_rejected_replacements(
            "fold-subfolds", "closed erasure positions never regress and open coalescing can only tighten",
            "erase_by.0, INFLIGHT)", ("i64::MAX, INFLIGHT)", "erase_by.0, 0)"),
        )

    def test_drop_cannot_seal_before_recording_its_deadline(self):
        evidence = "let evidence = DropEvidence::Named { name: (*name).clone(), record, scope };"
        self.check_rejected_replacements(
            "drop-deadline", "the drop plan records drop evidence and seals via SealPlan::for_drop",
            evidence, ("// omitted",),
        )
        self.check_rejected_replacements(
            "drop-deadline", "the drop plan records drop evidence and seals via SealPlan::for_drop",
            "Told::Checked(Box::new(SealPlan::for_drop(",
            ("Told::Checked(Box::new(SealPlan::unbracketed(",),
        )
        self.check_rejected_replacements(
            "drop-deadline", "an unbound end seals via SealPlan::for_drop",
            ("let plan = SealPlan::for_drop(\n"
             "            &standing_set,\n"
             "            dropped_set,\n"
             "            SealOp::Drop {\n"
             "                expected_version: view.version,"), (("let plan = SealPlan::unbracketed(\n"
                       "            &standing_set,\n"
                       "            dropped_set,\n"
                       "            SealOp::Drop {\n"
                       "                expected_version: view.version,"),),
        )

    def test_drop_and_loss_evidence_belong_to_the_compared_standing(self):
        timer = "a disposal timer acts on the checked drop with no database wake"
        select = "Drop selects its evidence at the exact standing revision"
        recover = "Drop keeps the order and recovers its scope from the ended revision"
        write = "the end stores the order and clears the seat under the observed tag"
        loss = "Loss evidence binds the standing version, the end cut and the named successor"
        for law, original, mutant in (
            (timer, "        Ok(match self.work.dispose(ending).await? {",
             "        self.work.wake_suspended_for_erases(db).await?;\n        Ok(match self.work.dispose(ending).await? {"),
            (timer, "return if ended { Ok(FireOutcome::Superseded) } else { self.look_at_unended(db, since).await };",
             "return Ok(FireOutcome::Done);"),
            (select, "DropScope::observed(observed.version(), &observed.standing)",
             "DropScope::observed(observed.version() + 1, &observed.standing)"),
            (select, "return if observed.standing.is_unbound()", "return if true"),
            (select, "self.judge_drop(&observed, unparkable, &evidence)?;", ""),
            (select, "observed.parked_end().map_or(through.0, |end| end.last_masking)", "0"),
            (select, "&observed.record, through.0, order", "&observed.record, 0, order"),
            (recover, "=> Some(evidence_digest),", "=> None,"),
            (recover, "pool_heads_step::drop_predecessor(ended)", "ended"),
            (recover, "ordered(version, order)", "ordered(0, order)"),
            (write, "end_order: Some(order), seat: None", "end_order: None, seat: None"),
            (write, "order.decision(through)", "order.decision(0)"),
            (write, "let next = prior.value.ended(through, order)?;\n        let key = key(cell, prior.value.database)?;\n"
             "        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await",
             "let next = prior.value.ended(through, order)?;\n        let key = key(cell, prior.value.database)?;\n"
             "        self.standings().cas(Expected::at(&key, None)?, &next).await"),
            ("a quarantined Drop recovers the revision immediately before the end", "ended.saturating_sub(1)", "ended"),
            (loss, "row.revision() != version", "false"),
            (loss, "end_position: intent.through", "end_position: 0"),
            (loss, "order.successor == intent.successor", "true"),
            (loss, "order.evidence.is_complete()", "true"),
            ("Loss requires the same standing and successor and complete evidence",
             "same_standing && same_successor && complete", "same_successor && complete"),
        ):
            self.check_rejected_replacements("drop-deadline", law, original, (mutant,))

    def test_drop_record_cannot_replace_the_first_deadline(self):
        for law, original, mutant in (
            ("the per-pool drop CAS preserves and returns its first record",
             "Ok(Created::Theirs(existing)) => Ok(existing.value),", "Ok(Created::Theirs(_)) => Ok(record.clone()),"),
            ("the per-pool drop CAS preserves and returns its first record",
             "Err(Unfinished::Mismatch) => Err(mismatched_row()),\n            Err(Unfinished::Failed(error)) => Err(error),",
             "Err(Unfinished::Mismatch) => Ok(record.clone()),\n            Err(Unfinished::Failed(error)) => Err(error),"),
            ("drop creation drives each act against the same register, key and record",
             "create_row_act(register, key, value, act)", "create_row_act(register, key, value, create_row_run::Act::Create)"),
            ("a refused create reads its key and an uncertain create settles its prepared write",
             "SendOutcome::NotApplied => Told::Occupied,", "SendOutcome::NotApplied => Told::Unknown(prepared),"),
            ("a refused create reads its key and an uncertain create settles its prepared write",
             "SendOutcome::Unknown => Told::Unknown(prepared),", "SendOutcome::Unknown => Told::Occupied,"),
            ("a reread reports exactly the winning row or its absence",
             "Some(row) => Ok(create_row_run::Told::Found(row)),", "Some(_) => Ok(create_row_run::Told::Missing),"),
            ("settlement returns the competing value and tag together or leaves the outcome open",
             "Told::Found(Tagged { value, tag })", "Told::Created(tag)"),
            ("only a confirmed create wins and both conflict paths keep the competing row",
             "(Stage::Reading, Told::Found(row)) => Next::Done(Ok(Created::Theirs(row))),",
             "(Stage::Reading, Told::Found(_)) => Next::Done(Err(Unfinished::Vanished)),"),
            ("only a confirmed create wins and both conflict paths keep the competing row",
             "(Stage::Settling, Told::Found(row)) => Next::Done(Ok(Created::Theirs(row))),",
             "(Stage::Settling, Told::Found(_)) => Next::Done(Err(Unfinished::Unsettled)),"),
        ):
            self.check_rejected_replacements("drop-deadline", law, original, (mutant,))

    def test_drop_startup_cannot_scan_drop_records_to_restore_timers(self):
        self.check_forbidden_replacements(
            "drop-deadline", "dropped registers do not expose a full-pool listing scan",
            "pub struct DueReportRecord {", ("fn drop_ids() {}\npub struct DueReportRecord {",),
        )
        manifest_path = RULES / "drop-deadline.json"
        check = next(
            check for check in json.loads(manifest_path.read_text())["checks"]
            if "node startup does not scan drop records to restore timers" in check.get("forbid", {})
        )
        for relative, anchor, injected in (
            (
                "rust/crates/cell/src/agent.rs",
                "self.run_writer_tick(cancellation.clone()),",
                "self.restore_drop_timers().await; self.run_writer_tick(cancellation.clone()),",
            ),
            (
                "rust/crates/cell/src/dues/due_runner.rs",
                "pub const TIMER_FAILURE_SERIES: usize =",
                "fn restore_drop_timers() {} pub const TIMER_FAILURE_SERIES: usize =",
            ),
            (
                "rust/crates/cell/src/dues/due_runner/firing.rs",
                "impl DueRunner {",
                "impl DueRunner { fn restore_drop_timers() {}",
            ),
        ):
            with self.subTest(path=relative):
                self.assertIn(relative, check["paths"])
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    for path in check["paths"]:
                        target = root / path
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text((ROOT / path).read_text())
                    trial = root / "drop-deadline.json"
                    trial.write_text(json.dumps({"checks": [{"paths": check["paths"], "forbid": check["forbid"]}]}))
                    self.assertEqual(check_shell(SourceTree(root), trial), [])
                    source = (root / relative).read_text()
                    self.assertEqual(source.count(anchor), 1)
                    (root / relative).write_text(source.replace(anchor, injected, 1))
                    failures = check_shell(SourceTree(root), trial)
                    self.assertEqual(len(failures), 1, failures)
                    self.assertIn("forbidden node startup does not scan drop records to restore timers", failures[0])

    def test_drop_reply_cannot_recompute_its_deadline(self):
        deadline = "unreadable_by_micros: Some(record.unreadable_by_micros)"
        self.check_rejected_replacements(
            "drop-deadline", "the drop reply returns the recorded deadline",
            deadline, (deadline.replace("record.unreadable_by_micros", "retry_deadline"),),
        )
        self.check_rejected_replacements(
            "drop-deadline", 'the erasure proof encodes the drop reply of the database that was named',
            'proof: dropped.encode_to_vec() }',
            ('proof: proto::Dropped::default().encode_to_vec() }',
             'proof: Vec::new() }'),
        )
        self.check_rejected_replacements(
            "drop-deadline", 'the erasure proof encodes the drop reply of the database that was named',
            'Ok(Done::Dropped(dropped)) if dropped.database_id.as_ref() == database.0.as_bytes() =>',
            ('Ok(Done::Dropped(dropped)) =>',),
        )

    def test_drop_paging_covers_every_unfinished_disposal_outcome(self):
        condition = "if !cleanup_step::storage_complete(&step) {\n            self.page_unfinished_drop(ending).await;\n            return step;\n        }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal pass judges every unfinished result and returns the same result",
            condition, (condition.replace("!cleanup_step::storage_complete(&step)", "matches!(step, Ok(Some(_)))"),
                        condition.replace("!cleanup_step::storage_complete(&step)", "matches!(step, Ok(None))")),
        )

    def test_drop_paging_uses_the_keeper_margin(self):
        gate = "if late { super::erasure::ErasureIncident::DropUnreadableLate { database, unreadable_by }.raise(self.storage.incidents()); }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal collector pages within the margin or with an unreadable deadline",
            gate, (gate.replace("if late", "if !late"), ""),
        )

    def test_disposal_pages_by_the_order_in_the_standing(self):
        self.check_rejected_replacements(
            "drop-deadline", "disposal paging takes its deadline from the order in the standing",
            "let deadline = Some(Timestamp(record.unreadable_by_micros));", ("let deadline = None;",),
        )
        unreadable = "None => true,"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal collector pages within the margin or with an unreadable deadline",
            unreadable, (unreadable.replace("true", "false"),),
        )

    def test_register_disposal_goes_through_control_for_the_claiming_shard_owner(self):
        shell = "drop-deadline"
        armed = "Invitation::Absent => None,"
        self.check_rejected_replacements(
            shell, "control checks the exact invitation and retained drop record before cleanup",
            armed, ("Invitation::Absent => return Ok(db),",),
        )
        retained = "if self.0.control_records().dropped(pool, db).await?.is_some() {"
        self.check_rejected_replacements(
            shell, "control checks the exact invitation and retained drop record before cleanup",
            retained, ("if self.0.control_records().dropped(pool, db).await?.is_none() {",),
        )
        owner = ("let shard = disposal_step::claimed_shard(claim.map(|claim| (claim.node == *node, claim.shard)));\n"
                 "        if !shard.is_some_and(|shard| owners.ranks_first(pool, node, &shard.rank_key(pool), now)) {")
        self.check_rejected_replacements(
            shell, "control disposes only for the node holding the invitation's claim from a due shard it ranks first for",
            owner, (owner.replace("claim.node == *node", "true"),
                    owner.replace("owners.ranks_first(pool, node, &shard.rank_key(pool), now)", "true"),
                    owner.replace("!shard.is_some_and", "shard.is_none_or"),
                    "if false {"),
        )
        self.check_rejected_replacements(
            shell, "a node's register disposal goes to the control process through its disposal port",
            "self.disposal.dispose(claimed).await",
            ("self.registers.fire_register_disposal(&self.cell, &self.pool, &claimed.key()).await",),
        )
        self.check_forbidden_replacements(
            shell, "a node never disposes cell registers with its own role",
            "self.disposal.dispose(claimed).await",
            ("self.registers.fire_register_disposal(&self.cell, &self.pool, &claimed.key()).await",),
        )
        self.check_forbidden_replacements(
            shell, "a node never disposes cell registers with its own role",
            "self.executor.dispose_registers(claimed).await?",
            ("self.registers.fire_register_disposal(&self.cell, &self.pool, &claimed.key()).await?",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "Pool::new(peer.scope.pool()), NodeId::new(peer.node.to_string())",
            ("Pool::new(peer.scope.pool()), NodeId::new(key.clone())",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "boxed_send(self.dispose_registers(peer, key)).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "membership.as_ref(), now, &key)", ("&EveryOwner, now, &key)",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "let now = rtdb_cell_registers::timing::wall_millis(self.plane.wall.as_ref());\n        let registers = self.plane.registers();",
            ("let now = 0;\n        let registers = self.plane.registers();",),
        )
        proof = "control disposes only a database whose standing proves its end, and only the registers of the claim's pool and of pools the database left"
        for original, replacement in (
            ("let Some(ending) = Disposable::of(db, &row.value)? else { return Ok(None) };",
             "let Some(ending) = Disposable::of(db, &row.value)? else { return Ok(Some(RegistersOver::Unborn)) };"),
            ("if !cleanup_step::route_allows_cleanup(local) { return Ok(None); }", ""),
            ("EndedAt::of(row.value.revision(), *end, Some(&order.record), now)", "EndedAt::of(row.value.revision(), 0, None, now)"),
            ("if disposal_step::keep_binding(same_pool, names_database) {", "if false {"),
            ("        if let Some(elsewhere) = named_elsewhere {\n            return Err(", "        if let Some(elsewhere) = named_elsewhere {\n            let _ = ("),
        ):
            self.check_rejected_replacements(shell, proof, original, (replacement,))
        for law, original, replacement in (
            ("disposal records the end of a database before its birth record goes",
             "records.record_end(cell, db, &EndedDatabase::of(db, birth, DatabaseEnd::Dropped, at, access)).await", "Ok(())"),
            ("disposal records an unborn end for its caller before the birth record goes",
             "self.record_disposed_end(cell, pool, db, &birth, over, admitted).await?;", ""),
            ("disposal records an unborn end for its caller before the birth record goes",
             "UnbornBirth::of(db, reserved)", "None"),
            ("disposal records an unborn end for its caller before the birth record goes",
             "records.record_unborn(cell, db, &unborn).await,", "Ok(()),"),
            ("a disposal finds its dues by the index and never clears its own work item",
             "marker.kind == DueKind::Dispose, marker.kind.outlives_disposal()", "false, marker.kind.outlives_disposal()"),
            ("an unborn end keeps the birth record that another pool reserved",
             "reserved.is_some_and(|reserved| reserved != pool)", "false"),
            ("an unborn end keeps the birth record that another pool reserved",
             "let ended = matches!(over, RegistersOver::Dropped(_));", "let ended = true;"),
            ("an unborn end keeps the birth record that another pool reserved",
             "        let ended = matches!(over, RegistersOver::Dropped(_));",
             "        let birth = records.named(cell, db).await?.map(|record| record.value);\n        let ended = matches!(over, RegistersOver::Dropped(_));"),
            ("an id retired before any birth is over in every pool of the cell",
             "return Ok(Some(RegistersOver::Unborn))", "return Ok(None)"),
            ("the dispose timer hands the ending that the standing proves to the disposal",
             "self.disposal.dispose(&ending).await", "Ok(None)"),
            ("disposal takes only an unborn id or a drop with the order that the standing keeps",
             "=> Recorded::Lost,", "=> Recorded::Unborn,"),
            ("disposal takes only an unborn id or a drop with the order that the standing keeps",
             "Some(EndingOrder::Drop(order)) => Some(order),", "Some(EndingOrder::Drop(_)) => None,"),
            ("only an ordered drop supplies the revision that it was judged over",
             "DropBasis::Unbound => None,", "DropBasis::Unbound => Some(0),"),
            ("the kept end holds a digest of the birth key and no name", "birth_key: [u8; 32],", "birth_key: Vec<u8>,"),
            ("the first recorded end of a database stands", "self.ended_databases().create(&key, ended)", "self.ended_databases().put(&key, ended)"),
            ("a disposed end is told only to a grant that names the id and its birth key",
             "birth_key, .. } if id == db.as_bytes() => match", "birth_key, .. } => match"),
            ("an end is told only to a grant whose pools and read right cover the database",
             "Ok(in_ceiling(capability, pool.as_str()) && reads(capability, db, birth_key, now)?)", "reads(capability, db, birth_key, now)"),
            ("an end is told only to a grant whose pools and read right cover the database",
             "holds(capability, db, birth_key, Right::Read, now)", "holds(capability, db, birth_key, Right::Write, now)"),
            ("route and scope questions answer a database that does not serve the grant in one place",
             "Err(_) => return Err(self.heads.end_or_unknown(&self.principal, capability, db, now).await),",
             "Err(_) => return Err(Reason::Unauthorized(Default::default())),"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "if named.as_ref().is_some_and(|named| named.access.is_hidden() || !named.access.admits(member)) { return Ok(None); }", ""),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "ended.audience(db, &realm, member), covered)", "rtdb_cell_records::head_look::told_end::AudienceRead::Admits, covered)"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "Some(access) => covers(&access.pool, birth_key)?,", "Some(_) => true,"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "if matches!(through, ReadThrough::Domain { .. }) && !covers(&settled.pool, &birth_key)? { return Ok(None); }", ""),
            ("the kept end holds a digest of the birth key and no name", "Members(BTreeSet<[u8; 32]>)", "Members(BTreeSet<TenantSelector>)"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "if matches!(&through, ReadThrough::Route(pool) if !covers(pool, &birth_key)?) { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            shell, "a claim's successor records the claiming node and the shard it claimed from, and no other successor records a claim",
            "let (at, mut body, failing) = Self::retimed_body(work, entry, attempt, ends, now, at);",
            ("let (at, mut body, failing) = Self::retimed_body(work, entry, Attempt::Wait, ends, now, at);",),
        )
        self.check_rejected_replacements(
            shell, "a claim's successor records the claiming node and the shard it claimed from, and no other successor records a claim",
            "MarkerBody { failures, failing_since, failed_at, claim, waits: Some(meant_wait(now, at)), ..entry.body.clone() };",
            ("MarkerBody { failures, failing_since, failed_at, waits: Some(meant_wait(now, at)), ..entry.body.clone() };",),
        )
        self.check_rejected_replacements(
            shell, "a claim's successor records the claiming node and the shard it claimed from, and no other successor records a claim",
            "Self::Succeeded | Self::Retry { .. } | Self::Wait => None,",
            ("Self::Succeeded | Self::Retry { .. } | Self::Wait => held,",),
        )
        self.check_rejected_replacements(
            shell, "a control replica's not-owner refusal is a re-route to the shard's next owner, and every other refusal stays a failure",
            "Ok(Answer::Refused(refusal)) if refusal.has_detail(public::NOT_OWNER) => return Ok(Disposal::NotOwner),",
            ("Ok(Answer::Refused(refusal)) if true => return Ok(Disposal::NotOwner),",),
        )

    def test_quiet_receipt_maintenance_keeps_its_invitation(self):
        for law, original, mutant in (
            ("the retry horizon comes from the file summary",
             "summary.earliest_retry_horizon).map(Timestamp)", "summary.earliest_retry_horizon).map(Timestamp).filter(|_| false)"),
            ("reached files cannot hide a later witness",
             "receipt::from_summaries(tries.files(), floor, file_horizon)", "receipt::from_summaries(tries.files(), None, file_horizon)"),
            ("the first receipt wake uses every published file without an assumed clock floor",
             "ReceiptWork::from_files(&tries, None)", "ReceiptWork::from_files(&tries, Some(Timestamp::MAX))"),
            ("unavailable named roots cannot certify an empty receipt catalog",
             "Ok(Some(super::ReceiptWork::from_files(&tries, floor)))", "Ok(None)"),
            ("quiet receipt rewriting uses the planning floor and four-file limit",
             "expired(file_horizon(file), Some(retry_floor))", "expired(file_horizon(file), None)"),
            ("the seated pass rechecks the root and tenure before settling",
             "Some((work.rewrite_pending, next))", "Some((false, next))"),
            ("the seated pass rechecks the root and tenure before settling",
             "&seat.planning, &cancellation).await;", "&seat.planning, &cancellation).await?;"),
            ("the seated pass rechecks the root and tenure before settling", "receipt_pass_step(passed, receipts)", "receipt_pass_step(Ok(false), receipts)"),
            ("the seated pass rechecks the root and tenure before settling",
             "ReceiptWitness::NotDue if !observed => NextEnd::Ahead(next.0)", "ReceiptWitness::NotDue => NextEnd::Ahead(next.0)"),
            ("the seated pass rechecks the root and tenure before settling",
             "seat.writer().apply_lineage_masks().await?;\n        seat.writer().flush().await?;", "seat.writer().flush().await?;"),
            ("future horizons rearm above the pacing floor", "Left::Until(crate::maintenance::pacing::pacing_millis(at_micros))", "Left::Until(at_micros / 1_000)"),
            ("the maintenance fire reserves before dispatch and settles its successor",
             "timers.retime_fire(&claim.work, now, again_at, Attempt::Succeeded)", "timers.settle(&claim.work, now)"),
            ("a simultaneous rearm survives successful settlement",
             "if clearing == Clearing::Settle && entry.body.claim.as_ref().is_some_and(|claim| claim.rearmed)", "if false"),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (mutant,))

    def test_an_unborn_end_is_told_to_its_own_caller_alone(self):
        self.check_rejected_replacements(
            "route-journal", "that a birth ended unborn is told only to the caller that reserved it with the same request", 'operations_step::owns_reservation(reserved.owned_by(owner), reserved.request == request) =>',
            ('operations_step::owns_reservation(true, reserved.request == request) =>', 'operations_step::owns_reservation(reserved.owned_by(owner), true) =>'),
        )

    def test_a_due_is_settled_only_by_an_outcome_that_ends_it(self):
        self.check_rejected_replacements(
            "due-report", "the fired outcome preserves the act result and clamps a requested retry to the current time",
            "FireOutcome::NotYet | FireOutcome::Deferred => (Fired::NotYet, now, String::new()),",
            ("FireOutcome::NotYet | FireOutcome::Deferred => (Fired::Done, now, String::new()),",),
        )
        self.check_rejected_replacements(
            "due-report", "a due is settled only after its act ran, was superseded or was handed over, and not where its database left the pool while the act ran",
            "Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Away, Ok(())),",
            ("Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Here, Ok(())),",),
        )

    def test_pending_decisions_precede_policy_changes(self):
        for law, original, mutant in (
            ("stalled help preserves uncertainty", "self.help_clock(cell)", "self.help_clock(other)"),
            ("probe navigation wraps after the exclusive stable name", "pools.range((Excluded(&cursor), Unbounded))", "pools.range((Included(&cursor), Unbounded))"),
            ("the fifth name reserves past four budgeted dispatches", "&batch, last_probed)", "&batch, &live_pools[0])"),
            ("blocked policy skips probing and uses only prior floors", "let birth_advance = match birth_policy {\n            None => BirthFloorAdvanceEvidence::DrainOnly,", "let birth_advance = match birth_policy { None => unreachable!(),"),
            ("a decision projects before clearing its exact generation", "self.project_clock(cell, &current.value).await?;", ""),
            ("ordinary receipt projection binds target and cell bounds", "target_policy.join(persisted).join(snapshot.value.bounds)", "target_policy"),
            ("principal projection checks the current policy and rank", "                if !leader.ranked(authority).await? {\n", "                if false {\n"),
            ("the probe requests the joined policy and rejects a narrow answer", "if witness.covers(required_probe_policy.into_inner())", "if true"),
            ("the probe requests the joined policy and rejects a narrow answer", "witness.safe_lower() > floor", "witness.safe_lower() >= floor"),
            ("probe navigation samples the lower bound with its policy", "snapshot.map(|sample| sample.lower)", "None"),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (mutant,))

    def test_unit_publication_keeps_custody_through_retries_and_ambiguous_swaps(self):
        for law, original, replacement in (
            ("the claim binds the issuing database, keyring and object before publication",
             "ring: Some(ring), object: key.clone()", "ring: None, object: key.clone()"),
            ("the claim binds the issuing database, keyring and object before publication",
             "claim = claim.ending(until);", ""),
            ("a tracked renewal records each owed claim before writing it",
             "self.claimed.lock().insert(claim.key()?, claim.object.clone());", ""),
            ("landed swaps release only recorded claims outside the ambiguous set",
             "landed.objects.difference(ambiguous)", "landed.objects.iter()"),
            ("landed swaps release only recorded claims outside the ambiguous set",
             "objects.contains(object).then(|| claim_key.clone())", "Some(claim_key.clone())"),
            ("root uploads use an announced immutable create and compare occupied bytes afresh",
             "self.inner.immutable.create(key, bytes)).await", "self.inner.immutable.publish(key, bytes)).await"),
            ("root uploads use an announced immutable create and compare occupied bytes afresh",
             "self.read_fresh(key).await? == *bytes", "true"),
            ("byte and scratch uploads use the same store and compare the attempted layout and digest on collision",
             "let digest = sha256(&bytes);\n                drop(bytes);", "let digest = [0; 32];"),
            ("byte and scratch uploads use the same store and compare the attempted layout and digest on collision",
             "UnitCreate::Occupied(layout) => self.existing_stream(sealer, layout, digest).await,",
             "UnitCreate::Occupied(layout) => self.existing_stream(sealer, layout, [0; 32]).await,"),
            ("byte and scratch uploads use the same store and compare the attempted layout and digest on collision",
             "if observed != expected {", "if false {"),
            ("the sealer checks the claim mount and publishes the keyring tag before sealing",
             "if !tag.covers(self) {", "if false {"),
            ("the sealer checks the claim mount and publishes the keyring tag before sealing",
             "tag.tag(key, sealing.keys.ring()?).await?;", ""),
        ):
            self.check_rejected_replacements("staging-disposal", law, original, (replacement,))

    def test_staging_disposal_requires_its_fence_and_checks_its_obligations(self):
        shell = "staging-disposal"
        self.check_rejected_replacements(
            shell, "provider replies must match handle and request",
            "(&self.token == token).then(|| self.request != request)",
            ("Some(self.request != request)", "(&self.token == token).then_some(false)"),
        )
        self.check_rejected_replacements(
            shell, "native cancellation and completion must open their own replies",
            ".cancel_fork(token).await?.open(token, ())", (".cancel_fork(token).await",),
        )
        self.check_rejected_replacements(
            shell, "storage closure survives attached disposition cleanup",
            "self.has_final_retirement(database).await? || self.disposal_admitted(database).await?",
            ("self.disposal_admitted(database).await?", "self.is_disposed(database).await?"),
        )
        self.check_rejected_replacements(
            shell, "retirement waits for the lost cut before reading retirement records",
            "if self.awaits_lost_cut(db).await? {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "retirement waits for the lost cut before reading retirement records",
            "self.transfer_rooted_writers(&mut family, db, &records).await?;",
            ("", "self.transfer_rooted_writers(&mut family, db, &[]).await?;"),
        )
        self.check_rejected_replacements(
            shell, "history collection waits for pending retirements and a fork edge to clear",
            "can_review_history(retirements_pending, meta.fork_edge().is_some())",
            ("can_review_history(retirements_pending, false)", "can_review_history(0, meta.fork_edge().is_some())"),
        )
        self.check_rejected_replacements(
            shell, "history collection waits for pending retirements and a fork edge to clear",
            "self.record_history(pass, required, archive_bound.0).await", ("self.record_history(pass, required, 0).await",),
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "if upload::recheck_after_cancel(&result)", ("if false",)
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "if upload::committed_first(&result)", ("if result.is_ok()",),
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "settled_by_head(by_head(&digest, Some(length), meta.sha256.as_ref(), meta.size), false)",
            ("settled_by_head(by_head(&digest, None, meta.sha256.as_ref(), meta.size), false)",),
        )
        self.check_rejected_replacements(
            shell, "S3 fork allocation writes only the marker and transfer checks it before replacing it",
            'store.put_if_none_match(stage.as_str(), Bytes::from_static(b"F"))',
            ('store.put_if_none_match(stage.as_str(), Bytes::from_static(b"R"))',),
        )
        self.check_rejected_replacements(
            shell, "S3 fork allocation writes only the marker and transfer checks it before replacing it",
            "if !provider_w47_step::fork_allocated(&body) {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "S3 cancellation aborts the upload derived from its own fork token",
            "let abort = self.abort(&self.fork_upload(token)?).await?;",
            ("return Ok(token.reply((), ForkCancellation::Fenced));",),
        )
        self.check_rejected_replacements(
            shell, "a transfer receipt binds the handle and exact bytes after terminal evidence",
            "&self.token == token, &self.key == key, &digest, size,",
            ("true, &self.key == key, &digest, size,", "&self.token == token, true, &digest, size,",
             "&self.token == token, &self.key == key, &self.published.digest, size,",
             "&self.token == token, &self.key == key, &digest, self.published.size,"),
        )
        self.check_rejected_replacements(
            shell, "an abandoned birth counts as retired only by its create-only record or its fenced slot",
            "BirthSlot::Free => Err(seal_unsettled(db)),",
            ("BirthSlot::Free => Ok(AbandonedUnborn::Retired),",),
        )
        self.check_rejected_replacements(
            shell, "an abandoned birth counts as retired only by its create-only record or its fenced slot",
            "BirthSlot::Held | BirthSlot::Dropped => Ok(AbandonedUnborn::Occupied),",
            ("BirthSlot::Held | BirthSlot::Dropped => Ok(AbandonedUnborn::Retired),",),
        )
        self.check_rejected_replacements(
            shell, "disposal records retirement before writing the tombstone",
            "reclamation.record_disposal(plan.database, log_end, plan.include_root_objects).await?;",
            ("",),
        )

    def test_resume_rejects_stale_grants(self):
        self.check_rejected_replacements(
            "standing", "Resume cannot complete using a held seat that the record does not name at its writer epoch",
            ".map(|serving| serving.holds(held.writer_epoch()))", (".map(|_| true)",),
        )

    def test_point_directory_calls_pass_decoded_database_identities(self):
        shell = "route-journal"
        self.check_rejected_replacements(
            shell, 'the route directory call passes the decoded database identity',
            'crate::protocol::decode::cell::DecodedRoute::try_from(request)?',
            ('crate::protocol::decode::cell::DecodedRoute { database: rtdb_storage_encoding::coord::DatabaseId(<[u8; 16]>::try_from(request.database_id.as_ref()).unwrap()) }',),
        )
        self.check_rejected_replacements(
            shell, "confirm scopes uses decoded identities and preserves batch order",
            ".buffered(32)\n        .collect::<Vec<Result<_, Status>>>()",
            (".buffer_unordered(32)\n        .collect::<Vec<Result<_, Status>>>()",),
        )

    def test_a_due_report_never_falls_below_what_the_head_owes(self):
        shell = "due-report"
        stage = "    Cover,\n    /// Report of what stands at log position `lsn`.\n    Sealed(Lsn),\n"
        join = "equal covers join toward firing: the entry that fires first stays"
        derive = "a moved database owes nothing, a dropped one only disposal, and only a parked one a row-expiry wake"
        for law, original, replacement in (
            ("a report position orders by writer epoch, then by revision of the standing, then a cover below every sealed report",
             stage, "    /// Report of what stands at log position `lsn`.\n    Sealed(Lsn),\n    Cover,\n"),
            ("a report position orders by writer epoch, then by revision of the standing, then a cover below every sealed report",
             "due_step::report_rank(self.writer_epoch, self.head_version)", "due_step::report_rank(self.head_version, self.writer_epoch)"),
            ("a serving writer reports at revision zero of its epoch, and what its park will owe ranks right above it",
             "Self::cover(writer_epoch, 1)", "Self::cover(writer_epoch, 0)"),
            ("the exact reporting port accepts a typed physical LSN",
             "pub const fn sealed(writer_epoch: u64, head_version: u64, lsn: Lsn) -> Self",
             "pub const fn sealed(writer_epoch: u64, head_version: u64, lsn: u64) -> Self"),
            ("the serving report uses the seated writer epoch and folded physical head",
             "let through = Lsn(state.head.0);", "let through = Lsn(state.stream.version(state.head)?.0);"),
            ("the serving report uses the seated writer epoch and folded physical head",
             "ReportPosition::of_writer(writer_epoch, through)", "ReportPosition::sealed(writer_epoch, 1, through)"),
            ("the park cover uses the serving epoch before the seat parks",
             "ReportPosition::before_park(writer_epoch.epoch.0)", "ReportPosition::before_park(writer_epoch.epoch.0.saturating_add(1))"),
            ("the park cover uses the serving epoch before the seat parks",
             "reporter.report(self.database.options.database, position, &due).await?;", ""),
            (join, "if fires_no_later(self.due_at(), other.due_at()) { self } else { other }",
             "if fires_no_later(self.due_at(), other.due_at()) { other } else { self }"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "let merged = current_set.join(&normalized);", "let merged = normalized.clone();"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "ReportStep::Keep => ReportApplied::Ignored,",
             "ReportStep::Keep => ReportApplied::Updated { position: incoming_pos, set: normalized, superseded: Vec::new() },"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "report_step::joined_update(current_pos, merged, unchanged)", "report_step::joined_update(incoming_pos, merged, unchanged)"),
            (derive, "derive_step::kept(owes.row_expiry, ", "derive_step::kept(owes.upkeep, "),
            (derive, "derive_step::owes(disposition)", "derive_step::owes(Disposition::Serving)"),
            ("a seal plan joins the standing set with the exact one and reports the cover at the planned successor version",
             "let joined = standing.join(&exact);", "let joined = exact.clone();"),
            ("a seal plan joins the standing set with the exact one and reports the cover at the planned successor version",
             "ReportPosition::cover(writer_epoch, self.successor_version)", "ReportPosition::cover(writer_epoch, 0)"),
            ("a seal plan reports its cover before the seal and its exact set after it", "if !plan.seal.ends() { verbs::require_live(db, &before.standing)?; }", ""),
            ("only a drop, an end and a declared loss write the dues of an ended database",
             "Self::End { .. } | Self::Drop { .. } |", "Self::End { .. } | Self::Suspend { .. } | Self::Drop { .. } |"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "            self.due_reporter.report(db.0, plan.cover_position(before.writer_epoch), cover).await?;\n", "            let _ = cover;\n"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "self.report_position(tenancy, effects.release, *writer_epoch, *version, Lsn(*lsn))",
             "self.report_position(tenancy, effects.release, *writer_epoch, plan.successor_version, Lsn(*lsn))"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "report_step::writer_reports(released, held, writer_epoch)",
             "report_step::writer_reports(released, Some(writer_epoch), writer_epoch)"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "ReportPosition::of_writer(writer_epoch, lsn)", "ReportPosition::sealed(writer_epoch, version, lsn)"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "let finished: AfterApply<()> = async {", "let finished: Result<()> = async {"),
            ("a report arms its invitations before the record CAS",
             "for due in crate::dues::due::due_commit(&set) {", "for due in Vec::<crate::dues::due::Due>::new() {"),
            ("a report arms its invitations before the record CAS",
             "DuePurpose::AfterErase(after) => arm_after_erase(registers, cell, pool, db, after, db, armed_by).await?,", ""),
            ("a report arms its invitations before the record CAS",
             "DuePurpose::ScopeJob { due, at_micros } => arm_scope_job(registers, cell, pool, db, due, *at_micros, db, armed_by).await?,", ""),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "        if !timers.current(work).await? {\n            return Ok(());\n        }\n        let ceiling", "        let ceiling"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             'next_renew = sent.tick().saturating_add(ceiling / 4);', 'next_renew = sent.tick().saturating_add(ceiling * 2);'),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "timers.retime(&held, now, now.saturating_add(millis(ceiling)), Attempt::Renew).await", "timers.retime(&held, now, now.saturating_add(millis(ceiling)), Attempt::Wait).await"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "held = renewed.work;", "drop(renewed);"),
            ("a renewal keeps the item's failure count and its claim",
             "Self::Renew => held,", "Self::Renew => None,"),
            ("a renewal keeps the item's failure count and its claim",
             "Self::Claim { .. } | Self::Wait | Self::Renew => Tried::Undecided,", "Self::Claim { .. } | Self::Wait => Tried::Undecided,\n            Self::Renew => Tried::Succeeded,"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "self.fire_marker(&work.marker, &claim.work.marker)", "self.fire_marker(&work.marker, &work.marker)"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "Attempt::Claim { by: &self.node }).await? else {", "Attempt::Claim { by: &self.node }).await.ok().flatten().or(Some(Default::default())) else {"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "Attempt::Claim { by: &self.node })", "Attempt::Claim { by: &NodeId::new(\"elsewhere\") })"),
            ("a directory read answers only the shards that the node ranks first for",
             ".filter(|(shard, _)| runner.takes(&shard.rank_key(&runner.pool), now))", ".filter(|(shard, _)| !shard.as_str().is_empty())"),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             "let ranks = self.ranks_first(now);", "let ranks = true;"),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             "shard, self.cursor.clone(), scan, self.announcement_after)", "shard, None, scan, self.announcement_after)"),
            ("dispatch preserves the pending page and requests a fresh pass after removal",
             "Self { phase: Phase::Waiting, rescan: self.rescan || self.open, ..self }.settling(empty)",
             "Self { phase: Phase::Waiting, open: false, ..self }.settling(empty)"),
            ("dispatch preserves the pending page and requests a fresh pass after removal",
             "self.relisting().settling(empty)", "self.settling(empty)"),
            ("only a complete unchanged scan may discard missing nominations",
             "if prune {", "if true {"),
            ("a listing that something changed under prunes nothing",
             "let rescan = self.rescan || rescan;", ""),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             "changed.map(|ranges| family.revisions(&ranges)).ok()", "changed.map(|_| *seen).ok()"),
            ("a tenure lists its shard first, lists it again once its range changed, and ends where it no longer ranks first",
             "let told = if own {", "let told = if false {"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "index.value.get(&item).filter(|entry| entry.generation == work.generation) else {\n                return Ok(None);\n            };\n            let (at, mut body, failing) = Self::retimed_body", "index.value.get(&item) else {\n                return Ok(None);\n            };\n            let (at, mut body, failing) = Self::retimed_body"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "if !self.announce(&successor).await? { return Ok(None); }", "let _ = &successor;"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "            self.notices.emit(successor.clone(), true);\n            self.remove_invitation(work).await?;\n", "            self.notices.emit(successor.clone(), true);\n"),
            ("an attempt to bear a database clears only the unbound timer of its own arm",
             "let unbound = marker.kind == DueKind::Unbound;", "let unbound = false;"),
            ("an attempt to bear a database clears only the unbound timer of its own arm",
             "later_expiry(entry.body.name.clone(), body.name.as_deref())", "entry.body.name.clone()"),
            ("an attempt to bear a database clears only the unbound timer of its own arm",
             "self.clear_exactly(&armed.marker, armed.generation, Clearing::Clear).await", "self.clear(&armed.marker).await"),
            ("only a plain arm may match by deadline or retimed debt",
             "by_name || (plain && same_deadline) || (plain && for_now && retimed)",
             "by_name || same_deadline || (for_now && retimed)"),
            ("only collect and maintenance pay all owed timers",
             "Self::Collect | Self::Maintenance => true,", "Self::Collect | Self::Maintenance | Self::RowExpiry => true,"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "DueKind::RowExpiry);", "DueKind::Maintenance);"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "signals_owed_work(marker.at, body.waits.is_some(), marker.kind.pays_all_owed()), armed.id != armed.subject(),",
             "marker.at == 0 && marker.kind.pays_all_owed(), armed.id != armed.subject(),"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "let owes_now = signals_owed_work(marker.at, body.waits.is_some(), marker.kind.pays_all_owed());",
             "let owes_now = marker.at == 0 && marker.kind.pays_all_owed();"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "untokened, entry.body.deadline == body.deadline,", "untokened, false,"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "armed.kind == marker.kind && answers(", "armed == marker && answers("),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "named && armed.id == marker.id", "named"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "if let Some(entry) = index.get(item) {", "if let Some(entry) = None::<&IndexedMarker> {"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "claim.rearmed = true;", "claim.rearmed = false;"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "            self.retime(work, now, now, Attempt::Succeeded).await?;\n", "            let _ = now;\n"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "if clearing == Clearing::Settle && entry.body.claim", "if false && entry.body.claim"),
            ("the due runner rejects zero backoff or escalation durations",
             "if escalation_ceiling.is_zero() || initial_backoff.is_zero()", "if initial_backoff.is_zero()"),
            ("the due runner rejects zero backoff or escalation durations",
             "if escalation_ceiling.is_zero() || initial_backoff.is_zero()", "if escalation_ceiling.is_zero()"),
            ("a failing item escalates at the required non-zero ceiling",
             "None => self.config.escalation_ceiling,", "None => self.config.initial_backoff,"),
            ("rank changes revoke the indexed worker until join",
             "revoked.push(shard.clone());", "drop(shard);"),
            ("rank changes revoke the indexed worker until join",
             "hints.remove(&shard);", "drop(shard);"),
            ("a revocation stops the worker of its shard",
             "{ stop.cancel(); }", "{ drop(stop); }"),
            ("the scanner returns its exact standby across grants",
             "(shard, rotation, standby, lease)", "(shard, rotation, None, lease)"),
            ("parked children keep a node charge through join and shutdown",
             "self.parked.take(shard),", "None,"),
            ("parked children keep a node charge through join and shutdown",
             "while parks || !self.children.lock().is_empty()", "while parks"),
            ("pressure leaves a finite sweep that reads, merges and splits nothing",
             "Self { phase: Phase::Waiting, sweeping: true, repair_first: true, ..self }",
             "Self { phase: Phase::Waiting, sweeping: self.scanned, repair_first: true, ..self }"),
            ("every director pays node capacity before spawning",
             "capacity: Arc::new(Semaphore::new(NODE_LIMIT)),", "capacity: Arc::new(Semaphore::new(0)),"),
            ("every director pays node capacity before spawning",
             "self.runner.observe_delivery(&self.runner.budget.capacity);", ""),
            ("saturated workers yield after a finite sweep",
             "self.budget.saturation.notify_waiters();", "self.budget.saturation.notify_one();"),
            ("saturated workers yield after a finite sweep",
             "while !initially_full && !full()", "while !full()"),
            ("one standby keeps the existing fire and drains on rank loss",
             "self.observe_delivery(&self.budget.promotions);", ""),
            ("pending survivors precede new prefixes",
             "queue.push_back((shard.clone(), *split));", "queue.push_front((shard.clone(), *split));"),
            ("pending survivors precede new prefixes",
             "queue.push_back((shard, split));", "drop(shard);"),
            ("pressure leaves a finite sweep that reads, merges and splits nothing",
             "!ranks || (self.sweeping && !taken)", "!ranks"),
            ("one standby keeps the existing fire and drains on rank loss",
             "promotion_within(self.standby)", "promotion_within(&mut None)"),
            ("one standby keeps the existing fire and drains on rank loss",
             "            () = self.monotonic.sleep(self.config.escalation_ceiling) => None,\n", ""),
            ("aborting a subscription reaps only its last receiver",
             "drop(self.receiver.take());", ""),
            ("a tenure asks whether it still ranks first before every fire of a batch, and ends when it does not",
             "let director = Arc::clone(self.director);", "let director = Arc::new(());"),
            ("a shard is free again only after the join of its worker",
             "match worker.join_next().await {", "match std::future::pending().await {"),
            ("one standby keeps the existing fire and drains on rank loss",
             "let _charge = held;", "drop(held);"),
            ("saturation defers only unstarted maintenance",
             "return Ok(FireOutcome::NotYet) };\n                return self.executor.maintain(db()?, &MaintenanceWork::Pass).await;",
             "return Ok(FireOutcome::Done) };\n                return self.executor.maintain(db()?, &MaintenanceWork::Pass).await;"),
            ("saturation defers only unstarted maintenance",
             "            permit = permit(&self.wake_permits) => Some(permit),\n            () = self.monotonic.sleep(self.config.escalation_ceiling) => None,",
             "            permit = permit(&self.wake_permits) => Some(permit),"),
            ("a missing head still counts what the log owes",
             "collected.pending += usize::from(row.is_owed());", ""),
            ("a missing head still counts what the log owes",
             "self.collect_after_head(db, false, None).await?", "self.collect_after_head(db, true, None).await?"),
            ("a missing head still counts what the log owes",
             "log_retirement(db).await?", "log_retirement(Uuid::nil()).await?"),
            ("idle collection counts what the log still owes",
             "        collected.pending += pending_keys;\n", ""),
            ("idle collection counts what the log still owes",
             "usize::from(self.retire_parked_log(seen.database).await?)", "0"),
            ("idle collection counts what the log still owes",
             "pending: pending_keys + 1", "pending: 1"),
            ("idle collection counts what the log still owes",
             "self.certify_collected(seen, lost, pending_keys, &mut collected)", "self.certify_collected(seen, lost, 0, &mut collected)"),
            ("a follow-up for pending collection leaves the work outstanding",
             "self.collect_follow_up(db, mover.as_ref()).await?;", "return Ok(Default::default());"),
            ("a follow-up for pending collection leaves the work outstanding",
             "collection_step::after_collection(collected.pending, revisit, now)",
             "collection_step::after_collection(0, revisit, now)"),
            ("outstanding collection is never told as done",
             "if needs_collection(pending) { return FireOutcome::NotYet; }", "if needs_collection(pending) { return FireOutcome::Done; }"),
            ("outstanding collection is never told as done",
             "    pending > 0\n", "    pending > 1\n"),
            ("outstanding collection is never told as done",
             "Some(at) if at <= now => FireOutcome::NotYet,", "Some(at) if at < now => FireOutcome::NotYet,"),
            ("a tenure asks whether it still ranks first before every fire of a batch, and ends when it does not",
             "self.batch.front().map(|_| self.ranks_first(self.now()))", "self.batch.front().map(|_| true)"),
            ("an outranked batch ends the tenure",
             "(Phase::Batch, TenureNews::Outranked) => Self { phase: Phase::Ended, ..self },",
             "(Phase::Batch, TenureNews::Outranked) => Self { phase: Phase::Waiting, ..self },"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime_fire(&claim.work, now, again_at, Attempt::Succeeded).await?;", "timers.retime_fire(&claim.work, now, now, Attempt::Retry { now }).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime_fire(&claim.work, now, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;", "timers.retime_fire(&claim.work, now, now.saturating_add(millis(ceiling)), Attempt::Retry { now }).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime_fire(&claim.work, now, now.saturating_add(millis(BUCKET_REVIEW_EVERY)), Attempt::Wait).await?;", "timers.retime_fire(&claim.work, now, now.saturating_add(millis(BUCKET_REVIEW_EVERY)), Attempt::Retry { now }).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "Disposal::NotOwner => FireOutcome::Rerouted,", "Disposal::NotOwner => FireOutcome::Failed { error: String::new() },"),
            ("a pass that a damaged relative stops arms the collection of that relative",
             "if damaged && let Err(error) = self.arm_damaged(asker, db).await {", "if false && let Err(error) = self.arm_damaged(asker, db).await {"),
            ("a waiting attempt keeps the item's failure count and records no claim",
             "Self::Claim { .. } | Self::Wait | Self::Renew => Tried::Undecided,", "Self::Claim { .. } | Self::Renew => Tried::Undecided,\n            Self::Wait => Tried::Succeeded,"),
            ("a due that fails for an hour since its first failure counts as overdue where its kind tells an operator",
             "told.tells(before, failing)", "attempts >= 60"),
            ("a due that fails for an hour since its first failure counts as overdue where its kind tells an operator",
             "FireOutcome::NotHandedOver { .. } => Some(crate::dues::due_kind::Told::not_handed_over()),", ""),
            ("an unbound database that cannot end tells an operator after a day and then once a week",
             "Self::Unbound => Some(Told { after: DAY, every: Some(WEEK) }),", "Self::Unbound => None,"),
            ("an unbound database that cannot end tells an operator after a day and then once a week",
             "before < self.after || ", ""),
            ("a due that fails for an hour since its first failure counts as overdue where its kind tells an operator",
             "retried.failures, overdue);", "retried.failures, false);"),
            ("reclaim due derivation invokes rtdb_reclaim::due_items directly for Erase, Collect and Dispose",
             "for item in rtdb_reclaim::due_items(evidence) {", "for item in Vec::<rtdb_reclaim::DueItem>::new() {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "the due runner never relists the pool's due reports",
            "        let mut interrupts = Interrupts { stop, pressure: self.pressure(*extra_intervals).boxed() };\n",
            ("        let mut interrupts = Interrupts { stop, pressure: self.pressure(*extra_intervals).boxed() };\n        let _ = self.records().store().list_all(\"due-report\");\n",
             "        let mut interrupts = Interrupts { stop, pressure: self.pressure(*extra_intervals).boxed() };\n        let _ = ControlFamily::DueReport.prefix(self.pool.as_str(), &[]);\n"))
        fire_work = "pub(crate) async fn fire_work(&self, work: &DueWork, split: bool) -> Result<()> {"
        self.check_forbidden_replacements(
            shell, "the due runner never relists the pool's due reports", fire_work,
            (fire_work + '\n        let _ = self.records().store().list_all("due-report");',
             fire_work + "\n        let _ = ControlFamily::DueReport.prefix(self.pool.as_str(), &[]);"),
        )

    def test_due_tenure_cannot_relist_pool_reports(self):
        self.check_forbidden_replacements(
            "due-report", "the due runner never relists the pool's due reports",
            "let subscription = self.registers.timer_notices().subscribe(&self.pool, &shard);",
            ("let _ = crate::records::ControlFamily::DueReport.prefix(self.pool.as_str(), &[]);\n"
             "        let subscription = self.registers.timer_notices().subscribe(&self.pool, &shard);",),
        )

    def test_served_log_authority_uses_the_settled_node(self):
        for law, original, mutant in (
            ("the pool exit answers from the final exchange row",
             "settled_for_node(settled.map(|row| row.value.node == *node))", "settled.is_some()"),
            ("the pool exit answers from the final exchange row",
             "Exit::Won | Exit::TooSoon => Ruling::Keep,",
             "Exit::Won | Exit::TooSoon => Ruling::Write(ServedExit { node: node.clone(), at_millis: now }),"),
            ("operator release requires a statement naming the requested node at its exact key",
             "settled_for_node(row.map(|row| row.value.node == *node))", "row.is_some()"),
        ):
            self.check_rejected_replacements("membership", law, original, (mutant,))

    def test_membership_displaces_only_on_conflict_and_answers_unknown_when_stale(self):
        shell = "membership"
        writer = "pub fn lookup_by_writer_key<N, M: Clone>(\n    snapshot: Option<SnapshotView<'_, N, M>>,\n    writer_key: [u8; 32],\n    now_millis: i64,\n) -> LookupStatus<M> {\n    let snap = match snapshot {\n        Some(s) => {\n            if !is_snapshot_fresh(s.refresh_by_millis, now_millis) {\n                return LookupStatus::Unknown;"
        node = "pub fn lookup_by_node<N: PartialEq, M: Clone>(\n    snapshot: Option<SnapshotView<'_, N, M>>,\n    node: &N,\n    now_millis: i64,\n) -> LookupStatus<M> {\n    let snap = match snapshot {\n        Some(s) => {\n            if !is_snapshot_fresh(s.refresh_by_millis, now_millis) {\n                return LookupStatus::Unknown;"
        for law, original, replacement in (
            ("a displaced agent plans no renewal write and active writes expect their own tag",
             "RenewState::Displaced => None,", "RenewState::Displaced => Some((None, None)),"),
            ("a displaced agent returns before it writes, and a write expects its own last observed tag",
             "reg.cas(last_tag.as_ref(), &record, now)", "reg.cas(None, &record, now)"),
            ("a conflict against this process's own record adopts its tag instead of displacing (shell)",
             "if self.owns(&existing.value) => {\n                    match reg.cas(Some(&existing.tag), &record, now).await {",
             "if existing.value.node == self.node => {\n                    match reg.cas(Some(&existing.tag), &record, now).await {"),
            ("an own record is this node and instance without a statement that it ended (shell)",
             "record.instance == self.instance, record.evidence.is_some()", "true, record.evidence.is_some()"),
            ("an own record is this node and instance without a statement that it ended (shell)",
             "record.instance == self.instance, record.evidence.is_some()", "record.instance == self.instance, false"),
            ("a conflict against this process's own record adopts its tag instead of displacing (shell)",
             "match reg.cas(Some(&existing.tag), &record, now).await {",
             "match reg.cas(None, &record, now).await {"),
            ("a conflict against this process's own record adopts its tag instead of displacing",
             "} else {\n                RenewState::Active { tag, expires_at_millis }\n            }",
             "} else {\n                RenewState::Displaced\n            }"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent",
             "RenewWriteOutcome::ConflictForeignPresent => RenewState::Displaced,",
             "RenewWriteOutcome::ConflictForeignPresent => current.clone(),"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent",
             "RenewState::Lapsed { since_millis, last_tag: None }",
             "RenewState::Displaced"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent (shell)",
             "match reg.cas(None, &record, rejoin_now).await {",
             "match reg.cas(last_tag.as_ref(), &record, rejoin_now).await {"),
            ("a failed write lapses only an expired advertisement and never displaces",
             "_ if matches!(prior_expiry, Some(e) if now_millis >= e) => {", "_ if prior_expiry.is_some() => {"),
            ("both the TTL and the displaced park deadline are non-zero",
             "if ttl.is_zero() || displaced_park_deadline.is_zero() {", "if ttl.is_zero() {"),
            ("the standing revision and writer key identify the exact absence",
             "version: standing.revision(), epoch: seat.epoch()", "version: 0, epoch: seat.epoch()"),
            ("the standing revision and writer key identify the exact absence",
             "absence_step::covers(self.subject.version, version, self.subject.writer == writer)",
             "absence_step::covers(self.subject.version, self.subject.version, true)"),
            ("a displaced agent drains under its park deadline and exits",
             "_ = rtdb_net::timeout(\n                        self.monotonic.as_ref(),\n                        self.config.displaced_park_deadline,\n                        self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline),\n                    ) => {}",
             "_ = self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline) => {}"),
            ("a displaced agent drains under its park deadline and exits",
             "return Err(displaced());\n            }\n            tokio::select! {", "continue;\n            }\n            tokio::select! {"),
            ("a displaced agent drains under its park deadline and exits",
             "let budget = self.config.ttl.min(Duration::from_secs(2));", "let budget = self.config.ttl;"),
            ("a later terminal page cannot erase earlier omissions",
             "witness_step::completes_listing(exhaustive, coverage.missing_names)",
             "witness_step::completes_listing(exhaustive, page.missing_names)"),
            ("a repeated common prefix leaves membership coverage unknown",
             "coverage.missing_names |= !observed_prefixes.insert(prefix);", "observed_prefixes.insert(prefix);"),
            ("a census accounts for unreadable advertisements and refuses a complete count after interrupted listing",
             "let unresolved = coverage.unreadable_nodes;", "let unresolved = std::collections::BTreeSet::new();"),
            ("a census accounts for unreadable advertisements and refuses a complete count after interrupted listing",
             "Ok(MemberCensus { members, unresolved, coverage })", "Ok(MemberCensus { members, unresolved: Default::default(), coverage })"),
            ("a writer is absent only with complete settled coverage",
             "proves_absence(self.exhaustive, ", "proves_absence(true, "),
            ("a completed list settles the exact key of each unlisted retained advertisement",
             "if listing_finished && let Some(known) = known.take() {",
             "if listing_finished && !coverage.exhaustive && let Some(known) = known.take() {"),
            ("a lookup stops at its deadline before starting reads and again before consuming a result",
             "loop {\n            if lookup && until.is_over() {",
             "loop {\n            if until.is_over() && false {"),
            ("a register read is over from its tick on, on the clock that it was handed",
             "self.clock.now() >= self.deadline", "self.clock.now() > self.deadline"),
            ("a malformed listed key cannot contribute exhaustive coverage",
             "self.member_key(pool, &node).is_ok_and(|canonical| canonical == key)",
             "true"),
            ("a finished scan returns every unresolved key in its coverage",
             "coverage.unreadable_nodes = outstanding;", ""),
            ("a tagged miss settles only when the provider certifies absence",
             "value = self.read_member_settled(pool, &node) => value,",
             "value = self.read_member_settled(pool, &node) => value.or(Ok(SettledMember::CertifiedMiss)),"),
            ("a tagged miss settles only when the provider certifies absence",
             "Ok(_) if until.is_over() => Err(expired()),", ""),
            ("a listed member remains outstanding until its exact read settles",
             "outstanding.extend(nodes.iter().cloned());", ""),
            ("a census accounts for unreadable advertisements and refuses a complete count after interrupted listing",
             "(listing_error.is_none() && coverage.exhaustive).then_some(coverage.unreadable_names)",
             "Some(0)"),
            ("control registration admits an absent tag over an expired lease",
             "seating(seat, expected.is_some(), now)", "seating(seat, true, now)"),
            ("control registration admits an absent tag over an expired lease",
             "retain(|_, lease| stays(lease.expires_at_millis, now))", "retain(|_, lease| lease.expires_at_millis >= now)"),
            ("control roster decoding refuses repeated nodes",
             "if members.insert(node, lease).is_some() {", "if members.insert(node, lease).is_none() {"),
            ("a control conflict observes expiry after reading the roster",
             "let lease = current.value.0.get(self.node)?;\n            stays(lease.expires_at_millis, now).then(|| Tagged",
             "let lease = current.value.0.get(self.node)?;\n            true.then(|| Tagged"),
            ("a snapshot replaces the held one only at an equal or higher version",
             "Some(cur) => incoming_version >= cur,", "Some(_) => true,"),
            ("pool snapshot install delegates monotonicity to should_install_snapshot",
             "if should_install_snapshot(held, next.version) {",
             "if true {"),
            ("a publication is fresh strictly before its refresh deadline",
             "now_millis < refresh_by_millis", "now_millis <= refresh_by_millis"),
            ("the linked freshness predicate excludes refresh equality",
             "now < refresh_by", "now <= refresh_by"),
            ("the memory envelope requires a fresh complete publication",
             "if !view.is_fresh(now) || !view.coverage().is_complete() {",
             "if !view.coverage().is_complete() {"),
            ("a writer-key lookup is unknown without a fresh snapshot and live only for an unexpired match",
             writer, writer.replace("LookupStatus::Unknown", "LookupStatus::Absent")),
            ("a node lookup is unknown without a fresh snapshot and live only for an unexpired match",
             node, node.replace("LookupStatus::Unknown", "LookupStatus::Absent")),
            ("a node lookup is unknown without a fresh snapshot and live only for an unexpired match",
             "member.node == *node && member.expires_at_millis > now_millis", "member.node == *node"),
            ("pool lookups delegate writer-key and node queries to snapshot_step",
             "match lookup_by_node(Some(view), &node.as_str(), now_millis)",
             "match LookupStatus::<&MemberRecord>::Absent"),
            ("pool lookups delegate writer-key and node queries to snapshot_step",
             "match lookup_by_writer_key(Some(view), writer_key, now_millis)",
             "match LookupStatus::<&MemberRecord>::Absent"),
            ("pool projections consume the published refresh deadline",
             "is_snapshot_fresh(self.refresh_by(), now)",
             "is_snapshot_fresh(Millis::MAX, now)"),
            ("a refresher that loses the race for a log version publishes nothing",
             "if records.append_membership_delta(pool, &delta).await?.applied().is_none() { return Ok(()); }",
             "records.append_membership_delta(pool, &delta).await?;"),
            ("a refresher folds every log entry past its view before it diffs the member records",
             "while let Some(delta) = records.read_membership_delta(pool, log.through() + 1).await? {",
             "if let Some(delta) = records.read_membership_delta(pool, log.through() + 1).await? {"),
            ("a refresher folds every log entry past its view before it diffs the member records",
             "adverts.changes_to(&members, &census.unresolved)", "adverts.changes_to(&members, &Default::default())"),
            ("a census withdraws only an absent and resolved advertisement",
             "!present.contains(&advert.node) && !unresolved.contains(&advert.node)", "!present.contains(&advert.node)"),
            ("a direct absence leaves an in-progress summary read available",
             "let ((), direct) = futures::join!(authority, direct);", "let direct = direct.await;"),
            ("live demand evidence can settle before the shared authority read",
             "candidate.record.expires_at_millis))\n                    .collect();\n                if !peers.is_empty() && !budget.expired() { return DispatchResolution::Live(peers); }",
             "candidate.record.expires_at_millis))\n                    .collect();\n                if settlement.is_some() && !peers.is_empty() && !budget.expired() { return DispatchResolution::Live(peers); }"),
            ("late dispatch callers may replace an expired probe under their own deadline",
             "for _ in 0..2 {\n            if budget.expired() { break; }", "for _ in 0..1 {\n            if budget.expired() { break; }"),
            ("the Control act shares the resolution budget with the dial and retry delay",
             "self.request_target(&target, request, budget).await", "self.request_target(&target, request, &fresh).await"),
            ("the Control act shares the resolution budget with the dial and retry delay",
             "Some(wait) => budget.retry_after(wait).await,", "Some(wait) => true,"),
            ("a changed dispatch address retains the caller budget and follows only a failed dial before exchange",
             "error.prior_use_unknown(),\n            ) => {", "false,\n            ) => {"),
            ("a retry sleeps only within its remaining caller budget",
             ": Duration) -> bool {\n        let now = self.clock.now();\n        if now >= self.deadline { return false; }\n        self.clock.sleep_until(now + delay.min(self.deadline - now)).await;", ": Duration) -> bool {\n        let now = self.clock.now();\n        if now >= self.deadline { return false; }\n        self.clock.sleep( delay).await;"),
            ('retirement checks its operator permit for the pool and rechecks it right before dispatch',
             'control_step::retire_permit_admitted(target_ok, permit.writes())', 'control_step::retire_permit_admitted(true, permit.writes())'),
            ('retirement checks its operator permit for the pool and rechecks it right before dispatch',
             'self.advance_operator(permit).await?;\n        self.desk.retire_pool(', 'unchecked'),
            ("the summary is replaced only by CAS on the observed tag, and a lost CAS publishes nothing",
             "records.put_membership_summary(pool, current.map(|view| &view.tag), &summary)",
             "records.put_membership_summary(pool, None, &summary)"),
            ("compaction retires the log only after the summary naming its floor is published",
             "        if compacts {\n            records.retire_membership(pool, log_floor, log_floor).await?;\n        }",
             "        if compacts {\n            records.retire_membership(pool, through, through).await?;\n        }"),
            ("compaction raises the log floor to the previous checkpoint",
             "log_floor = checkpoint;\n            checkpoint = through;", "checkpoint = through;\n            log_floor = checkpoint;"),
            ("a reader catches up from the log only at or above the summary's log floor",
             "(summary.log_floor..=summary.through).contains(&view.through())", "view.through() <= summary.through"),
            ("a view's log takes only the entry after its log version",
             "if delta.version != self.through() + 1 {", "if delta.version <= self.through() {"),
            ("a view serves log entries only above its retained floor",
             "if after < self.floor || after > self.through() { return None; }", "if after > self.through() { return None; }"),
            ("a view replaces another only at a higher summary version",
             "if current.as_ref().is_some_and(|view| summary.value.version <= view.version) { return Ok(()); }", ""),
            ("a membership log entry is created once, never overwritten",
             "self.membership_log().create(&key, delta).await", "self.membership_log().cas(&key, None, delta).await"),
            ("retirement deletes log entries at or below the floor and checkpoints below it",
             "roster_step::retire_checkpoint(version_of(key, 1), checkpoint_floor)",
             "roster_step::retire_delta(version_of(key, 1), checkpoint_floor)"),
            ("retirement deletes log entries at or below the floor and checkpoints below it",
             "roster_step::retire_delta(version_of(key, 0), log_floor)",
             "roster_step::retire_delta(version_of(key, 0), checkpoint_floor)"),
            ("gossip ships log entries after the follower's version, never a whole membership",
             "held.and_then(|held| view.log.since(held.through))", "held.and_then(|_| view.log.since(view.log.floor))"),
            ("a follower refuses a peer summary no newer than its own",
             "current.is_some_and(|view| summary.version <= view.version)", "current.is_some_and(|view| summary.version < view.version)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_failed_act_is_told_by_the_writes_that_it_sent(self):
        shell = "lifecycle-receipts"
        for law, original, replacement in (
            ("what a failed act tells comes from the writes that it sent",
             "let act = async { told(unless_left(act, left).await) };", "let act = unless_left(act, left);"),
            ("an act with a write that can stand is told as open",
             "if left_open(STANDING.with(Cell::get)) { ended.map_err(Anomaly::with_prior_use_unknown) } else { ended }", "ended"),
            ("a write of the order counts before it is sent",
             "    may_stand();\n    let answer = write.await;", "    let answer = write.await;\n    may_stand();"),
            ("a write of the order counts before it is sent",
             "after_reply(standing.get(), definite)", "after_reply(1, definite)"),
            ("a write of the order counts before it is sent",
             "let definite = unwrote(&answer);", "let definite = true;"),
            ("the order counts sends and isolates work done for other orders",
             "STANDING.scope(Cell::new(0), work).await", "work.await"),
            ("the order counts sends and isolates work done for other orders",
             "standing.set(sent(standing.get()))", "standing.set(1)"),
            ("a begun act neither polls the departed caller nor stops for it",
             "if !goes_on(begun, asked)", "if !asked"),
            ("only a definite refusal takes a write to Logkeeper back",
             "matches!(answer, Err(MutationError::Refused(_)))", "answer.is_err()"),
            ("an End counts as sent until every send of it is refused",
             "matches!(answer, Ok(CasOutcome::Conflict))", "matches!(answer, Ok(CasOutcome::Conflict) | Err(_))"),
            ("an End counts as sent until every send of it is refused",
             "Err(error) => Err(Unsealed::Unknown(error)),", "Err(error) => Err(Unsealed::NotWritten(error)),"),
            ("an End counts as sent until every send of it is refused",
             "settle(observed.db, self.records.end_at(&self.cell, &observed.record, through.0, order)).await?;",
             "self.records.end_at(&self.cell, &observed.record, through.0, order).await?;"),
            ("a suspension on a parked log counts the standing replacement until a conflict",
             "own_write(self.records.replace_standing(&self.cell, prior, next),\n"
             "            |answer| matches!(answer, Ok(CasOutcome::Conflict))).await",
             "self.records.replace_standing(&self.cell, prior, next).await"),
            ("a suspension that parks a writer counts the write that vacates its seat",
             "let sent = if matches!(change, ParkChange::Suspend { .. })", "let sent = if matches!(change, ParkChange::Idle)"),
            ("a suspension that parks a writer counts the write that vacates its seat",
             "own_write(self.send_end(prior, ending), |answer| matches!(answer, Ok(CasOutcome::Conflict)))",
             "own_write(self.send_end(prior, ending), |answer| answer.is_err())"),
            ("beginning and finishing a move count until the corresponding write conflicts",
             "own_write(self.records.begin_move(&self.cell, &parked.record, order_of(guard, through.0)),\n"
             "            |answer| matches!(answer, Ok(Recorded::Written(CasOutcome::Conflict))))",
             "self.records.begin_move(&self.cell, &parked.record, order_of(guard, through.0))"),
            ("beginning and finishing a move count until the corresponding write conflicts",
             "own_write(self.records.finish_move(&self.cell, &observed.record, asked.id()),\n"
             "                    |answer| matches!(answer, Ok(Recorded::Written(CasOutcome::Conflict))))",
             "own_write(self.records.finish_move(&self.cell, &observed.record, asked.id()), |answer| answer.is_err())"),
            ("a restore may stand unless the writer refused it as not applied",
             "Err(refused) if refused.effect() == OutcomeEffect::NotApplied", "Err(_)"),
            ("a restore may stand unless the writer refused it as not applied",
             "recorded.marker_position()", "Ok(Lsn(target.position))"),
            ("a second attempt marks the receipt before it acts",
             "self.records.order_again(pool, receipt_key, fingerprint).await?", "self.records.receipts().read(&key).await?"),
            ("the first attempt looks for a second one after its refusal",
             "None => Some(record.value.ordered_again),", "None => Some(false),"),
            ("an order that is found done is never told as undone",
             "        crate::lifecycle::may_stand();\n        let db = tenancy.db();", "        let db = tenancy.db();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "no shipped line sends a write of an order to Logkeeper without counting it",
            "log.adopt(DatabaseId::from(db.0)).ours().await", ("log.adopt(DatabaseId::from(db.0)).await",))
        self.check_forbidden_replacements(
            shell, "no shipped line sends a write of an order to Logkeeper without counting it",
            "writer.park(through, root.digest()).ours().await", ("writer.park(through, root.digest()).await",))
        self.check_forbidden_replacements(
            shell, "no shipped line sends a write of an order to Logkeeper without counting it",
            "log.open_writer(DatabaseId::from(db.0)).ours().await", ("log.open_writer(DatabaseId::from(db.0)).await",))
        self.check_forbidden_replacements(
            shell, "no shipped line sends a write of an order to Logkeeper without counting it",
            "super::take_log(&self.own, &observed).ours().await", ("super::take_log(&self.own, &observed).await",))

    def test_lifecycle_nonce_width(self):
        self.check_rejected_replacements(
            "lifecycle-receipts", "the lifecycle decoder requires exactly 24 bytes after the stamp",
            "if tail.len() != 24 { return None; }", ("if tail.len() < 24 { return None; }",),
        )

    def test_lifecycle_receipts_replay_their_recorded_outcome_under_the_pool_watermark(self):
        shell = "lifecycle-receipts"
        for law, original, replacement in (
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "check_receipt_admission(receipt_key, now_millis, self.max_future_skew_millis, watermark)?;", ""),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let confirmed_watermark = self\n            .records\n            .receipt_watermarks()\n            .read(&self.records.receipt_watermark_key(pool)?)\n            .await?\n            .map_or(i64::MIN, |t| t.value);",
             "let confirmed_watermark = watermark;"),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let existing_view = existing.map(|record| ExistingReceipt {\n            fingerprint_matches: record.request_fingerprint == fingerprint,",
             "let existing_view = existing.map(|record| ExistingReceipt {\n            fingerprint_matches: true,"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if issued_at_millis <= watermark_millis {\n        return ReceiptAdmissionStep::Expired;", "if false {\n        return ReceiptAdmissionStep::Expired;"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if issued_at_millis as i128 > now_millis as i128 + max_future_skew_millis as i128 {", "if false {"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if !record.fingerprint_matches {", "if false {"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if let Some(outcome) = &record.outcome {", "if let Some(_outcome) = None::<&O> {"),
            ("a dispatched outcome is recorded on the key's receipt",
             ".finish_receipt(pool, receipt_key, fingerprint, outcome.clone())", ".finish_receipt(pool, receipt_key, [0; 32], outcome.clone())"),
            ("a dispatched outcome is recorded on the key's receipt",
             "let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: record.request_fingerprint == fingerprint,",
             "let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: true,"),
            ("a failure to record a done order leaves it open",
             ") -> AfterApply<LifecycleOutcome> {", ") -> Result<LifecycleOutcome> {"),
            ("a dispatched outcome is recorded on the key's receipt",
             "FinishReceiptStep::Recorded(recorded) | FinishReceiptStep::ReplayWinner(recorded) => {\n                Ok(recorded)\n            }",
             "FinishReceiptStep::Recorded(_) | FinishReceiptStep::ReplayWinner(_) => Ok(outcome)"),
            ("a key at or below the watermark or beyond the skew is refused",
             "KeyTime::Expired => Err(crate::errors::receipt_expired()),", "KeyTime::Expired => Ok(()),"),
            ("the watermark only advances",
             "Some(held) if *held >= at => Ruling::Keep,", "Some(held) if *held == at => Ruling::Keep,"),
            ("the receipt watermark of a pool changes only by the raising step",
             "raise_step::raising(held, through_millis)", "Ruling::Write(through_millis)"),
            ("a receipt begins only on an absent key",
             "let mut prepared = register.prepare_create(key, value)?;", "let mut prepared = register.prepare_put(key, value)?;"),
            ("an outcome is recorded only on an unfinished receipt of the same request",
             "same_request: receipt.request_fingerprint == fingerprint,", "same_request: true,"),
            ("an outcome is recorded only on an unfinished receipt of the same request",
             "finished: receipt.outcome.is_some(),", "finished: false,"),
            ("a receipt the refused admission created is cleaned up after the confirming read",
             "ReceiptAdmissionStep::Expired => {\n                self.remove_refused_receipt(pool, receipt_key, fingerprint, created_fresh, claim).await;",
             "ReceiptAdmissionStep::Expired => {"),
            ("a lost finish answers from the recorded winner and conflicts on a mismatched fingerprint (pure step)",
             "Some(existing) if !existing.fingerprint_matches => FinishReceiptStep::Conflict,",
             "Some(existing) if false => FinishReceiptStep::Conflict,"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "UpdateOutcome::Unchanged(existing) => (false, existing.map(|t| t.value)),",
             "UpdateOutcome::Unchanged(_existing) => (false, None),"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "                (false, latest)\n",
             "                (false, None::<ReceiptRecord>)\n"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "check_receipt_admission(receipt_key, now_millis, self.max_future_skew_millis, latest_watermark)?;",
             "let _ = latest_watermark;"),
            ("the lifecycle request and pool retirement dispatch only through the receipt wrapper",
             "self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, ReceiptHome::Pool, ReceiptClaim::Ordinary(None), move |_, _| async move {",
             "work_without_receipt(move |_, _| async move {"),
            ("the lifecycle request and pool retirement dispatch only through the receipt wrapper",
             "self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, home, claim, move |created_fresh, _| async move {",
             "work_without_receipt(move |created_fresh, _| async move {"),
            ("a loss key belongs to one statement and its plan is recorded before the first act",
             "ReceiptClaim::Loss(plan), move", "ReceiptClaim::Ordinary(None), move"),
            ("every call under a loss key dispatches the recorded successor and head version",
             "successor: (name.clone(), successor), name, db: database,",
             "successor: (name.clone(), Db(crate::fresh_uuid(self.entropy())?)), name, db: database,"),
            ("a new loss key for a sealed loss plans the sealed successor and version",
             "(Db(successor), version.checked_sub(1).ok_or_else(ended)?)",
             "(Db(crate::fresh_uuid(self.entropy())?), version.checked_sub(1).ok_or_else(ended)?)"),
            ("a lifecycle retry key without an issue time is refused, never given one",
             "Some(issued_at_millis) if issued_at_millis > 0 => Ok(Self {", "Some(issued_at_millis) => Ok(Self {"),
            ("a recorded fork identifies both databases, the writer, the pool and the birth",
             "Forked {\n        child: Db,", "Forked {"),
            ("the receipt records its issue time alongside the typed outcome",
             "pub outcome: Option<LifecycleOutcome>,", "pub outcome: Option<Db>,"),
            ("the retry identity includes the entire key and the digest of the authenticated principal",
             "key: hex_bytes(key)", "key: hex_bytes(&key[8..])"),
            ("the receipt requires the request fingerprint and rejects unknown fields",
             "#[serde(deny_unknown_fields)]\npub struct ReceiptRecord", "pub struct ReceiptRecord"),
            ("the replay marker defaults to false and remains separate from the recorded answer",
             "pub ordered_again: bool,", "pub ordered_again: Option<bool>,"),
            ("the hosted lifecycle takes a receipt key only from the issued key",
             "ReceiptKey::issued(caller.principal(), retry_key).map_err(|error| refusal(&error))?;",
             "ReceiptKey::issued(caller.principal(), retry_key).unwrap_or_else(|_| self.fresh_receipt_key(caller).1);"),
            ("an expired lifecycle key answers KeyExpired",
             "Kind::NotFound(NotFoundKind::KeyExpired));", "Kind::Conflict(ConflictKind::Conflict));"),
            ("a loss key of another form is refused before anything is read",
             "if issued_at_millis <= 0 || issued_at_millis >", "if issued_at_millis < 0 || issued_at_millis >"),
            ("a loss key refuses another statement",
             "Some(record) if record.request_fingerprint != fingerprint => LossRecord::Other,", ""),
            ("operators share the retry record of a loss",
             "principal: LOSS_PRINCIPAL.to_owned()", "principal: caller.principal().to_owned()"),
            ("the create-only receipt of a declared loss carries its plan",
             "ReceiptClaim::Loss(plan) => initial.loss_plan = Some(plan.clone()),", "ReceiptClaim::Loss(_) => initial.loss_plan = None,"),
            ("the cleanup deletes only an unfinished receipt of the same request",
             "receipt_write_step::unfinished_of(row.value.request_fingerprint == fingerprint, row.value.outcome.is_some())",
             "row.value.request_fingerprint == fingerprint"),
            ("the cleanup deletes only an unfinished receipt of the same request",
             "receipt_write_step::unfinished_of(row.value.request_fingerprint == fingerprint, row.value.outcome.is_some())",
             "row.value.outcome.is_none()"),
            ("the cleanup deletes only an unfinished receipt of the same request",
             "Act::Delete(row) => delete_row(receipts, &row).await?,",
             "Act::Delete(_) => receipts.delete(key).await?,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        forbid_check = next(
            check for check in json.loads((RULES / "lifecycle-receipts.json").read_text())["checks"]
            if "lifecycle admission never synthesizes a hardcoded control pool or armed_by" in check.get("forbid", {})
        )
        for relative in forbid_check["paths"]:
            source = (ROOT / relative).read_text()
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / relative
                target.parent.mkdir(parents=True)
                trial = root / "lifecycle-receipts.json"
                trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": forbid_check["forbid"]}]}))
                target.write_text(source)
                self.assertEqual(check_shell(SourceTree(root), trial), [])
                for injected in ('Pool::new("control")', 'armed_by: "control"'):
                    with self.subTest(path=relative, injected=injected):
                        target.write_text(source + f"\n// {injected}\n")
                        failures = check_shell(SourceTree(root), trial)
                        self.assertEqual(len(failures), 1, failures)
                        self.assertIn("forbidden lifecycle admission never synthesizes a hardcoded control pool or armed_by", failures[0])

    def test_administrative_move_settles_under_its_selected_route(self):
        for law, original, replacement in (
            ("a keyless Move authorizes the target before observing or replaying the route",
             "caller.in_pool(&destination, None) != CallerStep::Held",
             "false"),
            ("the losing route reservation records a typed conflict through its receipt",
             "MoveReservation::Lost => Ok(LifecycleOutcome::Refused {\n                        code: rtdb_cell_registers::errors::MOVE_CONFLICT.name.to_owned(),",
             "MoveReservation::Lost => Ok(LifecycleOutcome::Refused {\n                        code: rtdb_cell_registers::errors::ACT_ANSWER.name.to_owned(),"),
            ("a refusal is recorded only once the route says that the order is lost",
             "MoveAdmission::Order { name: name_ref.as_ref().map(DatabaseName::as_str) },\n                ).await? {",
             "MoveAdmission::Order { name: name_ref.as_ref().map(DatabaseName::as_str) },\n"
             "                ).await.unwrap_or(MoveReservation::Lost) {"),
            ("an expired pending move can only resume its exact selected route",
             "database, generation, relocation, MoveAdmission::Resume,",
             "database, generation, relocation, MoveAdmission::Order { name: None },"),
            ("an expired pending move can only resume its exact selected route",
             "if record.value.request_fingerprint != fingerprint {", "if false {"),
            ("cancel and abort consume the reserved source generation without moving its placement",
             "Count::Next => held.next(),", "Count::Next => held,"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (replacement,))

    def test_a_fork_refusal_is_final_only_over_a_spent_id(self):
        for law, original, mutant in (
            ("a refused fork is final only after its id is spent or its head slot is fenced",
             "if !self.heads.forks_no_more(parent, child).await? { return Ok(false); }", ""),
            ("a refused fork is final only after its id is spent or its head slot is fenced",
             "self.require_fork_of(child, parent).await?;\n            return Ok(true);", "return Ok(true);"),
            ("a spent id of a birth of another origin is answered as a taken one",
             "if origin.is_some_and(|origin| origin != Some(parent)) {", "if origin.is_some_and(|origin| origin.is_some() && origin != Some(parent)) {"),
            ("a spent id of a birth of another origin is answered as a taken one",
             "None => self.heads.signed_source(child).await?,", "None => None,"),
            ("a local loss replay reads the admitted successor in its pool and returns only its signed birth",
             "if !operations_step::names_local_loss(scope.cell == self.cell, declared) {", "if false {"),
            ("a local loss replay reads the admitted successor in its pool and returns only its signed birth",
             "LifecycleRead::ForkBirth { child: scope.r#ref.database_id }", "LifecycleRead::ForkBirth { child: other }"),
            ("a local loss replay reads the admitted successor in its pool and returns only its signed birth",
             "LifecycleReadAnswer::ForkEnded { birth: Some(bytes), .. } => Ok(bytes),",
             "LifecycleReadAnswer::ForkEnded { .. } => Ok(Vec::new()),"),
            ("a fork never fences an id that another birth planned",
             "named.value.fork_source.as_ref().is_none_or(|source| source.parent != parent)", "false"),
            ("an occupied head slot leaves the refusal of the attempt",
             "AbandonedUnborn::Occupied => Ok(false),", "AbandonedUnborn::Occupied => Ok(true),"),
            ("every refused fork asks whether its id is spent",
             "error.has_detail(public::ID_TAKEN), error", "false, error"),
            ('every refused fork asks whether its id is spent',
             'Err(self.refused_fork(child, origin, refused).await)',
             'Err(refused)'),
            ("a parent forks no more only when it is closed and no image can be adopted",
             "\n            || rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await?.is_none())", ")"),
            ("only an unborn fence or a drop ends a head slot for every fork",
             "Standing::Ended(TerminalDecision::Unborn) => StandingKind::Unborn,",
             "Standing::Ended(TerminalDecision::Unborn) => StandingKind::Live,"),
            ("a free or held head slot leaves an id unspent",
             "Self::Fenced | Self::Dropped)", "Self::Free | Self::Fenced | Self::Dropped)"),
            ("a replay of a spent id says so and writes nothing",
             "Told::Spent(self.heads.fork_id_spent(child).await?),", "Told::Spent(false),"),
            ("a replay tells the end of a child before it says that the id is spent",
             "Told::End(self.fork_end(child).await?),", "Told::End(None),"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_expiry_keeps_recorded_outcomes_and_marks_unresolved_prior_use(self):
        move_law = "a Move returns its recorded outcome after publication and source cleanup across expiry"
        for shell, law, original, replacement in (
            ("lifecycle-receipts", "an expired lifecycle key carries indeterminate prior use",
             '\n        .with_prior_use_unknown()\n}', '\n}'),
            ("lifecycle-receipts", "a receipt the refused admission created is cleaned up after the confirming read",
             "Err(rtdb_cell_registers::errors::receipt_expired())\n            }",
             'Err(Anomaly::from_code(rtdb_cell_registers::errors::RECEIPT_EXPIRED, "Expired"))\n            }'),
            ("route-journal", move_law,
             "Ok(Some(outcome)) => outcome,", "Ok(Some(_)) => return Err(error),"),
            ("route-journal", move_law,
             "        })?;\n        Ok(outcome)\n    }\n\n    /// Finishes a lifecycle move",
             "        })?;\n        self.check_public_move_receipt(pool, receipt, now_millis).await?;\n"
             "        Ok(outcome)\n    }\n\n    /// Finishes a lifecycle move"),
            ("route-journal", move_law,
             "Settled::Moved => error.with_prior_use_unknown(),", "Settled::Moved => error,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_fork_restore_uses_the_folded_version_even_above_the_birth_lsn(self):
        for shell, law, original, mutant in (
            ("inherited-restore", "rewind uses the standing floor or the authenticated inherited floor",
             "let inherited = meta.inherited_birth_version().map(|version| version.0);", "let inherited = Some(cut.cut.basis.version().0);"),
            ("restore-scales", "a fork restore's proof agrees with the exact inherited version in the fold",
             "meta.inherited_birth_version().map(|at| at.0)", "meta.birth_edge().map(|edge| edge.through.0)"),
            ("restore-scales", "a fork restore's proof agrees with the exact inherited version in the fold",
             "RestoreCutProof::ForkBirth(_) => basis::Basis::ForkBirth", "RestoreCutProof::ForkBirth(_) => basis::Basis::Local"),
            ("restore-scales", "a declared-loss restore proof is restricted to its successor and birth basis",
             "basis::agrees(evidence, meta.succeeds_loss().is_some(),", "basis::agrees(evidence, true,"),
            ("restore-scales", "a declared-loss restore proof is restricted to its successor and birth basis",
             "line_start.0, version.0)", "version.0, version.0)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_an_unseated_fork_is_known_by_its_empty_log_and_shows_the_inherited_version(self):
        for shell, law, original, mutant in (
            ("inherited-restore", "rewind opens the birth frame from the database’s retained or archived packet",
             "packet.frame(BIRTH)", "packet.frame(packet.last())"),
            ("inherited-restore", "rewind uses inherited proof only at the floor and exact above it",
             "step::through_birth(target.0, self.birth_version().await?.map(|version| version.0))",
             "step::through_birth(target.0, Some(self.database.require_prefix()?.head.0))"),
            ("restore-scales", "unseated fork restore admits versions through the folded inherited frontier",
             "step::beyond_heads(target.0, head.0, self.restore_head()?.0)", "step::beyond_heads(target.0, head.0, head.0)"),
            ("restore-scales", "the unseated fork is recognized by its empty log and exposes the inherited version",
             "if step::unwoken_fork(meta.is_forked(), state.head.0) {", "if step::unwoken_fork(meta.is_forked(), 0) {"),
            ("restore-scales", "the unseated fork's no-op comparison uses the logical head",
             "order_step::at_head(version.0, self.restore_head()?.0)",
             "order_step::at_head(version.0, self.database.require_prefix()?.head.0)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_aligned_cold_receipts_keep_the_existing_wire_and_authenticate_both_cuts(self):
        shell = "restore-receipt-coordinates"
        for law, original, replacement in (
            ("only a strictly later writer may offer a complete cold proof",
             "if predecessor < successor => RestoreProof::Cold", "if predecessor <= successor => RestoreProof::Cold"),
            ("the ordinary cold receipt requires successor epoch, exact source and signed marker",
             "predecessor.writer_epoch, successor.writer_epoch,", "successor.writer_epoch, predecessor.writer_epoch,"),
            ("the ordinary cold receipt requires successor epoch, exact source and signed marker",
             "to.position, cut.position, to.time_micros, cut.time_micros,", "to.position, cut.position, None, cut.time_micros,"),
            ("the ordinary cold receipt requires successor epoch, exact source and signed marker",
             "cold_restore_marker(marker, evidence, marker_evidence, cut, successor, &database, facts)",
             "Ok(())"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "(marker_cut.position, marker_cut.time_micros)", "(Some(signed.marker_version.0), marker_cut.time_micros)"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "let source_through = Lsn(evidence.source_through);", "let source_through = Lsn(version.0);"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "source_through.0, opened.at().0, evidence.source_root.len(),",
             "source_through.0, signed.marker_version.0, evidence.source_root.len(),"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "source_through.0, opened.at().0, evidence.source_root.len(),", "source_through.0, opened.at().0, 32,"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "successor.pool == opened.pool() && successor.cell == opened.cell(), names_frame(record, &opened),",
             "successor.cell == opened.cell(), names_frame(record, &opened),"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "successor.cell == opened.cell(), names_frame(record, &opened),", "successor.cell == opened.cell(), true,"),
            ("the ordinary cold marker binds the signed cap, sequence and scope independently of its source proof",
             "(restored.cap, restored.at, restored.cap_time)", "(restored.cap, opened.at().0, restored.cap_time)"),
            ("the aligned cold receipt uses only the existing stored wire fields and verifies without an extension",
             "assert_eq!(wire, expected);", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_unborn_discard_needs_its_own_retirement_receipt_and_resolution(self):
        shell = "fork-discard-fence"
        for law, original, replacement in (
            ("an unborn end keeps its distinct checked ending",
             "DisposalEnd::Unborn => Ok(CheckedEnding::unborn(db)),",
             "DisposalEnd::Unborn => Ok(CheckedEnding::dropped(db, 0, None)),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_node_builds_a_shard_front_only_for_remote_shards_and_trusts_only_the_certificate(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("a follower or an analytical reader is refused every one-shot cell act",
             "PoolRole::AnalyticalReader | PoolRole::Ingress => false,\n    };\n    may_ask(", "PoolRole::AnalyticalReader | PoolRole::Ingress => true,\n    };\n    may_ask("),
            ("a follower or an analytical reader is refused every one-shot cell act",
             "peer.scope.same_pool(own), sender, asks(request, peer))", "peer.scope.same_pool(own), true, asks(request, peer))"),
            ("the shard ALPN is offered on the node peer listener",
             "protocols.extend(handler.extension_protocols().iter().map(|protocol| protocol.alpn().as_bytes().to_vec()));",
             "protocols.push(ADAPTER_ALPN.as_bytes().to_vec());"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "one-shot requests carry no shard stream upgrade",
            "let request: Request = timeout(",
            ("let unused = Request::ShardPort { db_id, shard };\n                let request: Request = timeout(",))
        self.check_forbidden_replacements(
            shell, "no lazy shard endpoint: the writer hands home's endpoint to no peer front on request, it opens the front itself when it wakes",
            "pub(super) enum WriterControl {\n",
            ("pub(super) enum WriterControl {\n    ShardEndpoint { reply: Reply<()> },\n",))

    def test_idle_owner_service_binds_no_listener_of_its_own(self):
        shell = "remote-port"
        self.check_forbidden_replacements(
            shell, "the shard peer service binds no listener of its own",
            'pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";',
            ('pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";\n'
             'fn listen() { let _ = TcpListener::bind("0.0.0.0:0"); }',))

    def test_idle_owner_admission_reads_no_clock(self):
        self.check_forbidden_replacements(
            "remote-port", "no shard peer call decides on a clock or a timeout",
            'pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";',
            ('pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";\n'
             "fn late() { let _ = std::time::Instant::now(); }",
             'pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";\n'
             "fn late() { let _ = tokio::time::timeout(d, f); }"))

    def test_a_shards_collected_prefix_is_evidence_on_homes_line_for_every_storage_incarnation(self):
        shell = "floor-evidence"
        for law, original, mutant in (
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "let LeaseRow::Open(current) = row else { return Ok(Told::Sealed) };", "let LeaseRow::Open(current) = row else { return Ok(Told::Same) };"),
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "let made = bound.joined(leases.last_micros());", "let made = bound;"),
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "bound = made;", "bound = Completion::from(record);"),
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "if self.publish_lease_row(&key, tag.as_ref(), LeaseRow::Sealed).await? {", "if true {"),
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "lease_deadline: ready.lease_deadline", "lease_deadline: rtdb_log::WitnessedDeadline::from_micros(0)"),
            ("the marker publication requires prepared evidence, a log that is gone and absence of tombstones, final retirement and roots",
             "let bound = self.seal_disposal_leases(database, record).await?;", "let bound = Completion::from(record);"),
            ("the marker publication requires prepared evidence, a log that is gone and absence of tombstones, final retirement and roots",
             "disposal_step::publication_step(bound, fresh.map(Completion::from))", "fresh.map(Completion::from)"),
            ("the lease seal rejects late registration and preserves the bound before the receipt",
             "return Ok(made);", "return Ok(Completion::from(record));"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "if self.is_disposed(database).await?\n            || self.has_final_retirement(database).await?",
             "if self.has_final_retirement(database).await?"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "|| self.has_final_retirement(database).await?", ""),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "Some(self.store.list(Some(&Passthrough::roots(database)?)).await?.len())", "Some(0)"),
            ("the marker publication requires prepared evidence, a log that is gone and absence of tombstones, final retirement and roots",
             "if !self.log_is_gone(database).await? { return Ok(None); }", ""),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "if self.withdraw_late_birth(database, retirement).await?", "if true"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "disposal_step::settlement_step(record, roots)", "Some(record)"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "|| self.read_root_register(database).await?.is_some()", ""),
            ("one log is given up at one end",
             'self.ending.is_some_and(|prior| prior.end != end)', 'false'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            "disposal-tombstone", "absent storage cannot report Gone without reading the completion marker",
            "Disposal::Absent => self.disposal_progress(db_id).await,",
            ("Disposal::Absent => Ok(DisposalProgress::Gone),",))
        for original, mutant in (
            ("!birth_head::is_newborn(&state, &digest) || ", ""),
            (" || !self.stands_at_birth(db).await?", ""),
            ("            Err(error) => return Err(error.anomaly()),\n        }\n        log.state(id)", "            Err(_) => {}\n        }\n        log.state(id)"),
        ):
            self.check_rejected_replacements(
                "disposal-tombstone", "birth refuses disposed media and decides head occupation by create-only publication",
                original, (mutant,))

    def test_change_markers_preserve_event_order_and_hide_row_identity(self):
        shell = "change-scan"
        for law, original, mutants in (
            ("feed event order is commit version followed by the opaque receipt key (SHARD-v2 R61)",
             "pub at: Version,\n    pub key: [u8; 32],",
             ("pub key: [u8; 32],\n    pub at: Version,",)),
            ("a delivered marker carries only its position and table (SHARD-v2 R61)",
             "pub table: TableRef,\n}",
             ("pub table: TableRef,\n    pub receipt_payload: Vec<u8>,\n}",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "the cell stays internal: the delivered marker has no cell field", "pub struct Marker {",
            ("pub struct Marker {\n    pub cell: Cell,",))
        self.check_forbidden_replacements(
            shell, "a delivered marker discloses no row key or label", "pub struct Marker {",
            ("pub struct Marker {\n    pub label: Vec<u8>,", "pub struct Marker {\n    pub row_key: Vec<u8>,",))

    def test_no_shard_decision_reads_a_wall_clock(self):
        gate = "pub(super) fn require_append_admitted("
        self.check_forbidden_replacements(
            "shard-clock", "no shard decision reads a wall clock", gate,
            ("fn instant(&self) { let instant = self.options.wall.now(); }\n" + gate,),
        )

    def test_a_replaced_region_answers_no_read(self):
        shell = "region-answer"
        self.check_forbidden_replacements(
            shell, "only a database's own handle says that it was opened at no head register",
            "let admission = self.admit_replica_read(&head, at.required_basis().map(|basis| basis.position())).await?;",
            ("let region = rtdb_log::DatabaseLog::require_region(None)?;",),
        )
        for law, original, mutant in (
            ("a held mark serves a writer's own reading of the chain and clears no answer",
             "self.erasure_reader.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await.map(drop)",
             "self.erasure_reader.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await.map(drop)"),
            ("an answer is cleared only where its masks were asked for",
             "        read_capture::admit_local_write(head, self.writes.as_ref(), storage).await.map(Some)",
             "        crate::delivery::cleared::Cleared::checked(head, region)"),
            ("the region's evidence is asked for only beside a mask check",
             "let admission = self.admit_replica_read(&head, at.required_basis().map(|basis| basis.position())).await?;",
             "let region = self.logs.of(through).await?.require_region()?;"),
        ):
            self.check_forbidden_replacements(shell, law, original, (mutant,))
        for law, original, mutants in (
            ("every admission and release of a read asks for the cell's region after it read the masks",
             "let masks = self.committed_masks().await?;\n        let region = self.require_region()?;",
             ("let region = self.require_region()?;\n        let masks = self.committed_masks().await?;",)),
            ("a recorded census asks for the cell's region after its masks were confirmed",
             "Ok(confirmed.then_some(region))", ("Ok(Some(region))",)),
            ("a retired generation stays observed, and an observation is dated before its request",
             "observed.replaced = step::replaced_after(observed.replaced, serving);",
             ("observed.serving = None;", "observed.replaced = !serving;")),
            ("a retired generation stays observed, and an observation is dated before its request",
             "*last < begun.0", ("*last <= begun.0", "*last > begun.0")),
            ("a retired generation stays observed, and an observation is dated before its request",
             "if step::refresh_serving(serving, older)", ("if serving",)),
            ("every node role keeps observing the writer generation, a stateless reader too",
             "if let Some(region) = region {", ("if let Some(region) = region.filter(|_| !stateless_analytical) {",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_loss_costs_no_more_commits_than_the_cell_allows(self):
        shell = "region-exposure"
        for law, original, mutants in (
            ("both admissions of a write ask what a region loss would cost",
             "        self.require_covered(request, ahead)?;\n", ("",)),
            ("a wave counts the members admitted before each one",
             "Some(prepared), prefix.candidates.len())", ("Some(prepared), 0)",)),
            ("the distance starts at the newest decided version, and only an erase-only write passes without a judgment",
             "let head = writer.pipeline.predecessor().basis.version().0;",
             ("let head = writer.pipeline.durable().head().cut().basis.version().0;",)),
            ("a cut that does not verify covers nothing",
             "step::CoverageRead::Invalid(error)",
             ("return Ok(())", "step::CoverageRead::Unavailable(error)")),
            ("a cut that does not verify covers nothing",
             "Err(error) => step::CoverageRead::Unavailable(error),", ("Err(_) => step::CoverageRead::Missing,",)),
            ("a cut that does not verify covers nothing",
             "Ok(None) => step::CoverageRead::Missing,", ("Ok(None) => return Ok(()),",)),
            ("a cut that does not verify covers nothing",
             "None => Covered::default(),", ("None => return Ok(()),",)),
            ("a cut that does not verify covers nothing",
             "*self.observed.lock() = covered;", ("",)),
            ("an operator reads no coverage that a loss would not leave",
             "let (covered, census_us) = coverage.recoverable();",
             ("let (covered, census_us) = (coverage.covered, coverage.census_us);",)),
            ("the node's fence passes the coverage on",
             "enrollment.coverage(database)", ("None",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_replacement_root_evidence(self):
        for law, original, mutant in (
            ('an imported root checks the source, binding and full cut before driving the birth',
             "point.cut.basis.version.0, binding.cut.basis.version.0", "point.cut.basis.version.0, point.cut.basis.version.0"),
            ('an imported root checks the source, binding and full cut before driving the birth',
             'root_step::whole_image(cut, false)', 'root_step::whole_image(true, false)'),
            ("a retry reopens only a matching imported birth on an empty basis",
             "matches!(published.basis, RootBasis::Empty)", "true"),
            ("an import writes its birth record and its birth root under that timer alone",
             "if !root_step::may_inherit(storage.disposal_admitted(replacement).await?)", "if false"),
            ("an import writes its birth record and its birth root under that timer alone",
             "if !root_step::may_inherit(storage.disposal_admitted(*replacement).await?)", "if false"),
        ):
            self.check_rejected_replacements("lost-regions", law, original, (mutant,))

    def test_replacement_source_and_siblings(self):
        for law, original, mutant in (
            ('the partner binds an image to the replacement, cut, family and loss before inheritance',
             "check_replacement(&birth)?;", ""),
            ('the partner binds an image to the replacement, cut, family and loss before inheritance',
             "point.cut == binding.cut,", "true,"),
            ("an import extends the lost region window with every later expiry in the same family",
             "cut.bucket.founder.as_u128(), end.0", "database.bucket.founder.as_u128(), end.0"),
            ("an import extends the lost region window with every later expiry in the same family",
             "logical.system_time, images_end,", "logical.system_time, database.bucket.expires_at,"),
        ):
            self.check_rejected_replacements("lost-regions", law, original, (mutant,))

    def test_capture_binding(self):
        for law, original, mutant in (
            ("a captured birth binds the source realm and its own statement",
             "step::birth_statement(local, binding.birth.statement)", "step::birth_statement(true, binding.birth.statement)"),
            ("a serving capture checks the recorded segment and its key then confirms the same tenure after assembly",
             "self.confirm_capture(at, &serving).await?;", ""),
            ("a serving capture checks the recorded segment and its key then confirms the same tenure after assembly",
             "if generation != serving {", "if false {"),
            ("a serving capture checks the recorded segment and its key then confirms the same tenure after assembly",
             "step::serving_cut(live,", "step::serving_cut(true,"),
            ("only the same occupied writer seat can lend its signer after tenure recording",
             "if stated != epoch { return Err(not_held()); }", ""),
            ("a serving barrier supplies the bucket time and only a park reads the keeper floor",
             "Some(time) => time,", "Some(_) => Timestamp(0),"),
            ("only the same occupied writer seat can lend its signer after tenure recording",
             "Arc::ptr_eq(&current.seat, &seated.seat)", "true"),
            ("only the same occupied writer seat can lend its signer after tenure recording",
             "current.seat.writer().status().occupancy.holds(epoch.get()),", "true,"),
        ):
            self.check_rejected_replacements("lost-regions", law, original, (mutant,))

    def test_an_erase_waits_for_every_lost_region(self):
        shell = "lost-regions"
        for law, original, mutants in (
            ("an import asks the contract of every open erase of an image, and of every closure with its units",
             "units: (!closure.erase.units.is_empty()).then(|| units_digest(&closure.erase.units)),", ("units: Some(units_digest(&closure.erase.units)),",)),
            ("an import asks the contract of every open erase of an image, and of every closure with its units",
             "answer::first_unmasked(&resolved, &own, &closures)", ("answer::first_unmasked(&[], &own, &closures)",)),
            ("an image that no import accepts is told to an operator when it is made",
             "if let Some(incident) = not_covered(database, at, &open.whole_rows) { self.incidents.record(incident); }", ("",)),
            ("an image that no import accepts is told to an operator when it is made",
             "open.whole_rows.last().map(|erase| erase.position)))", ("None))",)),
            ("an image names the open erases of its source at its own cut, or is not made",
             "self.export_open_erases(database, publish.frontier).await?", ("(Zeroizing::new(Vec::new()), None)",)),
            ("the open erases of an image are all of them, up to the room of the ledger",
             "    if let Some(short) = short { return Err(short); }\n", ("",)),
            ("the open erases of an image are all of them, up to the room of the ledger",
             "part_of: entry.part_of.map(place)", ("part_of: None",)),
            ("an import refuses an open erase that its family head does not hold, before it writes",
             "        answered_erases(image)?;\n", ("", "        answered_erases(image).ok();\n")),
            ("an open erase is answered for only where the closures of the image hold it",
             ".answered(image.database(), image.closures())", (".answered(image.database(), &[])",)),
            ("an import keeps the open erases that its replacement masks, before the birth root",
             "        self.keep_open_erases(*source, image).await?;\n", ("",)),
            ("the receipt of a carried erase waits for the statement about every lost region",
             "let pending = !lost.outstanding.is_empty();", ("let pending = false;",)),
            ("the receipt of a carried erase waits for the statement about every lost region",
             "carried_observation(destroyed, pending, stated.map(|at| at.0))", ("stated.map(|at| at.0)",)),
            ("the receipt of a carried erase waits for the statement about every lost region",
             "carried_observation(destroyed, pending, evidence.record_at().map(|at| at.0))",
             ("carried_observation(destroyed, pending, stated.map(|at| at.0))", "evidence.record_at().map(|at| at.0)")),
            ("the receipt of a carried erase waits for the statement about every lost region",
             "observed: Timestamp(at), target, erase_by, evidence", ("observed: Timestamp(0), target, erase_by, evidence",)),
            ("an import records the regions its image carries and then the lost source",
             "image.base().replaced.followed_by((*lost).clone())?", ("ReplacedRegions::default().followed_by((*lost).clone())?",)),
            ("an import records the regions its image carries and then the lost source",
             "        self.require_images(*replacement, recorded.answered()).await?;\n",
             ("", "        self.require_images(*replacement, Observed::now()).await?;\n")),
            ("an image carries every region its source was imported from",
             "            replaced,\n            destroyed,\n        };", ("            replaced: Default::default(),\n            destroyed,\n        };",)),
            ("an image carries the checked statements about those regions",
             "            destroyed,\n        };", ("            destroyed: Vec::new(),\n        };",)),
            ("an import signs and records the carried statements before its birth record",
             "        self.take_over_destroyed(intent.replacement, born.destroyed).await?;\n", ("",)),
            ("a statement ends a wait only after this node checked its signature",
             "Ok(Some(CheckedRegionDestruction { recorded_at, statement: checked_statement(store, statement).await? }))",
             ("Ok(Some(CheckedRegionDestruction { recorded_at, statement: CheckedDestruction(statement) }))",)),
            ("only a checked signature of this Cell's Control forms a checked statement",
             "        statements.verify(&self).await?;\n", ("",)),
            ("a timer is armed before an import attempt writes, and the attempt ends before it fires",
             "BIRTH_BOUND.saturating_sub(BIRTH_IN_FLIGHT)", ("BIRTH_BOUND",)),
            ("an import writes its birth record and its birth root under that timer alone",
             "self.recording(*replacement, async {", ("(async {",)),
            ("a lost region without its own statement stays outstanding",
             "None => regions.outstanding.push(lost.clone()),", ("None => {}",)),
            ("a purge waits for every outstanding region and its receipt names the destroyed ones",
             "purge_standing(settled.is_some(), !lost.outstanding.is_empty())", ("purge_standing(settled.is_some(), false)",)),
            ("a destruction record covers the Cell and loss it names and no other",
             "if !step::names_loss(named.loss == lost.loss(), named.source_cell == lost.cell()) { return Err(malformed()); }", ("",)),
            ("a disposal names the lost regions before the sweep forgets the family",
             "collector.name_lost_regions(database).await?;", ("",)),
            ("the issuer's follow-up stays armed while a lost region is outstanding",
             "match regions { Standing::Settled => None, Standing::Owed { review, late, .. } => Some((review, late)) },", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_seat_failover_chooses_from_pool_membership_by_rendezvous(self):
        shell = "seat-candidates"
        for law, original, mutants in (
            ("a seat candidate is a live, undrained data-plane node of the pool view (SHARD-v2 §7)",
             ".filter(|candidate| !candidate.record.draining())", ("",)),
            ("a seat candidate is a live, undrained data-plane node of the pool view (SHARD-v2 §7)",
             "self.live_nodes(now)\n            .filter(|candidate| !candidate.record.draining())",
             ("self.records().iter().filter(|record| record.expires_at_millis > now).map(|record| Candidate::of(record.clone())).collect::<Vec<_>>().iter()\n            .filter(|candidate| !candidate.record.draining())",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_erases_follow_ups_are_owner_targeted_dues_and_the_erase_job_wakes_nothing(self):
        shell = "erase-follow-up-dues"
        for law, original, mutants in (
            ("an entered erase arms its follow-ups (SHARD-v2 R52, R53)",
             "        self.arm_after_erase(position).await?;\n", ("",)),
            ("router retirement is one due per issuer and erase",
             "Self::AfterErase(after) => DueKey::AfterErase(match &after.purpose {",
             ("Self::AfterErase(after) => DueKey::ResolveFamily(match after.purpose {",)),
            ("the router retirement marker is keyed by the issuer and exact erase position",
             'format!("{target}.{:016x}-r-u-0000000000000000", after.position)',
             ('format!("{target}.{:016x}-r-u-0000000000000000", 0)',)),
            ("a condemned rewrite marker binds the reader, erase and due time",
             'pacing_millis(due.0), format!("{target}.{:016x}-c-{}", after.position, issuer.simple()),',
             ('0, format!("{target}.{:016x}-c-{}", after.position, issuer.simple()),',)),
            ("an erase pass arms a due for a reached reader of a condemned inherited file",
             "follow_ups.arm_rewrite(RewriteCondemned { issuer, position, reader: member.database, due }).await?;",
             ("",)),
            ("arming a follow-up again finds the item it armed (SHARD-v2 R52, R53)",
             "DueKind::AfterErase | DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexActivation | DueKind::RowExpiry);",
             ("DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexActivation | DueKind::RowExpiry);",
              "DueKind::AfterErase | DueKind::Maintenance | DueKind::IndexActivation | DueKind::RowExpiry);")),
            ("arming a follow-up again finds the item it armed (SHARD-v2 R52, R53)",
             "named && armed.id == marker.id, untokened,", ("named, untokened,",)),
            ("a fired follow-up runs only the payload its marker names (SHARD-v2 R52, R53)",
             "if !marker.names_after_erase(db, &after) {", ("if false {",)),
            ("a follow-up whose owner's witness is recorded is done without waking anything, so a replayed due is a no-op (SHARD-v2 R52, R53)",
             "if !self.work.after_erase_owed(issuer, after).await? {\n            return Ok(FireOutcome::Done);",
             ("if false {\n            return Ok(FireOutcome::Done);",)),
            ("a follow-up's own due wakes a cold or suspended owner, under a transient erase-only seat (SHARD-v2 R52, R53)",
             "acts.wake(issuer, WakeBasis::Ordinary, SeatKind::Erasure).await?;",
             ("acts.wake(issuer, WakeBasis::Ordinary, SeatKind::Serving).await?;", "")),
            ("the due settles on the addressed issuer witness",
             "evidence.retired_routers(*after.database.as_bytes(),",
             ("evidence.retired_routers([0u8; 16],",)),
            ("the record of every erase goes to the log through the plan that arms its due first",
             "commit_run::begin(write, erases)", ("commit_run::begin(write, false)",)),
            ("the record of every erase goes to the log through the plan that arms its due first",
             "writes.database.erasure().arm_unfinished_erase().await.map(|()| Told::Armed)", ("Ok(Told::Armed)",)),
            ("a record that owes a deadline counts as an erase",
             "self.transaction().is_some_and(|tx| tx.receipt().erasure.is_some())", ("false",)),
            ("the due before an erase asks for its writer",
             "Some(reporter) => reporter.arm_finish_erase(self.database.options.database).await,", ("Some(_) => Ok(()),",)),
            ("the due of an erase looks at the log only over a settled prefix",
             "Err(error) if error.code == crate::errors::FLUSH_UNSETTLED => Ok(false),",
             ("Err(error) if error.code == crate::errors::FLUSH_UNSETTLED => Ok(true),",)),
            ("the due of an erase goes only where the ledgers were read and nothing is left",
             "&& self.database.erasure_reader.reading().is_some_and(|read| !read.erasures().has_unresolved()))", (")",)),
            ("a parked database answers the due of an erase as a seated one does",
             "if finishes { handle.writer().finish_erases().await } else { Ok(true) }", ("Ok(true)",)),
            ("a suspended database is woken for the due of an erase and gives its answer",
             "collection_step::parked_head(observed.stage())", ("true",)),
            ("a suspended database is woken for the due of an erase and gives its answer",
             "(self.parked(db).await?, &self.family_peers) else { return Ok(false) };",
             ("(self.observed(db).await?, &self.family_peers) else { return Ok(false) };",)),
            ("a suspended database is woken for the due of an erase and gives its answer",
             "if self.work.wake_suspended_for_finish_erase(db).await? { FireOutcome::Done } else { FireOutcome::NotYet }",
             ("FireOutcome::Done",)),
            ("a suspended database is woken for the due of an erase and gives its answer",
             "        mover.finish_parked_erases(db).await\n", ("        mover.prune_parked_history(db).await.map(|()| true)\n",)),
            ("the due of an erase stays while its record can still land",
             "if finished { MaintenanceProgress::Done } else { MaintenanceProgress::RetrySoon }", ("MaintenanceProgress::Done",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "the pool-level erase job wakes no database and runs no follow-up (SHARD-v2 R52, R53)",
            "let erased = collector.run_erasures(db.0).await",
            ("self.acts.wake(db, false, SeatKind::Erasure).await?;\n        let erased = collector.run_erasures(db.0).await",
             "self.retire_routers(db).await?;\n        let erased = collector.run_erasures(db.0).await"))
        self.check_forbidden_replacements(
            shell, "no erase-job helper reaches the issuer's writer for a follow-up: the follow-up's own due does (SHARD-v2 R52, R53)",
            "    async fn fire_after_erase(&self, issuer: Db, after: &AfterErase) -> Result<FireOutcome> {",
            ("    async fn confirm_kept_totals(&self, db: Db) -> Result<()> { Ok(()) }\n    async fn fire_after_erase(&self, issuer: Db, after: &AfterErase) -> Result<FireOutcome> {",))

    def test_a_placed_sql_scan_reads_every_owner_under_one_pinned_capture(self):
        shell = "sql-pinned-capture"
        v = "SHARD-v2 ix-cut"
        for law, original, mutants in (
            ("the filtered read seals the root and staged extension before applying writes",
             "catalog::require_single_log_meta(&root.meta)?;", ("",)),
            ("the filtered read seals the root and staged extension before applying writes",
             "partition_share::require_extension(&root.meta, suffix)?;", ("",)),
            ("only a whole share with a whole pin can pass",
             "(PartitionShare::Whole, PartitionPin::Whole) => return Ok(()),",
             ("(_, PartitionPin::Whole) => return Ok(()),", "(PartitionShare::Whole, _) => return Ok(()),")),
            ("a lapsed owner reports its lease failure before ownership refusal",
             "owner.held.require_held()?", ("return Ok(())",)),
            ("a missing pin or partial share refuses even for Home",
             "(_, PartitionPin::Missing(_)) | (PartitionShare::Shard { .. }, PartitionPin::Whole) => {}",
             ("_ => return Ok(()),",)),
            (f"a SQL system-time cap keeps the partition's owner pin ({v})",
             "pin: self.pin,", ("pin: PartitionPin::Whole,",)),
            (f"a side-index scan of a partition requires the partition's owner pin before it reads sections ({v})",
             "if database.partitions().is_empty() {", ("if false {",)),
            (f"a side-index scan of a partition requires the partition's owner pin before it reads sections ({v})",
             "if database.basis().is_none() {", ("if false {",)),
            (f"a side-index scan of a partition requires the partition's owner pin before it reads sections ({v})",
             "partition.require_pinned(&scan.table.name.table)?;", ("", "partition.require_pinned(&scan.table.name.table).ok();")),
            ("a pin cannot replace the selected cut or relabel its read",
             "self.pin = pin;", ("self.read = relabel(self.read); self.pin = pin;",)),
            ("the filtered predecessor selects index declarations",
             'self.read.meta().definitions().index_declarations(self.index_basis())',
             ('self.read.meta().definitions().index_declarations(self.read.cut().basis)',)),
            ("the read validates the table incarnation before resolving its declaration",
             "self.read.meta().definitions().index_declaration(table, name, self.index_basis())",
             ("self.read.definition(table)?.side_indexes.get(name).cloned()",)),
            ("the admitted cut selects a live table and its exact ordered declaration",
             "let definition = self.definition(table, basis).filter(|definition| !definition.dropped)?;",
             ("let definition = self.definition(table, basis)?;",)),
            ('a side-index scan resolves its declaration from the pinned owner at the cut (SHARD-v2 ix-cut)',
             'partition.declaration(&scan.table.name.table, &claim.declaration_name)', ('partition.read().definition(&scan.table.name.table).and_then(|definition| definition.side_indexes.get(&claim.declaration_name)).cloned()',)),
            ("a placed text column's statistics are summed over every owner's places under one partition budget (SHARD-v2 ix-cut)",
             'let mut budget = epochs::PartitionBudget::new(RowAccess::All, place_count)',
             ('let mut budget = epochs::PartitionBudget::new(RowAccess::All, 0)',)),
            ("a placed text column's statistics are read from each pinned owner at the cut's version and time (SHARD-v2 ix-cut)",
             'cut.basis.version(), time, valid_at, budget.remaining(),',
             ('read.cut().basis.version(), time, valid_at, budget.remaining(),', 'cut.basis.version(), time, valid_at, usize::MAX,')),
            ("a placed text column's statistics require every owner's pin (SHARD-v2 ix-cut)",
             "ScanAdmission::require_table(&context.catalog, scan)?;", ("",)),
            ("a placed text column's statistics require every owner's pin (SHARD-v2 ix-cut)",
             "for owner in database.partitions() {", ("for owner in [first] {",)),
            ("every scan normalizes before filtering and uses the resident cap",
             "database.system_limit(snapshot.system_time_cap())", ("database.system_limit(None)",)),
            ("a scan refuses a table that its read did not open",
             "partition.read().check_opened(&scan.table.name.table)?;", ("",)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'else { return Ok(None); };\n            budget.spend(&published.epochs)?;',
             ('else { continue; };\n            budget.spend(&published.epochs)?;',)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'Ok(None) | Err(epochs::PartitionLimit) => {\n            for source in &sources {',
             ('Ok(None) | Err(epochs::PartitionLimit) => {\n            for source in sources.iter().take(1) {',)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'totals.accumulate(exact);', ('drop(exact);',)),
            ("the exact corpus counts all admitted places and each requested term in order",
             "length += i128::from(entry.summary.length);", ("length += 1;",)),
            ("the exact corpus counts all admitted places and each requested term in order",
             "let frequencies = terms.iter().map(|term|", ("let frequencies = terms.iter().rev().map(|term|",)),
            ("the exact corpus counts all admitted places and each requested term in order",
             "corpus_entries(section, source, TEXT_TERM, Some(term))", ("corpus_entries(section, source, TEXT_TERM, None)",)),
            ("each corpus scan uses every place with its own prefix and optional term",
             "let mut prefix = ordered_component(place);", ("let mut prefix = Vec::new();",)),
            ("each corpus scan uses every place with its own prefix and optional term",
             "source.places().iter().flat_map(move |place|", ("source.places().iter().take(1).flat_map(move |place|",)),
            ("each corpus scan uses every place with its own prefix and optional term",
             "source.bounds, now)", ("source.owner.read().bounds(), now)",)),
            ("the scorer uses the checked aggregate with its original terms and footprint",
             "score_step::are_counts(totals.documents, totals.length, &totals.frequencies)",
             ("score_step::are_counts(totals.documents, totals.length, &[])",)),
            ("the SQL exact corpus uses the owner's system window at the admitted cut and expands placed patterns exactly",
             "let system_limit = database.system_limit(read.snapshot().system_time_cap());",
             ("let system_limit = Some(owner.read().head().cut().system_time);",)),
            ("the SQL exact corpus uses the owner's system window at the admitted cut and expands placed patterns exactly",
             "&& first.snapshot().placement(table).is_home()", ("",)),
            ("a placed router read takes the routers of the pinned owner at the cut's time (SHARD-v2 ix-cut)",
             'self.partition.cut().timed()', ('read.cut().timed()',)),
            ("a vector read judges its calibration against the pinned cut's time (SHARD-v2 ix-cut)",
             'partition.partition.recorded_time() == Some(partition.bounds.system_time.lower())',
             ('read.cut().recorded_time == Some(partition.bounds.system_time.lower())',)),
            ("a side-index plug-in reads the version and the time of the pinned cut (SHARD-v2 ix-cut)",
             'self.partition.cut().basis.version()', ('self.partition.read().cut().basis.version()',)),
            ("a side-index plug-in reads the version and the time of the pinned cut (SHARD-v2 ix-cut)",
             'self.partition.cut().recorded_time', ('self.partition.read().cut().recorded_time',)),
            ("a search read judges expiry at the pinned cut's time (SHARD-v2 ix-cut)",
             'let now = partition.index_clock();', ('let now = partition.bounds.system_time.lower().0;',)),
            ("the index expiry clock uses the captured time or the scan's own lower bound",
             'self.partition.recorded_time().map(|time| time.0)', ('None',)),
            ("the index expiry clock uses the captured time or the scan's own lower bound",
             'self.bounds.system_time.lower().0', ('0',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_sql_sections_admit_canonical_places_and_keep_the_ranked_budget(self):
        for law, original, mutants in (
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "if owns_sql_place(partition, table, &place) {", ("if true {",)),
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "sql_step::check_place(class.is_home(), place.len())", ("sql_step::PlaceCheck::Home",)),
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "matches!(sql_place(snapshot.lineage_keys(), class, place), Place::At(_))", ("true",)),
            ("SQL opens the projection through the whole resident owner before repair",
             "partition.require_pinned(&key.table)?;", ("",)),
            ("SQL opens the projection through the whole resident owner before repair",
             "super::section_snapshot(partition.head(), &key.table)?", ("partition.snapshot()",)),
            ("a placed SQL scan uses the pinned time and keeps the statement cap",
             "let next = snapshot.system_time_cap().unwrap_or(head.system_time).min(cap);",
             ("let next = head.system_time.min(cap);", "let next = snapshot.system_time_cap().unwrap_or(head.system_time);",)),
            ("the SQL planner reads claims from the captured declarations",
             "self.partitions().iter().flat_map(Partition::index_declarations)",
             ("self.partitions().iter().flat_map(|partition| partition.snapshot().index_declarations().cloned())",)),
        ):
            self.check_rejected_replacements("sql-pinned-capture", law, original, mutants)

    def test_public_terminal_replay_uses_the_retained_database_and_pool(self):
        for original, replacement in (
            ("let LifecycleReadRequest { pool, read } = request;\n        if caller.in_pool(&pool, None) != CallerStep::Held {",
             "let LifecycleReadRequest { pool, read } = request;\n        if false {"),
        ):
            self.check_rejected_replacements(
                "terminal-split", "terminal replay checks pool scope and dispatches without a receipt",
                original, (replacement,),
            )
        for law, original, replacement in (
            ("terminal replay returns only a standing ended decision with verified evidence",
             "Standing::Live { .. } => Ok(TerminalReplay::NoDecision),",
             "Standing::Live { .. } => Ok(TerminalReplay::Gone),"),
            ("a new terminal order dispatches through LifecycleDesk",
             "self.check_terminal_hold(evidence.database == *db, evidence.retain_for)?;", "self.check_terminal_hold(true, evidence.retain_for)?;"),
            ("a subscription reports an end by its version, never by its log position",
             "position: Some(self.version(told(&cut)?)?), ..cut", "position: Some(told(&cut)?), ..cut"),
            ("a subscription reports an end by its version, never by its log position",
             "let through = self.cut(committed)?;", "let through = committed;"),
            ("a subscription reports an end by its version, never by its log position",
             "head.cut.map(|cut| self.cut(cut)).transpose()?", "head.cut"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_open_drop_fences_the_log_before_comparing_the_tip(self):
        for law, original, mutant in (
            ("an undisputed Drop takes over the open log only where no writer can park",
             "super::seats::take_log(&self.own, observed).await.map_err(MutationError::anomaly)?;", ""),
            ("takeover adopts a returning log and opens a writer otherwise",
             "log.log.adopt(id).await", "log.log.open_writer(id).await"),
            ("only quarantine or a last hot log admits a direct end from Hot",
             "} else if last {\n                EndRoute::LastHot", "} else if true {\n                EndRoute::LastHot"),
            ("an unsuspended scoped ledger order cannot cross a commit since opening",
             "!suspended && opened_at < tip", "!suspended && opened_at > tip"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (mutant,))

    def test_terminal_placement_preserves_the_observed_writer_and_departure(self):
        placement = "only a parked standing yields a parked place and a missing writer remains unseated"
        absent = "another node's writer is gone only by its exact advertisement, for the selected version and writer"
        for law, original, mutant in (
            (placement, "!observed.left(), observed.stage()", "true, observed.stage()"),
            (placement, "writer.as_ref() == Some(me)", "true"),
            (placement, "(Stand::Here, _) => Place::Here,", "(Stand::Here, _) => Place::Parked { version: observed.version() },"),
            (placement, "(Stand::Other, Some(writer)) => Place::Writer(writer),", "(Stand::Other, Some(_)) => Place::Here,"),
            (placement, "Place::Unseated { version: observed.version() }", "Place::Parked { version: observed.version() }"),
            (absent, "Departure::Moved(route) => Some(route.pool),", "Departure::Moved(_) => None,"),
            (absent, "Ok(Some((observed.version(), place)))", "Ok(Some((0, place)))"),
            (absent, "HotWriter::bound(&self.own.scope.db(db.0), &record.value, &state)", "None"),
            (absent, "if !absence.names(version, writer) { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (mutant,))

    def test_writer_takeover_checks_the_ledger_and_keeps_the_judged_standing(self):
        take = "takeover uses the writer core and tagged standing of the database inspected before opening"
        read = "a wake judges ledger evidence and permission against the same observed standing"
        ledger = "a seat asks for a lost entry and for one that cannot be read"
        evidence = "only a settled ledger refusal supplies evidence against opening"
        judge = "the seat rejects stale, ended or refused observations before inspecting and taking the log"
        for law, original, changes in (
            (read, "seat_run::begin(expected_version)", ("seat_run::begin(0)",)),
            (read, "observed.record.value.require_not_moving()?;", ("",)),
            (read, ".refusal(db, observed.life()).await;", (".lost_entry(db, observed.life()).await;",)),
            (read, "lost: seating_step::ledger_evidence(refusal),", ("lost: None,", "lost: refusal?,")),
            (read, "SealOver::admit(&self.me, observed.version(), observed.writer().map(|writer| writer.key), permit)", ("SealOver::admit(&self.me, observed.version(), None, permit)",)),
            (evidence, "Ok(Some(reason)) => Some(reason),", ("Ok(Some(_)) => None,",)),
            (judge, "if found.version != expected { return Next::Done(Err(Unfinished::Moved(found.version))); }", ("",)),
            (judge, "if found.ended { return Next::Done(Err(Unfinished::Ended)); }", ("",)),
            (judge, "(Some(why), _) => Next::Done(Err(Unfinished::Failed(why))),", ("(Some(_), Ok(over)) => go(expected, Act::Look(read), Stage::Looking(over)), (Some(why), Err(_)) => Next::Done(Err(Unfinished::Failed(why))),",)),
            (judge, "let out = go(expected, Act::Take { look, over }, Stage::Taking);", ("let out = go(expected, Act::Read, Stage::Reading);",)),
            (take, "if observed.log != LogPlace::Returning {", ("if false {",)),
            (take, "core.seat_lifecycle().look().await.inspect_err(|refused| self.report_damaged_root(db, refused))?;", ("",)),
            (take, "judged: observed.record, write, taken: Taken", ("judged: self.observe(observed.db).await?.ok_or_else(no_head)?.record, write, taken: Taken",)),
            (ledger, "None => self.unread_entry(db, life).await,", ("None => Ok(None),",)),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, changes)

    def test_terminal_successor_and_expected_time_keep_their_full_coordinates(self):
        for law, original, changes in (
            ("the terminal successor must match the position and optional time floor",
             "(Some(as_of), Some(time)) => as_of >= time,",
             ("(Some(_), Some(_)) => true,",)),
            ("only a confirmed fork admits the successor order",
             "ChildBirth::Unrecorded => return Err(decide::successor_unrecorded(successor)),", ("ChildBirth::Unrecorded => Ok(()),",)),
            ("terminal expected time compares the full options", "(_, _) => false,",
             ("(_, recorded) => recorded.is_none(),",)),
            ("a split ends its parent only while nothing after the cut was decided",
             "decided <= cut && cut <= head", ("decided <= head", "cut <= head")),
            ('a terminal seal judges the parked head at the cut it names, once no owner counter is owed',
             'if observed.version() != expected_version {', ("if false {",)),
            # A child of a split takes over no counter, so the parent's would be lost.
            ('a terminal seal judges the parked head at the cut it names, once no owner counter is owed',
             "if folded.owed_owner_counters != 0 {", ('if folded.forked && folded.owed_owner_counters != 0 {',)),
            # A mark that comes first leaves a database that can neither be resumed nor dropped.
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "if node_heads_w50_step::before_mark(waits_for_counters(&evidence), standing.is_relied_on())",
             ("if false", "if waits_for_counters(&evidence)")),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "Ok(Some(owed)) if seal_check_step::counters_block(refuses, owed) => Err(counters_pending(db)),", ("",)),
            # A failure that comes again would keep the database from its end for ever.
            ("the owed counters of a Drop are unknown only where nobody opens the head or the read can not pass",
             "Err(error) if !can_pass(&error) => {", ("Err(error) if false => {", "Err(error) => {")),
            ("the owed counters of a Drop are unknown only where nobody opens the head or the read can not pass",
             "if self.heads.never_opens(db, version, ledgers).await? { return Ok(None); }", ("",)),
            ("an ordered Drop waits for the owed counters until its owner gives them up",
             "=> !record.counters.abandoned,", ("=> true,",)),
            ("only a confirmed fork admits the successor order",
             " if forks_at(at, as_of, version.0, evidence.cut_time_micros) => {}",
             (" => {}",)),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "if node_heads_w41_step::stands_at(version, expected_version) => Ok(self.seats.park(db).await?.version),",
             ("if node_heads_w41_step::stands_at(version, expected_version) => Ok(version),",)),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "self.seats.park_selected(db, expected_version, &standing).await\n"
             "                .map(|parked| parked.version)",
             ("Ok(expected_version)",)),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "ReportPosition::cover(ending.writer_epoch(), successor)",
             ("ReportPosition::cover(ending.writer_epoch(), version)", "ReportPosition::cover(0, successor)")),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "let held = self.seats.held(db).is_some();", ("let held = false;",)),
            # A damaged entry would keep the Drop refused for as long as the writer is held, or an outage would end the head.
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "|| self.heads.never_parks(db, expected_version, ledgers, evidence).await.unwrap_or(false);",
             (";", "|| self.heads.never_parks(db, expected_version, ledgers, evidence).await.unwrap_or(true);")),
            # The statement would not count while this node holds the writer, or any outage would take the writer down.
            ("a held writer is given up only over a ledger that ends every park for good or with the order's statement",
             "Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Never(_)))",
             ("Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), false), LedgerWord::Never(_)))", "Ok(true)",
              "Ok(!matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Opens))")),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             ".ok_or_else(|| written_elsewhere(db))?", (".unwrap_or(Permit::Own)",)),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "if self.heads.needs_empty_epoch(db, expected_version, evidence, ledgers).await? {", ("if false {",)),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "let (_, epoch) = self.seats.seal_unopened", ("let (epoch, _) = self.seats.seal_unopened",)),
            # A key home that can be repaired would end a database, or an operator would have no way to its end.
            ("an undisputed Drop takes over the open log only where no writer can park",
             "match (ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), unread) {",
             ("match (ledger_word(unread_ledgers(unread.as_ref()), true), unread) {",
              "match (ledger_word(unread_ledgers(unread.as_ref()), false), unread) {")),
            ("an undisputed Drop takes over the open log only where no writer can park",
             "(LedgerWord::NotNow, Some(refused)) => Err(super::seats::counters_unread(observed.db, refused)),", ("(LedgerWord::NotNow, Some(_)) => Ok(None),",)),
            ("an order over a head that nobody can suspend ends only an epoch without a commit",
             "may_precede_commits(unparkable, suspended, record.origin.scope_epoch.is_some(), opened_at.0, tip.0)",
             ("may_precede_commits(unparkable, suspended, record.origin.scope_epoch.is_some(), tip.0, tip.0)", "false")),
            ("a listed entry under a mark at no position refuses every open unless it opens or is gone",
             "Err(error) => Some(unnumbered(issuer, position, error)),", ("Err(_) => None,", "Err(error) => Some(error),",)),
            ("the mark of an ended database is closed at no position only over a ledger that never had another one",
             "Some(MarkStanding::Open(mark)) => is_whole(Some(mark.erase), entries, told),", ("Some(MarkStanding::Open(_)) => true,",)),
            ("the mark of an ended database is closed at no position only over a ledger that never had another one",
             "self.reread(ended.database(), positions.len(), told).await?;",
             ("self.reread(ended.database(), positions.len(), retired.is_some()).await?;",)),
            ("only an entry that the mark counts and the ledger lacks is answered as lost",
             "Counted::First(_) | Counted::Retired => None,", ("_ => None,",)),
            # A restore undoes the lift of a hold. A decision over the head below it would end a database whose hold stands again.
            # An order whose restore was shown or given up looked at other holds than those that stand.
            ("only a confirmed drop create may answer with the proposed deadline",
             "Ok(Created::Theirs(existing)) => Ok(existing.value),", ("Ok(Created::Theirs(_)) => Ok(record.clone()),",)),
            ("only a confirmed drop create may answer with the proposed deadline",
             'Err(Unfinished::Unsettled) => Err(Anomaly::from_code(\n'
             '                rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} drop record outcome is unsettled"),\n'
             '            )),',
             ("Err(Unfinished::Unsettled) => Ok(record.clone()),",)),
            ("a drop record keeps the ordered head revision or the unbound basis with its caller origin",
             "Ordered { expected_version: u64 },", ("Ordered,",)),
            ("a drop record keeps the ordered head revision or the unbound basis with its caller origin",
             "origin, basis, counters: DropCounters::default(),",
             ("origin, basis: DropBasis::Unbound, counters: DropCounters::default(),",
              "origin: DropOrigin::default(), basis, counters: DropCounters::default(),")),
            ("only the one record of a restore that ended with the database may lie past its end",
             "end.saturating_add(u64::from(inquiry.over_restore))", ("end.saturating_add(1)", "u64::MAX")),
            ("a status over a ledger that lost an entry is refused, never answered as no erase",
             "None => lost_entry(store, &self.domain, self, issuer).await?.map_or(Ok(None), Err),", ("None => Ok(None),",)),
            ("an undisputed Drop takes over the open log only where no writer can park",
             "end_route(observed.stage(), observed.standing.is_quarantined(), unparkable.is_some())",
             ("end_route(observed.stage(), observed.standing.is_quarantined(), true)",)),
            ("a Drop ends the database on the record that it was judged over, at the end that its route read",
             "self.end_at(&observed, through, recorded(evidence, last_masking)).await",
             ("self.end_at(&self.expect(db, version).await?, through, recorded(evidence, last_masking)).await",)),
            ("a Drop ends the database on the record that it was judged over, at the end that its route read",
             "observed.parked_end().map_or(through.0, |end| end.last_masking)", ("0",)),
            ("a Drop ends the database on the record that it was judged over, at the end that its route read",
             "&observed.record, through.0, order", ("&observed.record, 0, order",)),
            ("an undisputed Drop takes over the open log only where no writer can park",
             "if order_may_precede_commits(&observed, unparkable, &evidence, tip) {", ("if false {",)),
            ("a cut with no batch time returns absence",
             "if !asked::has_predecessor_range(version.0) { return Ok(None); }\n    let head = with_batches(head).await?;",
             ("if !asked::has_predecessor_range(version.0) { return Err(unretained()); }\n    let head = with_batches(head).await?;",
              "if asked::has_predecessor_range(version.0) { return Ok(None); }\n    let head = with_batches(head).await?;")),
            ("the batch predecessor returns absence when no event was found",
             "for row in segment.ordered_events()? { last.meet(number(row.header.iid), || row.source.event())?; }",
             ("for row in segment.ordered_events()? { let _ = row; }",)),
            ("the batch predecessor returns absence when no event was found",
             "batch_upper_bound(target, file.first, file.key.through(), file.fork_cap).map(|upper| (number(upper), (upper, file)))",
             ("Some((number(target), (target, file)))",)),
            ("the batch predecessor returns absence when no event was found",
             "let mut files = Parts::of(files);",
             ("let mut files = Parts::of(Vec::new());",)),
            ("the batch predecessor returns absence when no event was found",
             "last.meet(number(event.iid), || Ok::<_, Anomaly>(event))?;",
             ("drop(event);",)),
            ("the batch predecessor returns absence when no event was found",
             "let Some(event) = last.into_row() else { return Ok(None); };",
             ("let Some(event) = last.into_row() else { return Err(unretained()); };",)),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, changes)

    def test_restore_marker_delivery_keeps_the_logical_versions(self):
        for law, original, mutant in (
            ("restore mark exposes only logical versions for cap and marker",
             "pub cap: Version,\n    pub at: Version,", "pub cap: Version,\n    pub at: u64,"),
        ):
            self.check_rejected_replacements("restore-mark-versions", law, original, (mutant,))

    def test_cold_restore_outcomes_keep_the_authenticated_marker_lsn(self):
        for law, original, mutant in (
            ("persisted restore evidence binds the checkpoint LSN to the signed marker's predecessor",
             "&& step::source_end(fields.marker_position.0) == Some(restore.through)", ""),
            ("persisted restore evidence binds the checkpoint LSN to the signed marker's predecessor",
             "step::source_end(fields.marker_position.0)", "step::source_end(fields.marker_version.0)"),
            ("persisted restore evidence binds the checkpoint LSN to the signed marker's predecessor",
             "Some(restore.through)", "Some(restore.at)"),
            ("initial restore and its retry report the authenticated marker LSN",
             "Told::Receipt(acts.restored_by(db, retry_digest, self.marker).await?)",
             "Told::Receipt(acts.restored_by(db, retry_digest, None).await?)"),
            ("initial restore and its retry report the authenticated marker LSN",
             "let marker_position = receipt.restored.as_ref().map(rtdb_cell_registers::records::RestoredCut::marker_lsn)",
             "let marker_position = receipt.restored.as_ref().map(|cut| Ok(rtdb_log::physical::Lsn(cut.mark.at)))"),
            ("the restored cut carries the checkpoint LSN to the adapter",
             "pub source_through: Lsn,", "pub source_through: u64,"),
            ("the restored cut carries the checkpoint LSN to the adapter",
             "self.source_through.next().ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, \"The log has no next position\"))",
             "Ok(self.source_through)"),
            ("the restored cut writes the physical checkpoint and the logical marker into their wire fields",
             "source_through: cut.source_through.0,", "source_through: cut.mark.at.0,"),
            ("the restored cut writes the physical checkpoint and the logical marker into their wire fields",
             "frame_cut_evidence(&packet(&cut.marker.sealed)?, opening.fields.marker_position)?",
             "frame_cut_evidence(&packet(&cut.marker.sealed)?, cut.source_through)?"),
        ):
            self.check_rejected_replacements("restore-receipt-coordinates", law, original, (mutant,))

    def test_terminal_and_lineage_use_the_selected_version_of_the_checked_root(self):
        for law, original, mutants in (
            ("a head birth takes the frontier only from the exact named root cut",
             "    Ok(Version(version))\n",
             ("    Ok(Version(fork.at))\n",)),
            ("the registered source binds the root cut before opening the logical frontier",
             "!ends_at(self.database.as_u128(), self.through.0, cut.database.as_u128(), cut.through.0)",
             ("cut.through != self.through", "cut.database != self.database")),
            ("the registered source binds the root cut before opening the logical frontier",
             "self.at_cut(image.basis.own().ok_or_else(unregistered)?)?;",
             ("",)),
            ("only a confirmed fork admits the successor order",
             "forks_at(at, as_of, version.0, evidence.cut_time_micros)",
             ("forks_at(at, as_of, at, evidence.cut_time_micros)",)),
            ("only a confirmed fork admits the successor order",
             "self.verify_published_successor(db, version, evidence, pools).await",
             ("self.verify_published_successor(db, Version(at.0), evidence, pools).await",)),
            ("only a confirmed fork admits the successor order",
             "point.cut.basis.version.0, point.time_micros(), evidence.cut_version.0, evidence.cut_time_micros,",
             ("point.cut.basis.version.0, evidence.cut_time_micros, evidence.cut_version.0, evidence.cut_time_micros,",)),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, mutants)

    def test_an_end_needs_the_seal_and_the_frame_of_its_cut_and_an_unopened_database_signs_one_first(self):
        kept = "a positive terminal cut excludes inherited versions and requires the packet of its exact parked end"
        ends = "a successor ends a database only at the parked end that its decision names"
        read = "a recorded End is read at the position that its decision names"
        for shell, law, original, mutants in (
            ("terminal-split", kept, "if terminal_step::head_matches(cut.0, 0) { return Ok(None); }", ("return Ok(None);",)),
            ("terminal-split", kept, "terminal_w50_step::inherited_prefix(cut.0, inherited.map(|version| version.0))", ("None",)),
            ("terminal-split", kept, "if !terminal_step::head_matches(recorded.0, cut.0) {", ("if false {",)),
            ("terminal-split", ends, "if end_position(decision) != through.0 {", ("if false {",)),
            ("terminal-split", ends, "self.end_at(&observed, through, EndingOrder::Successor(evidence)).await",
             ("self.end_at(&observed, Lsn(0), EndingOrder::Successor(evidence)).await",)),
            ("terminal-split", read, "Standing::Ended(decision) => Some(end_position(decision)),", ("Standing::Ended(_) => None,",)),
            ("terminal-successor", "a suspension or a terminal seal seats an unopened database once",
             "if !self.heads.is_unopened(db).await? { return Ok(version); }", ("return Ok(version);",)),
            ("terminal-successor", "an unopened live database lacks a parked receipt or inherits versions at position zero",
             "Ok(line.version(through)? != Version(0))", ("Ok(through.0 > 0)",)),
            ("terminal-successor", "an unopened live database lacks a parked receipt or inherits versions at position zero",
             "self.parked_receipt(db, through).await?.is_none()", ("true", "false")),
            ("terminal-successor", "an unopened live database lacks a parked receipt or inherits versions at position zero",
             "parking_step::opening_evidence(observed.standing.is_ended(), through.0)", ("parking_step::opening_evidence(false, through.0)",)),
            ("terminal-successor", "a parked terminal seal checks time and successor before ordering",
             "let opened = self.sign_birth(db, &tenancy, version).await?;", ("let opened = version;",)),
            ("terminal-successor", "a parked terminal seal checks time and successor before ordering",
             'if terminal_step::release_signer(prepared.is_err(), opened != version) { self.give_up_signer(db, &tenancy).await; }', ("",)),
            ("suspension", "suspend returns the original fence selected by the Park seal",
             "                self.give_up_signer(db, tenancy).await;\n                Told::GivenUp", ("                Told::GivenUp",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_terminal_time_uses_the_checked_recorded_position(self):
        for law, original, mutant in (
            ("a terminal timestamp is available only at the observed physical position",
             "self.record.value.parked_at(*through)", "self.record.value.parked_at(Lsn(0))"),
            ("terminal checks the restore time of the logical fork version against the requested cut",
             "self.line_at(&observed).await?.ok_or_else(no_head)?.version(at)?", "Version(at.0)"),
            ("terminal checks the restore time of the logical fork version against the requested cut",
             "terminal_step::witnessed(Some(head.0), evidence.cut_version.0)",
             "terminal_step::witnessed(Some(evidence.cut_version.0), evidence.cut_version.0)"),
            ("terminal checks the restore time of the logical fork version against the requested cut",
             "reader.restore_cap_time(version).await?", "reader.restore_cap_time(Version(at.0)).await?"),
            ("terminal checks the restore time of the logical fork version against the requested cut",
             "expected_time_holds(evidence.cut_time_micros, recorded)", "true"),
            ("cell's cut time takes a logical version",
             "cut_time(&self, db: Db, version: Version)", "cut_time(&self, db: Db, version: u64)"),
            ("writer's restore time port carries a logical version",
             "RestoreCapTime { version: Version, reply: Reply<Option<Timestamp>> }",
             "RestoreCapTime { version: u64, reply: Reply<Option<Timestamp>> }"),
        ):
            self.check_rejected_replacements("terminal-cut-time", law, original, (mutant,))

    def test_heads_reports_the_time_of_the_observed_parked_end(self):
        law = "Heads delivers the cut time from the same head observation"
        self.check_rejected_replacements("terminal-successor", law,
            "time_micros: observed.parked_end().and_then(|end| end.time_micros),", ("time_micros: None,",))
        self.check_rejected_replacements("terminal-successor", law,
            "let position = observed.position(&log).await?.0;", ("let position = observed.version();",))

    def test_terminal_restore_marker_agrees_with_heads(self):
        for law, original, replacement in (
            ("the writer resolves cut time through the surviving Home history",
             "surviving_data_time(self.database.require_prefix()?.transactions.head(), &self.database.buffers, version).await",
             "Ok(None)"),
            ("a restore marker supplies its cap time before any older data batch",
             "partition_point(|link| link.marker > version)", "partition_point(|link| link.marker >= version)"),
            ("a restore marker supplies its cap time before any older data batch",
             "trailing_time(current.basis.version(), restore.map(|link| link.marker), committed_before, below_root)",
             "trailing_time(current.basis.version(), None, committed_before, below_root)"),
            ("a restore marker supplies its cap time before any older data batch",
             "TrailingTime::Restore => Some(restore.and_then(|link| link.cap_time)),",
             "TrailingTime::Restore => Some(restore.and_then(|link| link.marker_commit)),"),
            ("a restore marker supplies its cap time before any older data batch",
             "head.meta.starts_below_root(current.basis.version())", "false"),
            ("the shared restore cap function resolves scoped cut time before awake cap",
             "crate::basis::restored_at::cap_time(cap_micros, scope_change.map(|scope| scope.cut_time_micros))", "None"),
            ("the shared restore cap function resolves scoped cut time before awake cap",
             "scope_change.map(|scope| scope.cut_time_micros)", "None"),
            ("the writer resolves the restore cap at the version of the parked root",
             "let time = self.database.fork_history().restore_cap_time(version).await?;", "let time = Some(root.root_publish.t_through);"),
            ("the writer resolves the restore cap at the version of the parked root",
             "time_micros: time.map(|time| time.0)", "time_micros: None"),
            ("the cell commits the parked version and cap time with the receipt and frame at that end",
             "time_micros: parked.end.time_micros", "time_micros: None"),
            ("the cell commits the parked version and cap time with the receipt and frame at that end",
             "self.frame_at(db, Lsn(end.through))", "self.frame_at(db, Lsn(0))"),
            ("the cell commits the parked version and cap time with the receipt and frame at that end",
             "self.commit_park(db, &judged, epoch, end, &change)", "self.commit_park(db, &judged, epoch, prior, &change)"),
            ("the standing edit binds the parked end to its writer and rechecks the standing on retry",
             "Ending { epoch: WriterEpoch(epoch), end, next }", "Ending { epoch: WriterEpoch(0), end, next }"),
            ("the standing edit binds the parked end to its writer and rechecks the standing on retry",
             "self.require_park_retry(db, &now.value, &judged.value, epoch, change)?;", ""),
            ("a move uses the standing and cut observed after parking",
             "self.park(db).await?;", ""),
            ("a move uses the standing and cut observed after parking",
             "order_of(guard, through.0)", "order_of(guard, 0)"),
            ("the scoped rewind records the resolved cut time and checks it on retry",
             "cut_time_micros: recorded.map(|time| time.0)", "cut_time_micros: Some(point.cap.0)"),
            ("the scoped rewind records the resolved cut time and checks it on retry",
             "scope_change: restore.scope_change.clone()", "scope_change: None"),
            ("the scoped rewind records the resolved cut time and checks it on retry",
             "if recorded.answers(to)", "if true"),
            ("the scoped rewind records the resolved cut time and checks it on retry",
             "plan_step::cut_time_agrees(to.time_micros, scope.cut_time_micros)", "true"),
            ("the scoped rewind records the resolved cut time and checks it on retry",
             "RecordedRestore::decode(&bytes, options.database, retry,", "RecordedRestore::decode(&bytes, options.database, [0; 32],"),
            ("the cell returns the restore marker only after parking the scoped writer",
             "self.cut_time(db, Version(target.position)).await?", "None"),
            ("the cell returns the restore marker only after parking the scoped writer",
             "admitted.covers(database, ends, last_commit.0)", "true"),
            ("the cell returns the restore marker only after parking the scoped writer",
             "recorded.marker_position()", "Ok(Lsn(target.position))"),
            ("the cell returns the restore marker only after parking the scoped writer",
             "Ok(_) => self.park(db).await,", "Ok(_) => return Ok(SealOutcome::Sealed { version, lsn: 0, writer_epoch: epoch }),"),
            ("the cell returns the restore marker only after parking the scoped writer",
             "version: parked.version, lsn: marker.0", "version: parked.version, lsn: parked.lsn"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))

    def test_a_discard_keeps_only_whether_its_fork_has_a_filter(self):
        for law, original, mutant in (
            ("a stored fork source carries only its parent and the terminal cut",
             "pub struct ForkSource {\n    pub parent: Db,", "pub struct ForkSource {\n    pub parent: Db,\n    pub filter: Vec<u8>,"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_restore_floors_bind_the_database_and_the_committed_birth(self):
        for law, original, replacement in (
            ("the floor in force comes from the current database standing",
             "self.standing().await.map(|standing| floor_of(&standing))", "Ok(RestorableFloor::default())"),
            ("the birth record occupies the first physical log position",
             "pub const BIRTH: u64 = 1;", "pub const BIRTH: u64 = 0;"),
            ("rewind opens the birth frame from the database’s retained or archived packet",
             "self.kept.holding(BIRTH)", "self.kept.holding(Lsn(0))"),
            ("rewind opens the birth frame from the database’s retained or archived packet",
             "self.archive(log).birth().await", "Ok(None)"),
            ("archived birth requires a genesis packet verified for the owning database",
             "packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)", "Ok(())"),
            ("archived birth requires a genesis packet verified for the owning database",
             "self.verified(&packet)?;", ""),
            ("archived birth requires a genesis packet verified for the owning database",
             "error.code.is(&rtdb_unit_contract::error::MISSING_OBJECT), error", "true, error"),
            ("archived birth requires a genesis packet verified for the owning database",
             "packet.database().uuid().as_u128(), self.database.as_u128()", "self.database.as_u128(), self.database.as_u128()"),
            ("archived birth requires a genesis packet verified for the owning database",
             "packet.frames().first().map(header).transpose()?.is_some_and(|header| header.is_genesis())", "true"),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             ".birth(self.database.log().as_ref()).await?.ok_or_else(birth_evidence_missing)?",
             ".birth(self.database.log().as_ref()).await?.unwrap()"),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "forked(&packet)?.ok_or_else(invalid_restore)?", "forked(&packet)?.unwrap()"),
            ("rewind uses the standing floor or the authenticated inherited floor",
             "self.loss_floor(predecessor).await?", "floor"),
            ("restore compares the predecessor with the selected imported image",
             "fork.open_import(BIRTH.0, place).is_some()", "true"),
            ("restore compares the predecessor with the selected imported image",
             "imported.owner == database", "true"),
            ("rewind uses inherited proof only at the floor and exact above it",
             "packet.frame(view.cut_lsn(target)?)", "packet.frame(packet.last())"),
            ("rewind uses inherited proof only at the floor and exact above it",
             "CutEvidence::BirthMissing => return Err(missing_restore_evidence()),", "CutEvidence::BirthMissing => None,"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "succeeds: lost.0 == predecessor,", "succeeds: true,"),
            ("a fork that never woke takes its floor only from the birth root that its head stands on",
             "opened.meta.birth_edge() == installed.birth_edge() && opened.meta.lineage_id() == installed.lineage_id();", "opened.meta.birth_edge() == installed.birth_edge();"),
            ("a fork that never woke takes its floor only from the birth root that its head stands on",
             "installed.is_some_and(|root| root.matches(&birth.image().root))", "true"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))

    def test_floor_evidence_follows_the_observed_birth_through_the_adapter(self):
        for law, original, replacement in (
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "observed.record.value.birth()", "None"),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "history.archive(log, observed.db).birth().await", "Ok(None)"),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "packet.database() == DatabaseId::from(observed.db.0)", "true"),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "packet.verify(log.log.as_ref()).map_err(StorageRefusal::anomaly)?;", ""),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "DatabaseId::from(observed.db.0), BIRTH, BIRTH", "DatabaseId::from(observed.db.0), Lsn(2), Lsn(2)"),
            ("a committed owned floor precedes the inherited evidence",
             "if let Some((at, packet)) = raised_floor(log, observed, history).await?", "if let Some((at, packet)) = None"),
            ("a committed owned floor precedes the inherited evidence",
             "BirthEvidence::Unavailable => Err(floor_unavailable())", "BirthEvidence::Unavailable => Ok(FloorEvidence::Genesis(None))"),
            ("a committed owned floor precedes the inherited evidence",
             "root.cursor().through().0, matches!(image.basis, RootBasis::Empty)", "0, true"),
            ("both restore readers bind the payload to the actual exact frame",
             "seal_evidence_step::read_floor(evidence, floor.exact_frame.as_ref())", "seal_evidence_step::read_floor(evidence, None)"),
            ("both restore readers bind the payload to the actual exact frame",
             "facts.home_version(&opened.opening)? != version", "false"),
            ("both restore readers bind the payload to the actual exact frame",
             "verify_fork_floor(database_id, start.position, start.time_micros, proof)?;", ""),
            ("both restore readers bind the payload to the actual exact frame",
             "birth.child().0.as_slice() == database_id, born, position, born_at, time_micros", "true, born, position, born_at, born_at"),
            ("the reported inherited cut comes from its own evidence",
             "evidence: Some(evidence), exact_frame }", "evidence: Some(evidence), exact_frame: None }"),
            ("the reported inherited cut comes from its own evidence",
             "cut.cut.basis.version().0, cut.time_micros()", "packet.first().0, None"),
            ("the reported inherited cut comes from its own evidence",
             "exact_frame(&packet, at)?", "exact_frame(&packet, packet.last())?"),
            ("head validation requires a floor and checks the inherited proof",
             "seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| &birth == fork)", "true"),
            ("head validation requires a floor and checks the inherited proof",
             "directory_step::opening_reaches(made_at.0, at)", "directory_step::opening_reaches(at, at)"),
            ("head validation requires a floor and checks the inherited proof",
             "restorable_floor(head.cut, head.floor, facts)?;", ""),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))

    def test_the_first_seat_records_the_loss_birth_from_the_opened_root(self):
        for law, original, replacement in (
            ("waking a cold head passes its declared loss birth into seat acquisition",
             "opening: Opening { seat, birth: opened.birth },", "opening: Opening { seat, birth: None },"),
            ("waking a cold head passes its declared loss birth into seat acquisition",
             "self.records.seat_resumed(&self.cell, prior, opening).await", "self.records.seat_writer(&self.cell, prior, opening).await"),
            ("an unwritten loss root binds its predecessor and terms to the child's genesis",
             "lost: lost.into(), start: LossStart::Empty", "lost: child.into(), start: LossStart::Empty"),
            ("an unwritten loss root binds its predecessor and terms to the child's genesis",
             "let predecessor = imported.predecessor();", "let predecessor = self.options.database;"),
            ("an unwritten loss root binds its predecessor and terms to the child's genesis",
             "point, rtdb_log::root_digest(&cold.encode()?)", "point, [0; 32]"),
            ("the opened writer returns the applied packet for the first record of its lease",
             "let bears = first.is_some();", "let bears = false;"),
            ("the opened writer returns the applied packet for the first record of its lease",
             "applied_packet(Lsn(seat_step::birth_position(lease.through.0)))", "applied_packet(lease.through)"),
            ("a seat keeps the recorded birth or encodes the one from its opening",
             "WriterBirth::FromOpening => opening.birth_bytes()?", "WriterBirth::FromOpening => None"),
            ("a seat keeps the recorded birth or encodes the one from its opening",
             "WriterBirth::Keep(packet) => Some(packet.clone())", "WriterBirth::Keep(packet) => opening.birth_bytes()?"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))

    def test_scoped_loss_and_fork_floors_read_the_destination_observation(self):
        for law, original, replacement in (
            ("disposal never drops a forked genesis without a durable birth copy",
             "AccountedHistory::read(store, &options.domain, options.database, through).await?",
             "AccountedHistory::read(store, &options.domain, options.database, BIRTH).await?"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "records.retire_through(log, basis, &accounted).await",
             "log.admin().trim(basis.cursor(), basis.digest()).await"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "archive_prefix::archive_range(BIRTH, through)",
             "archive_prefix::archive_range(through, through)"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))
        for law, original, replacement in (
            ("only the first seat says that a birth names no lost database",
             "    pub fn now() -> Self { Self(draw()) }\n}\n",
             "    pub fn now() -> Self { Self(draw()) }\n}\nfn unasked() -> Linked { Linked::no_loss() }"),
            ("production seals a decided head only through the seat, which takes the evidence of the link",
             "    pub async fn readable_window(&self, database: Uuid, root: &DurableRoot) -> Result<Duration> {",
             "    pub async fn seal_unasked(&self, decided: &Versioned<Head>) -> WriteResult<Sealed> {\n"
             "        self.seal_hot_decided(decided).await\n"
             "    }\n"
             "\n"
             "    pub async fn readable_window(&self, database: Uuid, root: &DurableRoot) -> Result<Duration> {"),
            ("the pool heads seal a decided head only in their tests",
             "fn terminal_unsettled() -> Anomaly {",
             "async fn seal_unasked(log: &DatabaseLog, head: &Versioned<Head>) { let _ = log.seal_hot_decided(head).await; }\n\n"
             "fn terminal_unsettled() -> Anomaly {"),
        ):
            self.check_forbidden_replacements("terminal-successor", law, original, (replacement,))

    def test_inherited_rewind_uses_the_reported_floor_and_persisted_proof(self):
        inherited_floor = ("return Ok(RestorableFloor::default());\n        }\n"
                           "        let position = head.meta.first_surviving_version(Version(position)).0;")
        for law, original, replacement in (
            ("every successful head reports its floor", "restorable_floor: Some(floor),",
             "restorable_floor: if matches!(&floor.evidence, Some(proto::restorable_floor::Evidence::ForkBirth(_))) "
             "{ None } else { Some(floor) },"),
            ("parking cannot raise the annex from inside the inherited prefix",
             "self.stream.version(Lsn(0))?.0, inherited)", "0, inherited)"),
            ("parking cannot raise the annex from inside the inherited prefix", inherited_floor,
             inherited_floor.replace("return Ok(RestorableFloor::default());",
                                     "position = head.meta.birth_edge().unwrap().through.0.saturating_add(1);")),
            ("rewind retirement is strictly below the observed floor", "self.open_restore_basis(floor, BasisRequest::Exact(target)).await?",
             "self.open_restore_basis(RestorableFloor::default(), BasisRequest::Exact(target)).await?"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "own: fork.child() == self.database.db_log.database_id(),", "own: true,"),
            ("the standing records the physical predecessor and marker of this retry",
             "source_through: Lsn(step::source_end(at.0).ok_or_else(invalid_restore)?),", "source_through: at,"),
            ("the standing records the physical predecessor and marker of this retry",
             "frame: at,", "frame: Lsn(restore.at),"),
            ("restore replay checks cut proof and lineage before applying the fold",
             "crate::restore_proof::proves_restore(&entry.sections, log.map(|view| view.log))?", "true"),
            ("restore replay checks cut proof and lineage before applying the fold",
             "if !proven { return Err(invalid(\"A restore frame disagrees with its scope or cut\")); }", ""),
            ("restore replay checks cut proof and lineage before applying the fold",
             "|| !place.agrees() || !matches_basis", ""),
            ("the public receipt carries the checked cut proof and original marker without substituting a version for the source position",
             "source_through: rtdb_storage_encoding::coord::Lsn(restore.through),", "source_through: rtdb_storage_encoding::coord::Lsn(restore.at),"),
            ("the public receipt carries the checked cut proof and original marker without substituting a version for the source position",
             "sealed_restore: recorded.sealed_restore,", "sealed_restore: Vec::new(),"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))

    def test_inherited_rewind_cannot_reset_the_birth_edge_caps_or_erasure_state(self):
        law = "rewind keeps the existing birth edge caps and erasure state"
        self.check_rejected_replacements(
            "inherited-restore", law, ("let mut next = self.clone();\n"
                                       "        next.index_mut().restore_in_place(restore, head.basis)?;"),
            (("let mut next = self.clone();\n"
              "        next.index_mut().erasure = Default::default();\n"
              "        next.index_mut().restore_in_place(restore, head.basis)?;"), ("let mut next = DbHead::genesis(head.basis.database_id());\n"
              "        next.index_mut().restore_in_place(restore, head.basis)?;"),),
        )
        self.check_rejected_replacements(
            "inherited-restore", law, ("self.record_restore(restore);\n"
                                       "        self.caps.add_restore(ForkCap { at, position, system_time: cap, valid_time: None });"),
            (("self.edge = None;\n"
              "        self.record_restore(restore);\n"
              "        self.caps.add_restore(ForkCap { at, position, system_time: cap, valid_time: None });"), ("self.record_restore(restore);\n"
              "        self.caps = Caps::default();"),),
        )
        self.check_rejected_replacements(
            "inherited-restore", law,
            "row_addresses.rewind(rtdb_storage_encoding::coord::Version(position));",
            ("",),
        )
        self.check_rejected_replacements(
            "inherited-restore", law,
            ".restore(restore)?;\n        definitions.restore(position, changed);\n        global_generations.rewind(rtdb_storage_encoding::coord::Version(position));\n        owner_counters.rewind(rtdb_storage_encoding::coord::Version(position));",
            (".restore(restore)?;\n        definitions.restore(position, changed);\n        global_generations.rewind(rtdb_storage_encoding::coord::Version(position));\n        owner_counters.rewind(rtdb_storage_encoding::coord::Version(at));",),
        )

    def test_r79_restore_checks_the_opened_marker_and_both_signed_cuts(self):
        required = json.loads((RULES / "r79-restore-certificate.json").read_text())["requires"]
        self.assertIn("frame-commitment", required)
        self.assertIn("restore-receipt-coordinates", required)
        for original, mutants in (
            ("    source < marker && root_bytes == 32 && same_place && same_frame\n}",
             ("    source <= marker && root_bytes == 32 && same_place && same_frame\n}",
              "    source + 1 == marker && root_bytes == 32 && same_place && same_frame\n}",
              "    source < marker && same_place && same_frame\n}")),
            ("signed.1 == at && signed.1 == restored.1", ("signed.0 == at && signed.1 == restored.1",)),
            ("same_time(signed.2, marker.1)", ("true",)),
        ):
            self.check_rejected_replacements(
                "r79-restore-certificate",
                "the marker follows the source in log positions and binds both cuts to the signed versions and time",
                original, mutants,
            )

    def test_split_children_require_their_reserved_fork_at_the_exact_cut(self):
        for law, original, replacement in (
            ("a terminal receipt resolves evidence only at its exact predecessor and refuses a missing row",
             "self.terminal_evidence_key(cell, db, predecessor)?", "self.terminal_evidence_key(cell, db, end_version)?"),
            ("a shared catalog preserves its owner and is judged against the named parent",
             "image.owner == self.parent", "true"),
            ("a shared catalog preserves its owner and is judged against the named parent",
             "self.shared.as_ref().map(|image| image.owner).unwrap_or(self.parent)", "self.parent"),
        ):
            self.check_rejected_replacements("terminal-split", law, original, (replacement,))

    def test_terminal_retention_does_not_allow_disposal_or_folding_or_skip_an_erase(self):
        for law, original, changes in (
            ("held disposal defers before releasing or retiring roots",
             "return match collector.settle_issuer(ended, &order).await {",
             ("let _ = match collector.settle_issuer(ended, &order).await {",)),
            ("only a witnessed lower bound reaching the deadline releases disposal",
             "Some(lower) if lower >= until => None,", ("Some(lower) if lower + 1 >= until => None,",)),
            ("an erase timer runs the erase pass regardless of lifecycle",
             "Ok(if self.work.erase(db).await? { FireOutcome::Done } else { FireOutcome::NotYet })",
             ("if !held { self.work.erase(db).await?; }\n                Ok(FireOutcome::Done)",
              "self.work.erase(db).await?;\n                Ok(FireOutcome::Done)")),
            ("a collect timer runs the collection pass regardless of lifecycle",
             "DuePurpose::Collect { .. } => {\n                let collected = self.work.collect(db).await?;",
             ("DuePurpose::Collect { .. } => {\n"
              "                let HeadFireState::Hot = self.classify_head(db).await? else { return Ok(FireOutcome::Superseded) };\n"
              "                let collected = self.work.collect(db).await?;",)),
            ("the predicate job completes from the exact retained terminal root",
             "databases_step::retains_root(held_until, end_position(&decision), through)",
             ("databases_step::retains_root(held_until, through, through)", "databases_step::retains_root(Some(0), end_position(&decision), through)")),
            ("the serving tier caps a hold before ordering the end",
             "self.check_terminal_hold(evidence.database == *db, evidence.retain_for)?;",
             ("", "self.check_terminal_hold(evidence.database == *db, evidence.retain_for.saturating_add(1))?;")),
        ):
            self.check_rejected_replacements("terminal-disposal", law, original, changes)

    def test_fence_recovery_peer_rechecks_absence_and_ledger_marks(self):
        for law, original, mutant in (
            ("only cell control can relay recovery work to a pool (R84 Appendix F R1)",
             "Request::PartnerRecovery(_) => Asks::Recovery,",
             "Request::PartnerRecovery(_) => Asks::Read,"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_named_writer_absence_needs_its_bound_exact_key(self):
        for law, original, mutant in (
            ("a writing log and the standing seat name the exact advertisement to read (PC-D37 N1)",
             "let rtdb_log::State::Writing(_) = state else { return None };", ""),
            ("a writing log and the standing seat name the exact advertisement to read (PC-D37 N1)",
             "records.read_member_settled(pool, &subject.node)", "records.read_member_settled(pool, &other)"),
            ("a writing log and the standing seat name the exact advertisement to read (PC-D37 N1)",
             "record.writer_key() == Some(subject.writer)", "true"),
            ("a named writer's absence settles only from its own advertisement key strictly before both deadlines (PC-D37 R1)",
             "if settle_by.expired() { return NamedWriter::Unknown; }", ""),
            ("a named writer's absence settles only from its own advertisement key strictly before both deadlines (PC-D37 R1)",
             "let settle_by = deadline.capped(rtdb_cell_registers::records::MEMBER_READ_WITHIN);",
             "let settle_by = DispatchBudget::within(clock, rtdb_cell_registers::records::MEMBER_READ_WITHIN);"),
            ("a matching lease live at read start defeats the negative and an unsettled read is unknown (PC-D37 R1)",
             "exact_negative(advertised, read_start)", "exact_negative(advertised, rtdb_cell_registers::timing::wall_millis(wall))"),
            ("an exact member miss counts only under the provider's tagged-absence guarantee",
             "member.is_none() && self.store.space().certifies_tagged_absence()", "member.is_none()"),
            ("a wake seals over another node's writer only for the exact predecessor its absence names (PC-D37 slice 3)",
             "Self::UnpublishedChild { version } => Permit::Unborn { version: *version },",
             "Self::UnpublishedChild { version } => Permit::Absent { version: *version, writer: [0; 32] },"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "taken.inspect_err(|refused| report_contradicted_log(observed.db, refused))", "taken"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "let writer = self.take(&observed).await?;",
             "let writer = take_log(&self.own, &observed).await.map_err(MutationError::anomaly)?;"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "self.databases.opener().admit_write().await?;", ""),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "take_log(&self.own, observed).await.map_err(MutationError::anomaly)",
             "self.own.log.open_writer(DatabaseId::from(observed.db.0)).await.map_err(MutationError::anomaly)"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "log.log.adopt(id).await", "log.log.open_writer(id).await"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "log.log.open_writer(id).await", "log.log.adopt(id).await"),
            ("a takeover reports a log that contradicts itself before it answers the refusal",
             "matches!(refused, MutationError::Refused(StorageRefusal::IntegrityFault))",
             "matches!(refused, MutationError::Refused(StorageRefusal::Fenced))"),
            ("a settled absence permits a seal over exactly the version and writer it names",
             "Self::Absent { version: absence.subject().version(), writer: absence.subject().writer() }",
             "Self::Unborn { version: absence.subject().version() }"),
            ("the wake compares the absence against the head version it located",
             "decide::wake(&place, version, permit)", "decide::wake(&place, version, Permit::Unborn { version })"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_wakes_query_the_writer_of_the_observed_log(self):
        demand = "a demand wake fences another node's writer only on its settled exact absence (PC-D37 slice 3)"
        timer = "the awake timer fences another node's writer only on its settled exact absence and retries an unresolved one (PC-D37 slice 3)"
        for law, original, mutant in (
            (demand, "budget.run(self.seats.observe(db)).await", "Some(self.seats.observe(db).await)"),
            (demand, "if handed_off_to(observed.writer(), self.seats.me()).is_none() { return WakeBasis::Ordinary; }", ""),
            (demand, "hot_writer(self.log(), &observed)", "None"),
            (demand, "NamedWriter::Live | NamedWriter::Unknown => WakeBasis::Ordinary,",
             "NamedWriter::Live => WakeBasis::Ordinary,\n            NamedWriter::Unknown => WakeBasis::Reevaluate,"),
            (timer, "&State::Writing(*generation)", "&State::Closed { through: rtdb_storage_encoding::coord::Lsn(0) }"),
            (timer, "let Some(subject) = hot_writer(&self.log, &observed) else { return Ok(None) };",
             "let Some(subject) = hot_writer(&self.log, &observed) else { return Ok(Some(AwakeAct::Ask)) };"),
            (timer, "Awake::Wake(absence) => AwakeAct::Wake(WakeBasis::Absent(absence)),",
             "Awake::Wake(absence) => AwakeAct::Wake(WakeBasis::Reevaluate),"),
            (timer, "NamedWriter::Unknown => WriterEvidence::Unknown,", "NamedWriter::Unknown => WriterEvidence::Live,"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_tenure_fences_gate_both_arms_at_the_same_ordered_predecessor(self):
        for law, original, mutant in (
            ("the expected incarnation precedes the submit judge (R84 F2)",
             'incarnation_matches(view.meta(), adapter.expected_incarnation)',
             'incarnation_matches(view.meta(), None)'),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_fence_writes_need_write_over_every_label(self):
        for law, original in (
            ('a global and a counter settlement need the right to every row before the submit judge', "!submit.admits_unlabelled_writes(visibility)"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, ("false",))

    def test_retained_submit_precedes_fresh_fence_admission(self):
        self.check_rejected_replacements(
            "tenure-fences", 'every retained keyed Submit reaches exact receipt comparison before fresh admission (F1)',
            "            Slot::Taken(stored) => {\n                return adapter_resolve::retry_adapter",
            ('            Slot::Taken(stored) if request.anchor.is_none() => {\n'
             '                return adapter_resolve::retry_adapter',),
        )

    def test_tenure_fence_census_is_frozen_complete_and_disposed_once(self):
        for law, original, mutants in (
            ("the operator listener hands each call the operator its handshake proved",
             'actor: operator_actor(&certified)', ('unchecked',)),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, mutants)

    def test_native_refusal_before_lookup_leaves_the_key_uncompared(self):
        self.check_rejected_replacements(
            "native-before-lookup", "a refusal before lookup preserves the reason and leaves the key uncompared",
            "Err(reason) => Err((reason, Key::Uncompared)),",
            ("Err(reason) => Err((reason, Key::Compared)),",),
        )

    def test_native_transact_keeps_prior_use_after_refusing_a_reply(self):
        law = "native attachment refusal after an ordered receipt keeps prior use indeterminate"
        self.check_rejected_replacements(
            "scoped-delivery", law, "session_access::before_lookup(self.admitted_write(request))",
            ("self.admitted_write(request).map_err(|error| (error, Key::Compared))",),
        )
        self.check_rejected_replacements(
            "scoped-delivery", law,
            ".transact(request, visibility, ports.cancellation).await?;\n        confirm_transact_reply(receipt, || self.check_still_attached())",
            (".transact(request, visibility, ports.cancellation).await?;\n        Ok(receipt)",),
        )
        self.check_rejected_replacements(
            "scoped-delivery", law, "admission_step::release_receipt(receipt, check_attachment()).map_err(WriteEnd::behind)",
            ("admission_step::release_receipt(receipt, Ok(())).map_err(WriteEnd::behind)",
             "admission_step::release_receipt(receipt, check_attachment()).map_err(WriteEnd::answered)", "Ok(receipt)"),
        )
        self.check_rejected_replacements(
            "scoped-delivery", "receipt release returns the original receipt on success and the attachment error on refusal",
            "Ok(()) => Ok(receipt),\n        Err(reason) => Err(reason),", ("Ok(()) => Ok(receipt),\n        Err(_) => Ok(receipt),",),
        )

    def test_a_role_lease_samples_one_fresh_snapshot(self):
        law = "one fresh snapshot supplies both register versions and the cutoff of a role lease"
        for original, replacement in (
            ("Ok((policy.versions(), fresh))", "Ok((self.versions(), fresh))"),
            ("let fresh = until.min(deadline);", "let fresh = until;"),
            ("lease_live(upper.as_micros(), expires.as_micros(), sample < fresh, separate)",
             "lease_live(upper.as_micros(), i64::MAX, sample < fresh, separate)"),
            ("lease_live(upper.as_micros(), expires.as_micros(), sample < fresh, separate)",
             "lease_live(upper.as_micros(), expires.as_micros(), sample <= fresh, separate)"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_private_handoff_requires_the_authenticated_predecessor_at_its_revision(self):
        for law, original, replacement in (
            ("a handed permit requires the predecessor revision and writer even for a local successor",
             "*at == version && same_key(hot, writer)", "same_key(hot, writer)"),
            ("a handed permit requires the predecessor revision and writer even for a local successor",
             "*at == version && same_key(hot, writer)", "*at == version"),
            ("a handed permit requires the predecessor revision and writer even for a local successor",
             "None => !handed,", "None => true,"),
            ("a handed permit requires the predecessor revision and writer even for a local successor",
             "(!handed && same_key(writer, me))", "same_key(writer, me)"),
            ("handoff requires the authenticated source writer in the same pool",
             "Asks::Handoff { by_writer: peer_w50_step::source_writer(&peer.key, last_writer) },",
             "Asks::Handoff { by_writer: true },"),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_handoff_withdraws_only_the_expected_tenure(self):
        law = "a move releases the matching tenure after withdrawal and hands it over only on success"
        for original, replacement in (
            ("target.expected().unwrap_or(seated.writer_epoch())", "seated.writer_epoch()"),
            ("seated.writer_epoch() == epoch", "true"),
            ("self.names_tenure(&observed, &seated.seat).is_some_and(|serving| serving.holds(epoch))", "true"),
            ("Handed { version: observed.version(), last_writer: self.me }", "Handed { version: epoch, last_writer: self.me }"),
            ("let stopped = seated.seat.withdraw().await;", "let stopped = Ok(());"),
            ("stopped.map_err(Anomaly::with_prior_use_unknown)?;", ""),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_a_seat_without_its_key_moves_only_on_a_proof(self):
        for law, original, replacement in (
            ("a database moves for want of a key only on the proof of the node it goes to",
             "(KeyAct::Move, Ok(proof)) => {", "(_, Ok(proof)) => {"),
            ("a database moves for want of a key only on the proof of the node it goes to",
             "let unread_us = match self.own_keys_work(budget).await {\n            Ok(()) => None,",
             "let unread_us = match self.own_keys_work(budget).await {\n            Ok(()) => Some(since(failing_since)),"),
            ("a database moves for want of a key only on the proof of the node it goes to",
             "MoveFenceTarget::ExpectedTenure { writer_epoch }", "MoveFenceTarget::AnyHeld"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "(KeyAct::Move, Ok(proof)) => self.hand_over_proved", "(_, Ok(proof)) => self.hand_over_proved"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "let unread_us = self.own_keys_work(budget).await.err().map(|_| since_began());",
             "let unread_us = Some(since_began());"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "        if self.own_keys_work(budget).await.is_ok() { return Ok(false); }\n", ""),
            ("a node tests its own keys as it asks its successor to",
             "OWN_KEYS_WITHIN, self.residency.keys_ready());",
             "OWN_KEYS_WITHIN, async { Ok(()) });"),
            ("a key proof repeats the whole question that this node drew",
             "writer.epoch() == seat.writer_epoch", "true"),
            ("a key proof repeats the whole question that this node drew",
             "version: observed.version(),", "version: 0,"),
            ("a key proof repeats the whole question that this node drew",
             "successor: successor.writer(),", "successor: [0; 32],"),
            ("a key proof repeats the whole question that this node drew",
             "Answer::KeysProved(answered) if answered == question =>", "Answer::KeysProved(_) =>"),
            ("a node proves its keys only to the writer of the head that the question names",
             "asked.successor == self.seats.me()", "true"),
            ("a node proves its keys only to the writer of the head that the question names",
             "probe_matches(observed.version(), asked.version,", "probe_matches(asked.version, asked.version,"),
            ("a node proves its keys only to the writer of the head that the question names",
             "writer.key == asker", "true"),
            ("a node proves its keys only to the writer of the head that the question names",
             "self.keys_ready().await", "Ok(())"),
            ("a node proves its keys only to the writer of the head that the question names",
             "self.log().log.readiness().await.keys.map_err(StorageRefusal::anomaly)", "Ok(())"),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_prewarm_uses_the_observed_lag_and_configured_limit(self):
        law = "prewarm readiness compares the live head with the applied position at the configured batch limit"
        for original, replacement in (
            ("step::same_head(current.version(), current.writer_epoch(), expected_version, predecessor_epoch)", "true"),
            ("step::observation(!current.left(), unchanged)", "step::observation(true, unchanged)"),
            ("handle.refresh().await.map_err(PreWarmAbort::Failed)?;", ""),
            ("current.position(&self.log).await.map_err(PreWarmAbort::Failed)?", "through"),
            ("step::lag(live_head.0, through.0)", "step::lag(through.0, live_head.0)"),
            ("step::ready(lag_batches, config.max_lag_batches)", "step::ready(lag_batches, u64::MAX)"),
            ("head_at_ready: live_head,", "head_at_ready: through,"),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_planned_handoff_uses_the_caller_cutoff_at_the_turn(self):
        self.check_rejected_replacements(
            "membership", "a source waiting for its database turn spends the caller deadline before fencing",
            "        let _turn = budget.run(tenancy.lock_turn()).await.ok_or_else(dispatch_unavailable)?;\n        if self.settle_incident(db, &tenancy).await? {",
            ("        let _turn = tenancy.lock_turn().await;\n        if self.settle_incident(db, &tenancy).await? {",),
        )

    def test_declared_loss_births_its_successor_before_it_seals_the_lost_head(self):
        for law, original, replacement in (
            ("a declared loss births its recorded successor and then seals the lost head",
             "succeeds_at: Some(over),", "succeeds_at: None,"),
            ("a declared loss births its recorded successor and then seals the lost head",
             'ordering: origin.ordering,\n            birth_access: Some(self.inherited_tenant_access(db).await?),', 'birth_access: Some(self.inherited_tenant_access(db).await?),'),
            ("a declared loss births its recorded successor and then seals the lost head",
             "birth_access: Some(self.inherited_tenant_access(db).await?),", "birth_access: None,"),
            ("a declared loss births its recorded successor and then seals the lost head",
             "audience_seed: Some(seed),", "audience_seed: None,"),
            ("a declared loss births its recorded successor and then seals the lost head",
             "self.execute_birth(successor, BirthPlan::LossSuccessor", "self.execute_birth(db, BirthPlan::LossSuccessor"),
            ("a declared loss births its recorded successor and then seals the lost head",
             "stated: stated.clone(), born: born.clone(),", "stated: stated.clone(), born: other.clone(),"),
            ("a declared loss checks confirmed operator evidence before sealing",
             'decide::check_loss_evidence(evidence)?;\n        let current', 'let current'),
            ("a declared loss acts only on the head version its retry record names",
             "expected_version: over, end_position,", "expected_version: over + 1, end_position,"),
            ("a declared loss acts only on the head version its retry record names",
             "self.heads.admit_loss(db, over, successor, evidence).await?;", ""),
            ("a loss successor records the head version its seal replaces",
             "succeeds_at: Some(over),", ""),
            ("a loss successor never ends while its seal can still land",
             "                unbound_run::Loss::Pending\n", "                unbound_run::Loss::Free\n"),
            ("a loss successor never ends while its seal can still land",
             "super::LossSuccessorStatus::Accepted => unbound_run::Loss::Accepted,", "super::LossSuccessorStatus::Accepted => unbound_run::Loss::Free,"),
            ("a sealed loss is finished from the order its End selects before any call is judged",
             "let order = self.finish_sealed_loss(db, version, end).await?;",
             "let order = self.heads.selected_loss(db, version).await?;"),
            ("a sealed loss is finished from the order its End selects before any call is judged",
             "        // The call that sealed the loss can have stopped before it asked.\n        self.heads.arm_lost_collection(db).await?;\n", ""),
            ("a loss sealed without its shared cut is completed from what the birth of its successor recorded",
             "let surviving = self.heads.surviving_cut(order.successor).await?;", "let surviving = None;"),
            ("the shared cut of a loss is read from the register and the birth root of the successor and from no head",
             "Ok(Some(SurvivingCut::at(parent.source_through, time_micros)))", "Ok(Some(SurvivingCut::at(0, time_micros)))"),
            ("the shared cut of a loss is recorded before the name passes, and not again after the lost database was disposed of",
             "if let Some(cut) = loss_cut && self.records.named(&self.cell, lost).await?.is_some() {", "if let Some(cut) = loss_cut {"),
            ("a name tells of a drop only where a drop is recorded",
             "(ToldEnd::UnderWay, ..) => NameGone::UnderWay,", "(ToldEnd::UnderWay, ..) => NameGone::Dropped,"),
            ("a name tells of a drop only where a drop is recorded",
             "told_end(EndRead::Silent, kept, loss_read, name)", "told_end(EndRead::Silent, kept || name == NameRead::Freed, loss_read, name)"),
            ("a head tells of a drop only where its End is one",
             "HeadEnd::Decided => (EndKind::Terminal { named: true }, None),", "HeadEnd::Decided => (EndKind::Terminal { named: false }, None),"),
            ("a head tells of a drop only where its End is one",
             "EndKind::Lost { succeeded: successor.is_some() }", "EndKind::Terminal { named: false }"),
            ("what is recorded of an end has the kind that the head states",
             "DatabaseEnd::Ended => Self::Ended,", "DatabaseEnd::Ended => Self::Dropped,"),
            ("a terminal seal differs from a drop and a loss keeps its successor",
             "TerminalDecision::Sealed { .. } => Self::Ended,", "TerminalDecision::Sealed { .. } => Self::Dropped,"),
            ("a terminal seal differs from a drop and a loss keeps its successor",
             "Self::Lost(loss.unwrap_or_else(|| LossRecord::decided(Db(*successor), None)))", "Self::Ended"),
            ("a sealed read of a lost database tells of the loss",
             "return Err(SealedChangesError::Gone(gone));", "return Err(SealedChangesError::Gone(NameGone::Dropped));"),
            ("a sealed read of a database that ended elsewhere tells what its head says",
             "Departure::Gone => head_evidence::ended(&records, &self.cell, db).await?,", "Departure::Gone => NameGone::Dropped,"),
            ("the timer of an accepted loss successor finishes that loss",
             "if ended == UnboundEnd::Settled { self.finish_loss_into(db).await?; }", ""),
            ("the timer of an accepted loss successor finishes that loss",
             "Err(unread) if unread.code == rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED =>", "Err(_) =>"),
            ("a loss whose record is damaged passes the name that the birth record states to the successor that the head names",
             "self.finish_standing_seal(lost, version, end_position, &after, records).await?;", ""),
            ("whether a loss can still land is judged from the lost head and the recorded version",
             "observed.version(), seals_at)", "observed.version(), Some(0))"),
            ("whether a loss can still land is judged from the lost head and the recorded version",
             "if !other && loss_can_land(", "if loss_can_land("),
            ("whether a loss can still land is judged from the lost head and the recorded version",
             "&& *named == successor.0", ""),
            ("a declared loss checks confirmed operator evidence before sealing",
             "self.admit_loss(db, version, successor, &order.evidence).await?;", "self.observe(db).await?;"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_scoped_head_uses_the_observed_revision(self):
        for law, original, replacement in (
            ("routing and standing use the same head classification",
             "Location::Elsewhere => Self::Absent,", "Location::Elsewhere => Self::Returning,"),
            ("routing and standing use the same head classification",
             "if self.standing.is_ended() { HeadLife::Ended }", "if false { HeadLife::Ended }"),
            ("routing and standing use the same head classification",
             "left_pool(self.standing.is_ended(), self.log == LogPlace::Absent)", "left_pool(false, self.log == LogPlace::Absent)"),
            ("standing admission checks the observed pool, revision and cut",
             "pool.as_str() == log.scope.pool.name.as_str()", "true"),
            ("standing admission checks the observed pool, revision and cut",
             "observed.standing.require_at(db.0, observed.reached())?;", ""),
            ("standing admission checks the observed pool, revision and cut",
             "version: self.version(), position: observation_step::standing_bound(cut)", "version: 0, position: observation_step::standing_bound(cut)"),
            ("standing admission checks the observed pool, revision and cut",
             "self.record.value.last_epoch()", "0"),
            ("head scope validates pool, standing and epoch from the same head",
             "observed.record.value.require_not_moving()?;\n    let (db, epoch)", "let (db, epoch)"),
            ("head scope validates pool, standing and epoch from the same head",
             "require_reader_scope(&db, WriterEpoch(epoch), asked)", "require_reader_scope(&db, WriterEpoch(epoch), epoch)"),
            ("head scope validates pool, standing and epoch from the same head",
             "observed.standing.require_unquarantined(observed.db)?;", ""),
            ("head scope validates pool, standing and epoch from the same head",
             "observed.standing.require_not_resuming()?;", ""),
            ("head scope validates pool, standing and epoch from the same head",
             "observed.standing.writer_admission().require_unsuspended(&db)", "Ok(())"),
            ("the first writer exception requires both epochs to be zero",
             "epoch == 0 && asked == 0", "epoch == 0 || asked == 0"),
            ("a scoped head reply compares the epoch of its remote observation",
             "require_scope(&log, &observed, epoch)?;", ""),
            ("a scoped head reply compares the epoch of its remote observation",
             "head_read_step(end, observed.left())", "head_read_step(end, false)"),
            ("a scoped head reply compares the epoch of its remote observation",
             "observed.record.value.require_not_moving()?;\n    use head_evidence_step::HeadRead;", "use head_evidence_step::HeadRead;"),
            ("what is recorded of an end has the kind that the head states",
             "TerminalDecision::Lost { .. } => records.loss_record(cell, db).await?,", "TerminalDecision::Lost { .. } => None,"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_retired_evidence_modules_are_not_installed(self):
        self.check_forbidden_replacements(
            "fork-discard-fence", "The adapter exposes no discarded fork reservation evidence",
            "pub mod certificate;", ("pub mod certificate;\npub mod fork_discard;",),
        )
        self.check_forbidden_replacements(
            "family-member-probe", "The adapter no longer installs member read delegation evidence",
            "pub mod read_selection;", ("pub mod read_selection;\npub mod member_read;",),
        )

    def test_ordered_page_cursor_and_ties(self):
        for law, original, mutant in (
            ('An ordered candidate cursor excludes the completed row in its place',
             'OrderedCursor { suffix, place: Some(place), within_row: false }',
             'OrderedCursor { suffix, place: Some(place), within_row: true }'),
            ('The ordered range includes equal place ties only within an unfinished row',
             'clip(range, position_key(prefix, cursor.0), !reverse, ties)',
             'clip(range, position_key(prefix, cursor.0), !reverse, true)'),
        ):
            self.check_rejected_replacements("answer-guard", law, original, (mutant,))

    def test_erase_retirement_refused_until_safe(self):
        shell = "erase-retirement-refused-until-safe"
        law = "retirement authority refuses while a condition is open"
        self.check_rejected_replacements(shell, law, "        match OPEN_CONDITIONS {\n", (
            "        match &[] as &[&str] {\n",
        ))
        self.check_rejected_replacements(shell, law, "            [] => Ok(Self(windows)),\n", (
            "            _ => Ok(Self(windows)),\n",
        ))

    def test_single_log_owner_archive_mutants(self):
        for shell, law, original, mutant in (
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "head_access_step::archive_owner(owner, HOME_OWNER).then_some(self.database)",
             "head_access_step::archive_owner(owner, owner).then_some(self.database)"),
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "if !head_access_step::archive_owner(owner, HOME_OWNER) {", "if false {"),
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "owner_certificate_required(Version(cut.version))", "owner_certificate_required(Version(0))"),
            ("owner-archive-passive", "a counter is admitted only for the checked Home database and ordinal",
             "owner_certificate_required(self.home.cut().basis.version())", "owner_certificate_required(Version(0))"),
            ("owner-archive-passive", "a counter is admitted only for the checked Home database and ordinal",
             "database.as_u128(), self.database.as_u128()", "database.as_u128(), database.as_u128()"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "installed_owner_head(matches!(observed.log, LogPlace::Writing(_)), observed.version())", "installed_owner_head(true, observed.version())"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "if observed.left() {", "if false {"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "Observed::read(&self.records, &self.cell, &self.log, Db(self.database))", "Observed::read(&self.records, &self.cell, &self.log, Db(Uuid::nil()))"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "LogPlace::Writing(_)), observed.version()", "LogPlace::Writing(_)), observed.writer_epoch()"),
            ("owner-archive-passive", "S3-R9 a single-log archive certifies through the base Home stream",
             "version: version.0, database: self.database, frame: Box::new(frame)", "version: through.0, database: self.database, frame: Box::new(frame)"),
            ("owner-archive-passive", "S3-R9 a single-log archive certifies through the base Home stream",
             "database: self.database, frame: Box::new(frame)", "database: Uuid::nil(), frame: Box::new(frame)"),
            ("owner-archive-passive", "S3-R9 a single-log archive certifies through the base Home stream",
             "self.archive.certify(self.home.state(), self.applied, after, through, selection, hint, partial).await?;",
             "self.archive.certify(self.home.state(), self.applied, after, through, selection, hint, false).await?;"),
            ("owner-archive-passive", "SHARD-v2 §9 a single-log page cursor reads the recorded Home time",
             "rtdb_fold_persisted::persisted::surviving_data_time(self.home.state(), &self.opener.buffers(), through).await",
             "Ok(Some(self.home.cut().system_time))"),
            ("owner-archive-passive", "SHARD-v2 §9 the archive verifies the opening under the checked Home log keeper verifier",
             "&mut client, Some(self.trust.as_ref()),", "&mut client, None,"),
            ("owner-archive-passive", "SHARD-v2 §9 the archive verifies the opening under the checked Home log keeper verifier",
             "home.check_not_undone(version.0)?;", ""),
            ("owner-archive-passive", "SHARD-v2 §9 only an Exact authenticated aligned continuing frame supplies Home evidence",
             "let version = AlignedFacts.home_version(&opened)?;",
             "let Ok(version) = AlignedFacts.home_version(&opened) else { return Ok(None); };"),
            ("owner-page-time-three-valued", "R79 the Home evidence floor comes from the logical collection receipt",
             "step::collection_floor(standing.map(|standing| standing.collected_before.0))", "step::collection_floor(None)"),
            ("owner-page-time-three-valued", "R79 the aligned Exact search starts at the logical collection floor",
             'below_floor(cut.0, self.collected_before().await?.0)', 'below_floor(cut.0, 0)'),
            ("owner-page-time-three-valued", "R79 the aligned timed search honors the logical collection floor",
             "idle_through), floor.0, after.0, through.0)", "idle_through), 0, after.0, through.0)"),
            ("sealed-changes", "SHARD-v2 §9 a retained owner page is certified through the checked archive before its wire proof is emitted",
             "let certificate = archive.certify(after, target, &selection, owner.hint, false).await.map_err(archive_refusal)?;",
             "let certificate = unverified_page();"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_owner_archive_uses_only_sealed_sources_and_a_certified_cell_window(self):
        for shell, law, original, mutants in (
            ("owner-archive-passive", "OP2 a placed archive opens only the retained terminal or passive confirmed head",
             "(views.open_cut_view(db_id, HeadSelector::Observed(observed)).await?, floor)",
             ("(views.open_cut_view(db_id, HeadSelector::Latest).await?, floor)",)),
            ("owner-archive-passive", "OP2 a placed archive opens only the retained terminal or passive confirmed head",
             "reader.views.open_cut_view(db_id, HeadSelector::Sealed(hold))",
             ("reader.views.open_cut_view(db_id, HeadSelector::Latest)",)),
            ("owner-archive-passive", "OP2 a placed archive opens only the retained terminal or passive confirmed head",
             "reader.views.opener().archive_source(database)", ("reader.views.opener().archive_source(Uuid::nil())",)),
            ("owner-archive-passive", "OP2 a placed archive opens only the retained terminal or passive confirmed head",
             "let home = view.admission().mask(&home);", ("",)),
            ("owner-archive-passive", "OP2 clipped erase markers require a signed routing cell",
             "|| cells.is_some_and(|cells| !cells.contains(row.cell))", ("|| false",)),
            ("owner-archive-passive", "OP2 the archive rechecks custody and lineage before emitting a page",
             "let response = archive.clear_family(SealedChangeResponse::Rows(response)).await.map_err(|error| refusal(&error))?;", ("",)),
            ("owner-page-routing", "OP1 a scoped archive refuses a writer epoch",
             'at_epoch: writer_epoch.is_some(),',
             ('at_epoch: false,',)),
            ("owner-page-ct", "OP3 row delivery is bounded by the planned owner certificate",
             "through: Some(version), ..read",
             ("through: read.through, ..read",)),
            ("owner-page-ct", "OP4 owner progress time and witness come from verification",
             "time_micros: verified.time.map(|time| time.0),", ("time_micros: Some(0),",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_shared_follower_and_whole_answer_custody_mutants(self):
        for shell in ("sql-pinned-capture", "database-runtime"):
            self.check_rejected_replacements(
                shell, "The shared pool follower checks its runtime before returning the registry handle",
                "if let Err(error) = handle.ensure_follower_runtime() {", ("if let Err(error) = Ok(()) {",),
            )
            self.check_rejected_replacements(
                shell, "The shared pool follower checks its runtime before returning the registry handle",
                "open_pool_follower(self.scope(db_id), &self.opener, self.views.claims().clone())",
                ("open_pool_follower(self.scope(other), &self.opener, self.views.claims().clone())",),
            )
        for shell in ("answer-guard", "view-cache"):
            self.check_rejected_replacements(
                shell, "Hosted custody returns the authenticated whole answer and refuses a placed manifest",
                "        if !is_recorded_body(&body) {\n"
                "            return Err(AnswerReadToken::invalid());\n"
                "        }\n", ("",),
            )
            self.check_rejected_replacements(
                shell, "Hosted custody returns the authenticated whole answer and refuses a placed manifest",
                "        Ok(body)\n", ("        Ok(bytes::Bytes::new())\n",),
            )
        self.check_rejected_replacements(
            "answer-guard", "only a floor pass skips a listing that cannot retire a cut",
            "if !held_answers_step::ends_any(floor) { return Ok(0); }",
            ("if floor <= 1 { return Ok(0); }", "if held_answers_step::ends_any(floor) { return Ok(0); }"),
        )
        self.check_rejected_replacements(
            "answer-guard", "only a floor pass skips a listing that cannot retire a cut",
            "self.retire(retirement, floor, Some(matches)).await.map(drop)",
            ("if floor == 0 { return Ok(()); } self.retire(retirement, floor, Some(matches)).await.map(drop)",),
        )
        self.check_rejected_replacements(
            "answer-guard", "the listed position and exact floor determine the fate of each answer",
            "ended::fate(position, floor, matches.as_ref())",
            ("ended::fate(position, 0, matches.as_ref())", "ended::fate(Some(0), floor, matches.as_ref())"),
        )
        self.check_rejected_replacements(
            "answer-guard", "Held body authentication checks the addressed digest after a fresh read",
            "Ok(stored) => self.home.open(&key, &stored).and_then(|body| {\n"
            "                ended::addressed(AnswerHandle::from_body(handle.position, &body) == handle, body)\n"
            "            }),",
            ("Ok(stored) => Some(stored),", "Ok(stored) => self.home.open(&key, &stored),",
             "Ok(stored) => self.home.open(&key, &stored).and_then(|body| ended::addressed(true, body)),"),
        )
        self.check_rejected_replacements(
            "answer-guard", "Held body authentication checks the addressed digest after a fresh read",
            "ended::redeem(handle.position, fence.floor, before.generation, fence.generation, usable, body)",
            ("ended::redeem(handle.position, fence.floor, fence.generation, fence.generation, usable, body)",
             "ended::redeem(handle.position, fence.floor, before.generation, fence.generation, true, body)",
             "ended::redeem(handle.position, fence.floor, before.generation, fence.generation, usable, None)"),
        )
        self.check_rejected_replacements(
            "answer-guard", "Held body authentication checks the addressed digest after a fresh read",
            "Redemption::Return(body) => Ok(body),", ("Redemption::Return(_) => Ok(bytes::Bytes::new()),",),
        )
        self.check_rejected_replacements(
            "answer-guard", "Held body authentication checks the addressed digest after a fresh read",
            "Redemption::Ended(floor) => Err(ended(floor)),", ("Redemption::Ended(_) => Err(AnswerReadToken::invalid()),",),
        )
        self.check_rejected_replacements(
            "answer-guard", "The writer binds the same custody used to return followed answers",
            "        writer.bind_answer_holds(Arc::new(self.answers.clone()));\n", ("",),
        )
        self.check_rejected_replacements(
            "answer-guard", "the read port binds the supplied answer holds on its own writer",
            "WriterHandle::bind_answer_holds(self, holds);", ("drop(holds);",),
        )

    def test_idle_owner_time_floor_mutants(self):
        self.check_rejected_replacements("owner-idle-time-floor", "R96 a unary owner page uses the passive opening",
            "let (port, _) = Self::open_archive(heads, OwnerFeedOpen {",
            ("let port = Self::open(heads, OwnerFeedOpen {",))

    def test_policy_codes_mutants(self):
        """One access-policy input reaches Control and every node; drift and a missing stable actor keep their own identities."""
        for law, original, mutant in (
            ("a drifted configured policy is refused with its own definite identity, never unavailable grant roots",
             "Agreement::Drift => Err(Anomaly::from_code(crate::errors::CONFIGURATION_DRIFT,",
             "Agreement::Drift => Err(Anomaly::from_code(crate::errors::GRANT_ROOTS,"),
            ("configuration drift is a definite forbidden leaf",
             "public::CONFIGURATION_DRIFT.named(",
             "Kind::Unavailable(UnavailableKind::Unavailable),"),
            ("the stable-actor refusal is its own forbidden leaf",
             "public::NO_STABLE_ACTOR.named(",
             "Kind::Forbidden(ForbiddenKind::PermissionDenied),"),
            ("each refusal leaf's code name is its native code",
             'NO_STABLE_ACTOR => ("rtdb.auth/no-stable-actor", Family::Forbidden),',
             'NO_STABLE_ACTOR => ("rtdb.error/forbidden-no-stable-actor", Family::Forbidden),'),
            ("the encoder carries each refusal leaf as its own error kind",
             "CONFIGURATION_DRIFT: Detail = Detail(189);",
             "CONFIGURATION_DRIFT: Detail = Detail(18);"),
            ("the encoder carries the declared detail number alongside its kind",
             "detail: anomaly.code.detail.map(public::Detail::number),", "detail: None,"),
            ("the decoder restores a declared detail only when its kind agrees",
             "public::detail(number).ok_or(", "public::detail(188).ok_or("),
            ("the decoder restores a declared detail only when its kind agrees",
             "if !same_kind(&code.kind, &carried.kind)", "if false"),
            ("each refusal leaf maps to its own Data refusal arm",
             "ForbiddenLeaf::NoStableActor => Reason::NoStableActor(Empty {}),",
             "ForbiddenLeaf::NoStableActor => Reason::Unauthorized(Default::default()),"),
            ("Control records the cell's one configured access policy",
             "configuredAccess: ${indent(6, local.configured_access)}",
             "configuredAccess: ${indent(6, var.configured_access)}"),
            ("the pool contract carries the same configured access policy",
             "    configured_access         = local.configured_access\n",
             "    configured_access         = \"!UserList {users: {}, rules: [], grants: {}}\"\n"),
            ("every pool node takes its authn from the pool contract's configured access policy",
             'RTDB_AUTHN          = "authn: ${indent(2, var.cell.process.configured_access)}"',
             'RTDB_AUTHN          = "authn: !UserList{users: {}, rules: [], grants: {}}"'),
            ("the launcher appends the node's authn after any engine settings",
             """printf '%s\\n' "$RTDB_AUTHN" | sed 's/^/      /'""",
             """true"""),
        ):
            self.check_rejected_replacements("policy-codes", law, original, (mutant,))

    def test_fence_actor_mutants(self):
        """Fence lineages belong to the authenticated stable actor, never to a grant-scoped receipt principal."""
        for law, original, mutant in (
            ("capability provenance has one stable-actor derivation",
             "if proof.identifies_member() { account_member(account) } else { None }",
             "account_member(account)"),
            ("capability provenance has one stable-actor derivation",
             "rtdb_domain::tenant::PrincipalIdentity::from_member(realm, self.tenant_member()?)",
             "rtdb_domain::tenant::PrincipalIdentity::from_member(other, self.tenant_member()?)"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("fence-actor", law, original, (mutant,))
