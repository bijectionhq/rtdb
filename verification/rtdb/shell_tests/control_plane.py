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
            (release, "if self.residency.has_unserved_seat(db) {", "if true {"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (mutant,))

    def test_prepared_fork_replay(self):
        order = "a fork is told as none only after the evidence and then the receipt were read"
        identity = "replay binds the preparation to the same child, complete retry key and fingerprint"
        receipt = "only a matching child holds the reservation and an unfinished receipt retains its expiry"
        for law, original, mutant in (
            (order, "fork_replay_step(birth.is_some(), same)", "fork_replay_step(false, same)"),
            (order, "fork_replay_step(birth.is_some(), same)", "fork_replay_step(birth.is_some(), None)"),
            (order, "fork_receipt(receipt, child), receipt_key.issued_at_millis", "ForkReceipt::Absent, receipt_key.issued_at_millis"),
            (order, "Ok(if settled { answer } else { LifecycleReadAnswer::ForkUnsettled })", "Ok(answer)"),
            (identity, ".chain_update(identity).chain_update(fingerprint)", ".chain_update(fingerprint)"),
            (identity, ".chain_update(identity).chain_update(fingerprint)", ".chain_update(identity)"),
            (identity, "order.retry_digest == digest", "true"),
            (identity, "self.records.named(&self.cell, child).await? else { return Ok(false) }",
             "self.records.named(&self.cell, child).await? else { return Ok(true) }"),
            (receipt, "if outcome.admits_fork(child) => ForkReceipt::Forked", "if false => ForkReceipt::Forked"),
            (receipt, "ForkReceipt::Unfinished { expires_at: fork_expires_at }", "ForkReceipt::Unfinished { expires_at: None }"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (mutant,))

    def test_route_follower_sleeps(self):
        for law, original, mutant in (
            ("no pool reads are scheduled until some position has a waiter",
             "has_reads(reads.len())", "has_reads(1)"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_reservation_basis(self):
        for law, original, mutant in (
            ("an edit checks the routed database and the dedicated ceiling before its numbered exchange",
             "admit_edit(routed, asked, charges(ceiling))", "admit_edit(true, asked, charges(ceiling))"),
            ("an edit checks the routed database and the dedicated ceiling before its numbered exchange",
             "repeats_edit(record.limits.map(charges), asked)", "repeats_edit(asked, asked)"),
            ("an override uses the birth provision of the same database and retains a recorded disablement",
             "match limit_read(ordering)", "match limit_read(Some(None))"),
            ("an override uses the birth provision of the same database and retains a recorded disablement",
             "effective_limits(provision, recorded.map(|record| record.value.limits))", "effective_limits(provision, None)"),
        ):
            self.check_rejected_replacements("reservation-order", law, original, (mutant,))

    def test_family_roster_and_member_scope(self):
        for law, original, mutant in (
            ("a bounded roster consumes all bytes and resumes only at its original root",
             ".reject_trailing_bytes()", ".allow_trailing_bytes()"),
            ("a bounded roster consumes all bytes and resumes only at its original root",
             "roster.root.uuid().as_u128()", "root.uuid().as_u128()"),
            ("the page tokens belong to the same admitted root and its reader state",
             "self.admit(name, account, Some(capability))", "self.admit(name, account, None)"),
            ("a family history and a current route both name the requested logical member",
             "FamilySubjectHistory::new(self.log.database(member.uuid()))", "FamilySubjectHistory::new(self.log.database(uuid::Uuid::nil()))"),
            ("a family history and a current route both name the requested logical member",
             "|| self.pool.clone(), |route| route.value.pool", "|| self.pool.clone(), |_| self.pool.clone()"),
            ("checking the current route never substitutes for the head pool and quarantine checks",
             "member_gate(Evidence::Route(local))", "member_gate(Evidence::Route(None))"),
            ("checking the current route never substitutes for the head pool and quarantine checks",
             "Standing::read_live(&log, &head).await?.require_unquarantined(db)?;", ""),
            ("audience and birth coverage precede disposal, head and attachment reads",
             ".filter(|binding| binding.access.admits(account))", ""),
            ("audience and birth coverage precede disposal, head and attachment reads",
             "member_gate(Evidence::Coverage(covered))", "member_gate(Evidence::Route(covered))"),
            ("audience and birth coverage precede disposal, head and attachment reads",
             "!self.attachment_access(Db(member.uuid())).await?.admits(account)", "false"),
            ("a parked head takes a fresh probe and the reader opens exactly the selected prefix",
             "FreshCut::Hot { .. } => None,", "FreshCut::Hot { .. } => Some(image.cut.through.0),"),
            ("a parked head takes a fresh probe and the reader opens exactly the selected prefix",
             "HeadSelector::Ended(head)", "HeadSelector::Recorded(head)"),
            ("a parked head takes a fresh probe and the reader opens exactly the selected prefix",
             "ReadBy::Nobody => return Err(incomplete()),", "ReadBy::Nobody => HeadSelector::Recorded(head),"),
        ):
            self.check_rejected_replacements("family-subjects", law, original, (mutant,))

    def test_fork_time_policy_reaches_the_witness(self):
        for law, original, replacement in (
            ("offline evidence cannot enter ForkTime through the keeper producer",
             "if !witnessed.is_online()", "if false"),
            ("scope round brackets the network and strengthens the same verified answers",
             "round.strengthen_policy(final_floor)", "Ok(round)"),
            ("authority brackets the roster sample",
             "records.active_authority_incarnation(cell).await? == authority", "true"),
            ("navigation reserves before dispatch and finishes on its successor",
             "observed_backlog = Some(reserved);", "drop(reserved);"),
            ("the receiver returns both bounds of the requested witness",
             "policy_floor: witness.policy_floor()", "policy_floor: witness.effective_bounds()"),
            ("node heads forward the requested minimum", "self.seats.fork_time(minimum)", "self.seats.fork_time(Default::default())"),
            ("the pool obtains a fresh witness for the requested minimum",
             "witness_scope_for_policy(minimum.into_inner())", "witness_scope()"),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (replacement,))

    def test_inherited_floor_cannot_hide_a_lost_predecessor(self):
        self.check_rejected_replacements(
            "inherited-restore", "a hot inherited floor follows predecessor evidence and propagates loss",
            "                .into_segment_or_loss()?", ("                .into_segment_or_loss().ok().flatten()",),
        )

    def test_scoped_text_corpus_mutants(self):
        rule = json.loads((RULES / "scoped-text-corpus.json").read_text())
        for law, original, mutant in (
            ("two-world ranking includes a same-place hidden insert and unrestricted score controls",
             'right.append_ranked_row(5, b"private-b", b"one", "report in the admitted place").await;', ''),
            ("two-world ranking includes a same-place hidden insert and unrestricted score controls",
             'assert_ne!(unrestricted_typed[0], unrestricted_typed[1],',
             'assert_eq!(unrestricted_typed[0], unrestricted_typed[1],'),
            ("a non-temporal text read selects physical slices at the pinned cut",
             "ValidSelect::At(cut.system_time.0)", "query.predicate.valid"),
            ("a non-temporal text read selects physical slices at the pinned cut",
             "TextRead::new(*analyzer, terms, &valid, live_at.0)", "TextRead::new(*analyzer, terms, &valid, cut.system_time.0)"),
            ("the text witness observes signed slices current at the applying commit",
             "slice.from <= entry.time && entry.time < slice.to", "slice.from <= entry.time && entry.time <= slice.to"),
            ("the text witness observes signed slices current at the applying commit",
             "witness_entry_slice_excluded(entry, current_text, window, live_at)",
             "witness_entry_slice_excluded(entry, false, window, live_at)"),
            ("SQL only selects epochs with full row access",
             "let mut epoch_eligible = access == RowAccess::All\n        && matches!",
             "let mut epoch_eligible = matches!"),
            ("SQL pattern expansion and exact statistics use the admitted versions",
             ".with_admitted_versions(self.admitted.as_ref())", ".with_admitted_versions(None)"),
            ("typed ranking only selects epochs with full row access",
             "let may_be_sampled = access == RowAccess::All && query.staged.is_empty()",
             "let may_be_sampled = query.staged.is_empty()"),
            ("a page says that its scores may be sampled exactly when it may read the epochs",
             "footprint.text_scores_may_be_sampled = may_be_sampled;",
             "footprint.text_scores_may_be_sampled = used_published_epochs;"),
            ("typed ranking expands and folds through the admitted section view",
             "sources = sources.into_iter().map(|source| RankedSectionsAtPlace {\n"
             "            place: source.place,\n"
             "            sections: source.sections.with_admitted_versions(Some(admitted)),",
             "sources = sources.into_iter().map(|source| RankedSectionsAtPlace {\n"
             "            place: source.place,\n"
             "            sections: source.sections,"),
            ("typed corpus funds document keys before retaining them",
             "charge(entry.key.len().saturating_mul(3).saturating_add(128) as u64)?;", ""),
            ("an unfunded or incomplete scoped corpus refuses with row visibility",
             '.with_context("feature", "row-visibility".into())', ''),
        ):
            with self.subTest(law=law):
                check = next(check for check in rule["checks"] if law in check["require"])
                path, = check["paths"]
                source = (ROOT / path).read_text()
                self.assertEqual(source.count(original), 1)
                regex = re.compile(check["require"][law], re.MULTILINE)
                self.assertRegex(source, regex)
                self.assertNotRegex(source.replace(original, mutant, 1), regex)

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

    def test_deadline_holder_uses_the_selected_database(self):
        for original, mutant in (
            ("let log = self.logs.of(pool).await?.database(due.db.0);",
             "let log = self.logs.of(pool).await?.database(other.0);"),
            ("let holder = Db(database.uuid());", "let holder = Db(other);"),
            ("let debt = index.reaction_debt(roots, place).await?;", "let debt = default_debt();"),
        ):
            self.check_rejected_replacements(
                "shard-due-route", "fired and reaction-debt reads use the selected database's own slots", original, (mutant,),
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
            ("a native call that names a key is refused and stopped as one whose key nobody looked up",
             "matches!(path, native_paths::TRANSACT | native_paths::TX_STATUS)", "matches!(path, native_paths::TRANSACT)"),
            ("a native call that names a key is refused and stopped as one whose key nobody looked up",
             "fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::before(refused, Key::Uncompared) }",
             "fn unasked(refused: Anomaly) -> WriteEnd { WriteEnd::answered(refused) }"),
            ("a native call that names a key is refused and stopped as one whose key nobody looked up",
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
             "        // The bind can wait, so the write's one Permit is minted after it.\n        let admission = self.admit_write(database, needed, principal, placement, cancellation).await.map_err(|error| key.unasked(error))?;\n", ""),
            ("a binding another incarnation made is unknown before its database is compared or its receipt read",
             "if birth.namespace() != namespace { return Err(unknown()); }", ""),
            ("a binding another incarnation made is unknown before its database is compared or its receipt read",
             "if let Some(birth) = &birth { require_incarnation(birth, principal.receipt_namespace().into_bytes())?; }", ""),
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
             "Some(original) if original.database() == database && feed_key",
             "Some(original) if feed_key"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "birth.feed_key != rtdb_log::feed_key::at_birth(&binding.birth.feed_key, birth.database.0)",
             "birth.feed_key != binding.birth.feed_key"),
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
            ("a miss after a declared loss names the loss and preserves prior use unknown",
             "\"The original database was lost and the history that survived has no receipt for this key\",\n        ).with_prior_use_unknown(),",
             "\"The original database was lost and the history that survived has no receipt for this key\",\n        ),"),
            ("a successor answers a receipt only when its own lineage places it on the lost history",
             "|| head.meta.succeeds_loss() != Some(chain.last_lost().into_bytes())", ""),
            ("retirement requires lapse and a current lease before deleting the identified row",
             "if !self.floor_matches_lease(cell, lease, row_deadline).await?", "if false"),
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
            ("a binding is refused past the longest window that a writer admits",
             "if !binding_horizon::is_within(horizon.0, wall.0, ahead) {", "if false {"),
            ("existing birth beats the proposed birth and CAS conflict reads the winner",
             "rtdb_tx::ledger::admit_binding(owner.issued_key.horizon(), now)?;", ""),
            ("a node tells when Control has not deleted the expired key births for an hour",
             "if behind > KEY_BIRTHS_LATE {", "if false {"),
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
             "        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;\n        self.plane.require_live_node(&peer, &pool).await?;",
             "async fn receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity) -> Result<Option<ReceiptBirth>> {\n"
             "        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;"),
            ("the protected peer checks the live data node before reading or binding",
             "async fn bind_receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity, birth: ReceiptBirth) -> Result<ReceiptBirth> {\n"
             "        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;\n        self.plane.require_live_node(&peer, &pool).await?;",
             "async fn bind_receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity, birth: ReceiptBirth) -> Result<ReceiptBirth> {\n"
             "        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;"),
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
            ("keeper-certified-zones", "the ASG keys and tags use subnet AZ IDs",
             "subnet.availability_zone_id => id", "subnet.availability_zone => id"),
            ("keeper-certified-zones", "the cell wires its issuer URL and distinct trust bundles to the fleet",
             "https_ca_pem = var.issuer_https_ca_pem", "https_ca_pem = local.trust"),
            ("keeper-certified-zones", "the node reads the AZ IDs the fleet exports",
             "sort(keys(module.keepers.keeper_groups))", "data.aws_availability_zones.current.names"),
            ("keeper-certified-zones", "directory configuration refuses labels other than regional AZ IDs",
             "AvailabilityZoneId::parse(&name).map(|_| name).ok_or_else(invalid)", "Ok(name)"),
            ("keeper-certified-zones", "issuance grants only the two function URL actions for IMDSv2 instance credentials",
             '\"lambda:InvokedViaFunctionUrl\" = \"true\"', '\"lambda:InvokedViaFunctionUrl\" = \"false\"'),
            ("keeper-certified-zones", "issuance grants only the two function URL actions for IMDSv2 instance credentials",
             '\"ec2:RoleDelivery\" = \"2.0\"', '\"ec2:RoleDelivery\" = \"1.0\"'),
            ("keeper-certified-zones", "the issuer receives a signed CSR for the IMDSv2 AZ ID",
             "imds placement/availability-zone-id", "imds placement/availability-zone"),
            ("keeper-certified-zones", "the issuer receives a signed CSR for the IMDSv2 AZ ID",
             '--aws-sigv4 \"aws:amz:$region:lambda\"', ""),
            ("keeper-certified-zones", "the received chain must certify the local key and exactly the four SANs",
             '[[ $actual == \"$expected\" ]]', '[[ -n $actual ]]'),
            ("keeper-certified-zones", "bootstrap persists the issuer's node only after verifying the identity",
             'id=$(keeper_id \"$pending/certificate.pem\")', 'id=$(cat /proc/sys/kernel/random/uuid)'),
            ("keeper-certified-zones", "renewal verifies the same key, node and local AZ ID before atomic replacement",
             'verify_keeper \"$work/renewed.pem\" \"$state/private-key.pem\" \"$ca\" \"$cell\" \"$id\" \"$zone\"',
             'verify_keeper \"$work/renewed.pem\" \"$state/private-key.pem\" \"$ca\" \"$cell\" \"$other\" \"$zone\"'),
            ("keeper-certified-zones", "the fault decorator preserves the member coordinate through the call",
             "self.inner.call_member(&member, request, progress)", "self.inner.call(member.keeper, request)"),
            ("keeper-certified-zones", "in-process members can be called only in their provisioned zone",
             "if !self.shared.verifier.routes(member) {", "if false {"),
            ("keeper-certified-zones", "in-process signatures verify with the zone provisioned for the signing key",
             "then(|| zone.clone())", 'then(|| Zone::new("euw1-az9").unwrap())'),
            ("scoped-head-cas", "the ambiguous scoped head is won only on exact readback",
             "Some(object) => Condition::Matches(self.published(object.clone()).await?.tag),", "Some(_) => Condition::Absent,"),
            ("scoped-head-cas", "the ambiguous scoped head is won only on exact readback",
             "condition => put_if_exact(self.store.as_ref(), key, stored.clone(), condition).await?,",
             "condition => put_if(self.store.as_ref(), key, stored.clone(), condition).await?,"),
            ("scoped-head-cas", "only a create-only gate can start provisioning and ambiguity requires the exact published head",
             "if observed == initial => Ok(tag),", "=> Ok(tag),"),
            ("scoped-head-cas", "a helper creates only generation markers and activates their tags under the same birth",
             "let bytes = marker(generation);", "let bytes = marker(0);"),
            ("scoped-head-cas", "a helper creates only generation markers and activates their tags under the same birth",
             "&name, empty, Condition::Matches(tag)", "&name, empty, Condition::Absent"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            "keeper-certified-zones", "the server configuration cannot supply a zone", "        keeper: $keeper,",
            ("        keeper: $keeper,\n        zone: $zone,",),
        )
        self.check_forbidden_replacements(
            "keeper-certified-zones", "the keeper has no direct Private CA grant", 'Action   = "lambda:InvokeFunctionUrl"',
            ('Action   = ["lambda:InvokeFunctionUrl", "acm-pca:IssueCertificate"]',),
        )

    def test_hold_due_pool_firing_mutants(self):
        """\u00a72.10-H-f (H.2.5 pool firing, H.15.8 first split, H.19 U6 wake): each law rejects its mutant."""
        for shell, law, original, mutants in (
            ('hold-close-due', "H.19 G10 a Busy restore re-arms the standing hold issuer's due",
             'dues.arm_hold_fence_close(crate::due::HoldFenceClose(standing), issuer).await',
             ('Ok::<(), rtdb_value::error::Anomaly>(())',)),
            ('hold-close-due', "a hold is timed over the slot it read before it stored its timer",
             '.timed_over(seen);', (';',)),
            ('hold-close-due', "a firing overtakes every opening timed before it, and only then looks for what stands",
             'ForkFence::overtake(self.store.as_ref(), self.family_lineage()).await?;', ('',)),
            ('hold-close-due', "a hold opens only over the slot version it was timed over",
             'version != slot.version', ('version > slot.version',)),
            ('hold-close-due', "a firing always writes the slot",
             '|_| Ok(SlotEdit::Write(())))', ('|_| Ok(SlotEdit::Keep(())))',)),
            ('hold-close-due', "a hold stores the timer that ends it before it opens its fence",
             'dues.arm_hold_fence_close(crate::due::HoldFenceClose(issuer), issuer).await?;', ('',)),
            ('hold-close-due', "an ended issuer's hold is out of the way of the next hold, once its mark is closed",
             'let Some(closed) = marks.closed(issuer).await? else { return Ok(false) };', ('',)),
            ('hold-close-due', "an ended issuer's hold is out of the way of the next hold, once its mark is closed",
             'if !self.settle_ended_issuer(issuer).await? { return Err(fork_fence::hold_busy()); }', ('return Err(fork_fence::hold_busy());',)),
            ('hold-close-due', "H.2.5 the pool fires the due at the issuer's Home",
             'ScopeJobDue::HoldFenceClose(due) => self.fire_hold_fence_close(db, *due).await,',
             ('ScopeJobDue::HoldFenceClose(_) => Ok(FireOutcome::Done),',)),
            ('hold-close-due', 'A hold-close visit reparks a transient seat and retries only an unreachable Home',
             'let parking = acts.park(issuer).await;\n            if parking.is_err() {\n                acts.release_unserved(issuer).await;\n            }',
             ('let parking = acts.park(issuer).await;',)),
            ('hold-close-due', 'A hold-close visit reparks a transient seat and retries only an unreachable Home',
             'Ok(FireOutcome::Later { at: rtdb_cell_due::pacing::pacing_millis(now.0.saturating_add(5_000_000)) })',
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
            ('hold-fence-n1-split', 'H.15.8 an N = 1 instance names no coordinator and no ticket (§2.10-H.15.8)',
             '.open_hold(self.store.as_ref(), Vec::new(), None, None, || self.options.wall.now().as_micros())',
             ('.open_hold(self.store.as_ref(), Vec::new(), Some((ShardId::HOME, 0)), Some((0, 0)), || self.options.wall.now().as_micros())',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_pool_retirement_requires_operator_and_capability(self):
        for law, original, replacement in (
            ("retirement requires an operator permit bound to the exact pool and certificate key",
             'let proved_key = permit.actor().proved_key();', 'unchecked'),
            ("retirement requires an operator permit bound to the exact pool and certificate key",
             'pool: pool.to_string() }) || !permit.writes()', 'unchecked'),
            ("a refused retirement names a database only to a caller that may list them",
             "if lists_databases { refused } else { refused.without_pool_database() }", "refused"),
            ("Control verifies the live grant for the target pool before retirement",
             "&& permit.rights_on(AccessTarget::Cell, now)?.contains(Right::Read);", ";"),
            ("Control verifies the live grant for the target pool before retirement",
             'let permit = current.admit(chain, proved_key, now)?;', 'unchecked'),
            ("Control verifies the live grant for the target pool before retirement",
             'if !permit.leaf().admits_pool_retirement(target_pool)', 'unchecked'),
            ("Control verifies the live grant for the target pool before retirement",
             'permit.check(self.wall.now())?;', 'unchecked'),
            ("a retirement leaf needs cell coverage and the retirement right plus recover for assigned access",
             "self.pool_ceiling.admits(pool), self", "true, self"),
            ("a retirement leaf needs cell coverage and the retirement right plus recover for assigned access",
             "self.coverage.admits(AccessTarget::Cell))", "true)"),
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
            ("an ended read needs both the database birth and its final audience",
             "self.0.ended_audience(cell, db).await? else { return Ok(None) }",
             "self.0.ended_audience(cell, db).await? else { return Ok(Some(binding)) }"),
            ("an ended read needs both the database birth and its final audience",
             "Ok(Some(DatabaseBinding { access, ..binding }))", "Ok(Some(binding))"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (replacement,))

    def test_hosted_database_lifecycle_uses_bound_assignment_authority(self):
        for law, original, replacement in (
            ("hosted database lifecycle binds only a capability admitted on its pool",
             "if capability.pool().as_str() != self.pool.as_str() {", "if false {"),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "self.admit(verb).map_err(Refused::before_order)?;", ""),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "let Some(access) = needed(verb) else { return Err(Reason::Forbidden(Empty {})) };",
             "let Some(access) = needed(verb) else { return Ok(Gate::Admitted) };"),
            ("only a replay can carry an authenticated child end as a successful fork answer",
             "Ok(Done::EndedChild(end)) if replay =>", "Ok(Done::EndedChild(end)) =>"),
            ("only a replay can carry an authenticated child end as a successful fork answer",
             "let replay = matches!(request.mode, Some(proto::ForkMode::ReplayOnly | proto::ForkMode::ResolveForkExpiry));", "let replay = true;"),
            ("only a replay can carry an authenticated child end as a successful fork answer",
             "let resolving = request.mode == Some(proto::ForkMode::ResolveForkExpiry);", "let resolving = true;"),
            ("final absence requires expired receipts and silent replay between equal placements",
             "let mut expired = placement.is_some();", "let mut expired = true;"),
            ("final absence requires expired receipts and silent replay between equal placements",
             "&& self.fork_placement(*parent_db, pool).await? == placement", ""),
            ("expiry requires an exact preparation or completed receipt before telling that no attach ever won",
             "if own && receipt.is_none_or", "if receipt.is_none_or"),
            ("a move cannot reopen an expired preparation before dispatch",
             "if source != *pool && key.issued_at_millis <=", "if false && key.issued_at_millis <="),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "verb_step::terminal(request.evidence.split_children.len())", "Verb::Split"),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "verb_step::attachment(matches!(&request.audience, crate::protocol::decode::cell::AttachAudience::Fresh { .. }))", "Verb::Attach"),
            ("hosted attach with a fresh audience requires whole source read before dispatch",
             "if matches!(verb, Verb::CopyAttach)", "if false"),
            ("a fork or a discard under a grant that only copies asks for the right to copy its parent, and without the records of the parent only a repeat of the caller's own order is answered",
             "let Gate::AtParent = super::admit(", "let Gate::Refused = super::admit("),
            ("a fork or a discard under a grant that only copies asks for the right to copy its parent, and without the records of the parent only a repeat of the caller's own order is answered",
             "if self.authorize_copy_parent(capability, actor, parent).await? { return Ok(()); }\n        self.require_own_order(key, order).await",
             "self.authorize_copy_parent(capability, actor, parent).await?;\n        Ok(())"),
            ("a fork or a discard under a grant that only copies asks for the right to copy its parent, and without the records of the parent only a repeat of the caller's own order is answered",
             "self.require_copy_parent(Verb::Fork, capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;", ""),
            ("a fork or a discard under a grant that only copies asks for the right to copy its parent, and without the records of the parent only a repeat of the caller's own order is answered",
             "self.require_copy_parent(Verb::DiscardFork, capability, creator, parent, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;", ""),
            ("hosted database lifecycle checks the verb in trust before dispatch",
             "match gate(verb, covers, holds) {", "match gate(verb, covers || holds, holds) {"),
            ("a hosted caller outside the audience, or with a grant for another database, is refused alike for every database",
             "if !reaches_born(capability, actor, database, binding.as_ref(), Wants::Order) { return Err(Reason::Forbidden(Empty {})); }",
             ""),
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
             "OutsiderStep::Expired => Err(refusal(&rtdb_cell_records::errors::receipt_expired())),",
             "OutsiderStep::Expired => Err(Reason::Forbidden(Empty {})),"),
            ("the watermark is read after the receipt that it may have deleted",
             "self.expired_through(pool).await?))",
             "i64::MIN))"),
            ("a hosted suspension checks the audience before the desk, and records who began it",
             "LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };\n                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             "LifecycleRequest::Suspend { pool: self.pool.clone(), db: scope.database_id, identity };"),
            ("a hosted suspension checks the audience before the desk, and records who began it",
             "began_by: sender(caller, capability),",
             "began_by: SuspensionParty::operator(caller.principal()),"),
            ("a hosted suspension read checks the audience before it reads the database",
             "self.require_reach(capability, actor, scope.database_id).await?;\n        let head",
             "let head"),
            ("a hosted fork list checks the audience of the parent first",
             "self.require_reach(capability, actor, scope.database_id).await?;\n        let fault",
             "let fault"),
            ("a call that reads the lifecycle asks the verb gate before anything else",
             "        admit(Verb::ListForks, self.capability.as_ref(), self.wall.as_ref())?;\n",
             ""),
            ("the read view of the desk keeps the desk to itself",
             "pub struct DeskReads(Arc<LifecycleDesk>);",
             "pub struct DeskReads(pub Arc<LifecycleDesk>);"),
            ("the read view of the records keeps the records to itself",
             "pub struct RecordReads<'a>(&'a ControlRecords);",
             "pub struct RecordReads<'a>(pub &'a ControlRecords);"),
            ("only a fork disclosed on this page supplies its cursor",
             "view.next.is_some(), page.forks.last(), passed.named_over, passed.trailing,",
             "view.next.is_some(), page.forks.first(), passed.named_over, passed.trailing,"),
            ("only a fork disclosed on this page supplies its cursor",
             "page.next = last.database_id.clone();", "page.next = view.next.unwrap().0.as_bytes().to_vec().into();"),
            ("a hosted fork list names no fork of another audience",
             "let named = reaches_born(capability, actor, fork.child, binding.as_ref(), Wants::ForkName);",
             "let named = binding.is_some();"),
            ("a hosted fork list names no fork of another audience",
             "if named {", "if true {"),
            ("a hosted resume checks the audience before the desk, and lifts only what its own caller began",
             "                    retry_key: req.retry_key.to_vec(),\n                };\n                self.require_reach_or_own_order(capability, creator, scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             "                    retry_key: req.retry_key.to_vec(),\n                };"),
            ("a hosted resume checks the audience before the desk, and lifts only what its own caller began",
             "                        by: sender(caller, capability),",
             "                        by: SuspensionParty::operator(caller.principal()),"),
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
             "Some(_) => SuspensionParty::caller(caller.principal()),",
             "Some(_) => SuspensionParty::operator(caller.principal()),"),
            ("a hosted restore checks the audience before the desk, and names who sends it",
             "                    sender: sender(caller, capability),",
             "                    sender: SuspensionParty::operator(caller.principal()),"),
            ("a hosted restore checks the audience before the desk, and names who sends it",
             "self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             ""),
            ("a restore is judged with its sender under the turn",
             "let custody = acts.records.custody(&acts.cell, db).await?;",
             "let custody = rtdb_history::disposal::Custody::Standalone;"),
            ("a restore is judged with its sender under the turn",
             "}, &current, last_commit, sender) {",
             "}, &current, last_commit, &SuspensionParty::operator(\"\")) {"),
            ("a hosted drop checks the audience and the grant before the desk",
             "self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;",
             ""),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "self.desk.replay_fork(caller, &key, now, &cell_req)",
             'self.desk.replay_fork(caller, &req.retry_key.receipt_key("other"), now, &cell_req)'),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "let key = req.retry_key.receipt_key(caller.principal());",
             'let key = req.retry_key.receipt_key("other");'),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "self.require_reach_or_own_order(capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             ""),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "if !hosted_step::replay_parent(capability.is_some(), recorded.is_some(), signed_parent)",
             "if !hosted_step::replay_parent(false, recorded.is_some(), signed_parent)"),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "point.cut.basis.database.0 == parent_db.0.into_bytes()", "true"),
            ("a hosted fork checks its parent before the desk, and a replay shows only a child of that parent",
             "self.recorded_source(capability, child, parent_db, req.cut, &req.feed_key)",
             "self.recorded_source(capability, child, parent_db, req.cut, &[])"),
            ("recorded fork recovery binds the parent cut and birth key and rejects a different reservation pool",
             "record.value.feed_key == rtdb_log::feed_key::at_birth(feed_key, child.0)", "true"),
            ("recorded fork recovery binds the parent cut and birth key and rejects a different reservation pool",
             "if record.value.fork_reservation_pool.as_ref().is_some_and(|pool| pool != &self.pool) {", "if false {"),
            ("a hosted discard checks its parent and the source of the child before the desk",
             "self.recorded_source(capability, child, parent, cut, &req.feed_key).await.map_err(before)?;",
             ""),
            ("a grant over one database attaches only a fork of it",
             "if prepared.is_some_and(|source| source.parent == parent) {",
             "if prepared.is_some() {"),
            ("a grant over one database attaches only a fork of it",
             "self.require_own_order(&reservation, fork).await.map_err(before)?;",
             ""),
            ("a grant over one database binds only names that begin with its id",
             "Self::require_own_name(capability, req.name.as_ref()).map_err(before)?;",
             ""),
            ("a grant over one database binds only names that begin with its id",
             "Self::require_own_name(capability, req.keep_name.as_ref()).map_err(before)?;",
             ""),
            ("a grant over one database creates only the database that it names",
             "Self::require_own_birth(capability, req.placement.database, &req.placement.feed_key).map_err(before)?;",
             ""),
            ("a grant over one database creates only the database that it names",
             "Some(capability) if !capability.covers_database(database.0.into_bytes(), &birth_key) => Err(Reason::Forbidden(Empty {})),",
             "Some(capability) if !capability.may_cover_database(database.0.into_bytes()) => Err(Reason::Forbidden(Empty {})),"),
            ("a grant over one database binds only names that begin with its id",
             "Self::require_own_name(capability, Some(&req.placement.name)).map_err(before)?;",
             ""),
            ("a hosted split of forks of an ancestor checks the audience of the ancestor",
             "self.require_split_source(capability, creator, db, source, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             ""),
            ("a hosted split of forks of an ancestor checks the audience of the ancestor",
             "Some(reaches_born(capability, actor, source, binding.as_ref(), Wants::Source))",
             "Some(binding.is_some())"),
            ("a hosted split checks the audience before it reads the database",
             "self.require_reach_or_own_order(capability, creator, db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
             ""),
            ("a drop is judged before the suspension is marked, so a refused one leaves it as it was",
             "self.judge_drop(db, version, &committed, unparkable, evidence, None)?;",
             ""),
            ("a rebuild that finds a suspension marks it before it learns the fence",
             "current.relied_on_by(identity.began_by.freeze(), next_version)?",
             "None"),
            ("an attach hears of a claim only as the caller that forked the child",
             "(AttachStart::Follow, Some(state)) => state,",
             "(_, Some(state)) => state,"),
            ("a restore that was given up has a final answer of its own",
             "Kind::Conflict(ConflictKind::RestoreGivenUp)",
             "Kind::Conflict(ConflictKind::Conflict)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "Ok(self.leaf.access.is_some_and(|access| access.admits_lifecycle(self.leaf.coverage.reach(), self.leaf.rights, verb)))",
             "Ok(self.leaf.access.is_some_and(|access| access.admits(verb)))"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "access.admits_lifecycle(self.leaf.coverage.reach(), self.leaf.rights, verb)",
             "access.admits_lifecycle(self.leaf.coverage.reach(), RightSet::ALL, verb)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "access.holds_lifecycle(self.leaf.rights, verb)", "access.holds_lifecycle(RightSet::ALL, verb)"),
            ("database lifecycle needs a current assignment leaf, and one over a single database is compared by its id and birth key",
             "self.leaf.coverage.admits(AccessTarget::Database { id, birth_key, labels: &crate::capability::LabelCoverage::All })",
             "self.may_cover_database(id)"),
        ):
            self.check_rejected_replacements("lifecycle-receipts", law, original, (replacement,))

    def test_every_hosted_lifecycle_request_asks_the_audience_first(self):
        unasked = "a lifecycle request that asks for no audience"
        late = "a lifecycle request that reaches the desk, a placement or a record before its audience"
        for original in (
            "self.require_reach_or_own_order(capability, creator, database, &key, OwnOrder::Drop(database)).await.map_err(before)?;",
            "self.require_reach_or_own_order(capability, creator, parent_db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
            "self.require_reach_or_own_order(capability, creator, parent, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
            "self.require_reach_or_own_order(capability, creator, req.scope.database_id, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
            "self.require_reach_or_own_order(capability, creator, db, &key, OwnOrder::Request(&cell_req)).await.map_err(before)?;",
        ):
            for law in (unasked, late):
                self.check_forbidden_replacements("lifecycle-receipts", law, original, ("",))
        self.check_forbidden_replacements("lifecycle-receipts", "a lifecycle read that holds something which can order",
            "    pub(super) desk: DeskReads,", ("    pub(super) desk: Arc<LifecycleDesk>,",))
        self.check_forbidden_replacements("lifecycle-receipts", "a read view that hands out what it wraps, or an order",
            "    pub fn cell(&self) -> &Cell { self.0.cell() }", ("    pub fn desk(&self) -> &LifecycleDesk { &self.0 }",))
        # A new request that asks nothing, one that asks too late, and one that hides under a wildcard.
        first = "            Request::Suspend(req) => {\n"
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

    def test_deadline_reporting_retains_continuous_trouble(self):
        self.check_rejected_replacements(
            "fired-row-dues", "a listed database clears only a resolved trouble and a retained trouble keeps its prior clock",
            "recent(named.last, now)", ("recent(named.since, now)",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a listed database clears only a resolved trouble and a retained trouble keeps its prior clock",
            "follow_name(followed.named.len(), before.is_some())", ("follow_name(followed.named.len(), false)",),
        )

    def test_fired_row_ticket_binds_the_subject_and_firing(self):
        self.check_rejected_replacements(
            "fired-row-dues", "a ticket writes the subject and positional firing once",
            ".bytes(&ids.0).bytes(&ids.1)", (".bytes(&ids.1).bytes(&ids.0)",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a ticket reads the subject and consumes exactly one firing",
            "read_firing(times, ids, certificate, decoder.finished())",
            ("read_firing(times, ids, certificate, true)", "read_firing(times, ids, None, decoder.finished())"),
        )

    def test_pending_dues_scope(self):
        """R78: an owner-scoped, coordinate-windowed pending-dues read resumes from a watermark at any cut."""
        self.check_rejected_replacements(
            "fired-row-dues", "pending due disclosure uses the selected owner image and its captured reader scope",
            "row_is_visible(&self.head, &self.read.view.handle().files(), row, scope).await",
            ("row_is_visible(&self.head, &self.read.view.handle().files(), row, None).await",),
        )
        for law, original, mutants in (
            ("a pending read reads only the owner its scope names, so one owner's pass neither waits for nor expires on another's (R78)",
             "pending_step::admits_owner(self.owner, HOME_OWNER)",
             ("true", "pending_step::admits_owner(None, HOME_OWNER)")),
            ("only a matching or unrestricted owner admits Home",
             "Some(owner) => owner == home,\n        None => true,",
             ("Some(owner) => owner != home,\n        None => true,",
              "Some(_) => true,\n        None => true,",
              "Some(owner) => owner == home,\n        None => false,")),
            ("never-placed deadline reads open no shard roots",
             "RowDeadlineIndex::new(access.registers.deadlines(), memory, access.cell.as_str(), Db(database));",
             ("RowDeadlineIndex::new(access.registers.deadlines(), memory, access.cell.as_str(), Db(other));",)),
            ("a snapshot checks the visibility of each pending home slot before keeping it",
             "scope.admits_coordinate(due_coordinate(head, &row.row)?) && self.due_stands(&row).await?",
             ("true", "scope.admits_coordinate(due_coordinate(head, &row.row)?)")),
            ("a pending continuation binds the roots of the owners in its scope alone (R78)",
             "let cursor_root = home_roots.and_then(|roots| home_cursor_root(roots, suspended));",
             ("let cursor_root = home_cursor_root(read.roots, suspended);",)),
            ("only a continuation is bound to its cut and roots; a watermark resumes at any cut (R78)",
             "if raw_progress && let Some(PendingResume::Cursor(position)) = &resume",
             ("if raw_progress && let Some(PendingResume::Cursor(position) | PendingResume::Watermark(position)) = &resume",)),
            ("a restore folded above a watermark's cut is reported, not resumed over (R78)",
             "if let Some(resumed_cut) = resumed_cut && let Some(undone) = head.state().meta.undone_restore(resumed_cut) {",
             ("if raw_progress && let Some(resumed_cut) = resumed_cut && let Some(undone) = head.state().meta.undone_restore(0) {",)),
            ("a due outside the scope's coordinate window is skipped before it is judged (R78)",
             "if scope.admits_coordinate(due_coordinate(head, &row.row)?) && self.due_stands(&row).await? {",
             ("if self.due_stands(&row).await? {",)),
            ("a due fired by a suspended write's armed deadline obeys the same coordinate window (R78)",
             "Ok(coordinate) if scope.admits_coordinate(coordinate) => deferred.push(row),",
             ("Ok(_) => deferred.push(row),",)),
            ("a pending due shares its declared cell with deadline owner routing (M13)",
             "due_coordinate(head, &row.row)?) && self.due_stands(&row).await?",
             ("0) && self.due_stands(&row).await?",)),
            ("a pending selection binds its coordinate window and a watermark with it (R78)",
             "digest.update(window.end().to_be_bytes());",
             ("let _ = window.end();",)),
            ("a pending selection binds its owner, and a watermark with it (R78)",
             "digest.update(owner.to_be_bytes());",
             ("let _ = owner;",)),
            ("a watermark is read back only under the selection it was issued for (R78)",
             "if !token_resumes(&watermark.selection_digest == binding, watermark.after.len()) { return Err(invalid_cursor()); }",
             ("if !token_resumes(true, watermark.after.len()) { return Err(invalid_cursor()); }",)),
            ("a pending read resumes from a continuation or a watermark, never both (R78)",
             "require_pair(request.continuation.is_some(), Bound::Excludes, request.watermark.is_some(),",
             ("require_pair(false, Bound::Excludes, request.watermark.is_some(),",)),
            ("pending dues authorize the captured row before collecting a page",
             "&& self.due_stands(&row).await? {\n                        rows.push(list(row));",
             ("{\n                        rows.push(list(row));",)),
            ("suspended pending dues authorize the captured row before collecting a page",
             "if self.due_stands(&row).await? {\n                        visible_deferred.push(list(row));",
             ("if true {\n                        visible_deferred.push(list(row));",)),
            ("a page's cut is opened by its own frame or the birth record, never by a bare seal",
             "read.view.handle().read_parked_cut_opening(cut, &read.log).await?",
             ("read.view.handle().adapter_exact_seal(cut).await?",)),
            ("a watermark advances only to the last disclosed row",
             "after: last.row.key() }",
             ("after: FiredKey::from_bytes(vec![]) }",)),
            ("paging context binds scope and masks independently of raw progress",
             "self.scope.paging_context(self.head.erasure_fingerprint())",
             ("self.scope.paging_context([0; 32])", "self.scope.paging_context(self.head.cut().basis.position().to_be_bytes())")),
            ("paging hashes only the versioned domain, reader and erasure mask",
             ".chain_update(self.reader.read_fingerprint()).chain_update(erasures)",
             (".chain_update(erasures)", ".chain_update(self.reader.read_fingerprint())")),
            ("a pending continuation or watermark is opened only through its authenticated envelope",
             "let payload = tokens.open_pending_dues(bytes).await.map_err(|_| reopen_pending_dues())?;",
             ("let payload = bytes.to_vec();",)),
            ("a pending continuation or watermark leaves through its authenticated envelope",
             ".seal_pending_dues(&payload).map(Bytes::from)",
             (".encode_pending_dues(&payload).map(Bytes::from)",)),
            ("pending due tickets are signed only from the projected page",
             "for due in page.rows {",
             ("for due in traversal.rows {",)),
            ("only unrestricted readers receive the captured deadline cut and its opening",
             "page_step::deadline_progress(raw_progress, page.cut, page.time_micros)",
             ("page_step::deadline_progress(true, page.cut, page.time_micros)",)),
            ("a stale pending cursor confirms the reader before naming the expired cut",
             "self.confirm_reader(database, admitted, &pool, &reader_scope).await?;\n                return Err(cursor_expired",
             ("return Err(cursor_expired",)),
            ("pending due delivery confirms both the capture and the admitted reader scope",
             "let page = capture.clear(page).await.map_err(capture_error)?;\n        self.confirm_reader(database, admitted, &pool, &reader_scope).await?;",
             ("let page = capture.clear(page).await.map_err(capture_error)?;",)),
        ):
            self.check_rejected_replacements("pending-dues-scope", law, original, mutants)

    def test_raw_deadline_disclosure_requires_unrestricted_visibility(self):
        for law, original, mutant in (
            ("deadline disclosure requires the same unrestricted read scope as native admission",
             "rtdb_auth::require_unrestricted_read(&capability.reader_scope())", "Ok(())"),
            ("deadline discovery checks the shared disclosure admission",
             "admit_deadline_disclosure(capability)?;", ""),
            ("armed discovery admits before opening its cursor or index",
             "Reply<(Cleared<proto::ArmedDeadlinesPage>, AnswerRelease)> {\n        let (watch, capability) = self.admit_deadline_discovery(&request.pool)?;",
             "Reply<(Cleared<proto::ArmedDeadlinesPage>, AnswerRelease)> {\n        let (watch, capability) = self.admit_feed_read(&request.pool)?;"),
            ("fired discovery admits before opening its cursor or index",
             "Reply<(Cleared<proto::FiredDeadlinesPage>, AnswerRelease)> {\n        let (watch, capability) = self.admit_deadline_discovery(&request.pool)?;",
             "Reply<(Cleared<proto::FiredDeadlinesPage>, AnswerRelease)> {\n        let (watch, capability) = self.admit_feed_read(&request.pool)?;"),
            ("pool watch polls admit deadline disclosure before reading feed evidence",
             "if database.is_none() {\n                row_deadlines::admit_deadline_disclosure(&capability)?;\n            }", ""),
            ("per-database subscriptions never open or sign row dues",
             "let (row_dues, closure) = if database.is_none() {\n                self.row_dues",
             "let (row_dues, closure) = if true {\n                self.row_dues"),
            ("watch session pool feeds admit deadline disclosure before reading feed evidence",
             "row_deadlines::admit_deadline_disclosure(&capability)?;\n        let feed",
             "let feed"),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "if let Some(slot) = index.named_slot(roots, deadline.id()).await? && admits(&slot.row) { standing.insert(at, slot); }",
             "if let Some(slot) = index.named_slot(roots, deadline.id()).await? { standing.insert(at, slot); }"),
            ("a due that ended because its row showed an erased version is not listed",
             "&& !deadline_has_ended(\n                &self.head, &self.read.view.handle().files(), &due.row, &due.role, due.slot.fired_at_micros,\n                &self.asked, &self.reader.views.opener().settings().memory,\n            ).await?", ""),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "&& !row_deadlines::deadline_has_ended(&head, &files, &slot.row, &slot.role, seen_at, &asked, &reader.views.opener().settings().memory).await?", ""),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "if !reads_rows(!standing.is_empty(), lineage == *db.0.as_bytes()) {", "if true {"),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "let head = view.admission().mask(&view.handle().applied_head().await?);", "let head = view.handle().applied_head().await?;"),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "source.handle().clear_family(&InflightBasis::of(&head), None, judged).await?.split()", "(judged, ())"),
            ("a listed deadline leaves only while its row stands under the family mask in force",
             "reads.fresh_read(DatabaseId::from(db.0), observed.writer_epoch.0, pool.as_str()).await?;", "reads.stale_read(DatabaseId::from(db.0)).await?;"),
            ("a pool feed page judges its row dues and names each database it could not judge",
             "clipped.extend(standing.beyond);", ""),
            ("armed, fired and pool feed deadlines pass one judgement",
             "self.heads.clear_deadlines(request.pool.as_str(), page.deadlines, |row| {", "old(page.deadlines, |row| {"),
            ("armed, fired and pool feed deadlines pass one judgement",
             "self.heads.clear_deadlines(request.pool.as_str(), page.dues, |_| true).await?.split()", "old(page.dues)"),
            ("a pool feed page judges its row dues and names each database it could not judge",
             "clipped.extend(standing.unjudged);", ""),
        ):
            self.check_rejected_replacements("fired-row-dues", law, original, (mutant,))

    def test_terminal_principal_revocation_mutants(self):
        for law, original, mutants in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', ('unchecked',)),
            ("the operator validates the principal width before recording its immutable row",
             'b.principal.as_slice().try_into()', ('unchecked',)),
            ("only operator dispatch admits a bounded terminal revocation",
             'http.uri().path() == path::REVOKE_PRINCIPAL', ('false',)),
            ("only operator dispatch admits a bounded terminal revocation",
             'CheckedRequestCodec::default(), limit, limit', ('CheckedRequestCodec::default(), None, None',)),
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
                "tokio::time::timeout(crate::timing::ACT_TIMEOUT, async {\n            let register = self.revocations();",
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
                "revocations_step::may_act(member, snapshot.get(&principal).is_some())",
                ("revocations_step::may_act(true, snapshot.get(&principal).is_some())", "revocations_step::may_act(member, false)"),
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
                ("shared: SharedRegisters::in_memory(), revocation_observations: Arc::default(),",),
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
            ("the shared chain and prefix verifier refuses foreign cells before looking up roots",
             "if self.cell != *roots.cell() {", "if false {"),
            ("advancing one cell's observation cannot use another cell's higher version",
             "last.cell() == roots.cell() && last.pool() == roots.pool()", "last.pool() == roots.pool()"),
            ("issuing a due ticket takes the signer from the fresh exact cell and pool",
             "set.cell() == cell && set.pool() == pool && started.until(ROOT_SET_REFRESH, &self.monotonic).is_some()",
             "set.pool() == pool && started.until(ROOT_SET_REFRESH, &self.monotonic).is_some()"),
        ):
            self.check_rejected_replacements("authz-root-observation-cell", law, original, (mutant,))

    def test_operator_plane_has_one_complete_service_and_preserves_client_lifecycle(self):
        def methods(package):
            schema = (ROOT / f"rust/proto/rtdb.{package}.v1.proto").read_text()
            return set(re.findall(r"^\s*rpc (\w+)\(", schema, re.M))

        commands = methods("operator")
        self.assertTrue({
            "Admin", "Move", "Drain", "RetirePool", "RevokePrincipal", "FinishBlock", "SetReservationLimits",
            "SetCellAccount", "GetCellAccount", "ListCellAccounts", "ResolveFenceActor", "SwapFenceLineage",
            "RebuildFenceRegisters", "ReadFenceRebuild", "DisposeFenceRebuildMember", "ReadCellRecovery",
            "ReadSurvivingRecoveryCertificate", "FenceRegionLoss", "ImportRegionLoss", "ReadGrantRoots",
            "RegisterGrantRoot", "RemoveGrantRoot", "WidenGrantRoot",
        } <= commands)
        self.assertEqual(commands & (methods("admin") | methods("data") | methods("cell")), {"SwapFenceLineage"})
        self.assertEqual(methods("admin"), {"CreateDatabase", "DeleteDatabase"})
        self.assertTrue({"Create", "Drop", "Fork", "DiscardFork", "Attach", "Restore", "SealTerminal",
                         "Suspend", "Resume"} <= methods("cell"))
        client = (ROOT / "rust/crates/adapter-api/src/client.rs").read_text()
        routes = dict(re.findall(r'pub const (\w+): &str = "/rtdb\.operator\.v1\.Operator/(\w+)";', client))
        server = (ROOT / "rust/crates/adapter-server/src/admin/operator.rs").read_text()
        self.assertEqual(set(routes.values()), commands)
        self.assertEqual(set(routes), set(re.findall(r'path::(\w+) =>', server)))
        self.assertEqual(set(routes), set(re.findall(r'unary!\(\w+, operator_paths::(\w+),', client)))

    def test_operator_authority_mutants(self):
        for law, original, mutant in (
            ("only a same-cell operator certificate admits a connection",
             'OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell))', 'unchecked'),
            ("only a same-cell operator certificate admits a connection",
             'let actor = CertifiedOperator::verify(self.control.trust(), chain, now)?;', 'unchecked'),
            ("administration requires a live operator of the exact cell",
             'actor.cell != *cell', 'unchecked'),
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
            ("the actor carries the certified name, key and cutoff",
             'key: operator.key()', 'unchecked'),
            ("each admin operation carries its typed target, write effect and exact request digest",
             'request: digest(request)', 'unchecked'),
            ("Control authorizes each exact admin command under current revocations",
             'self.authorize_operator(actor, administration::operation(&request)).await?', 'unchecked'),
            ("both receipts and the lifecycle desk use the certified actor",
             'principal: permit.actor().principal()', 'unchecked'),
            ("Move admits the certified actor before its desk can answer a no-op",
             'data_pool(to_pool.as_str())?;\n                self.require_operator(operator).await?;', 'unchecked'),
            ("admin checks current terminal membership at dispatch and release",
             'behind_what_stands(operator.permit.writes(), self.advance_operator(&operator.permit).await)?;', 'let _ = operator;'),
            ("terminal use claims under the same lock as observation advancement",
             'self.revocation_observations.claim(&observed, use_current)', 'unchecked'),
            ("operator Create retains the possession-backed creator and any explicit audience",
             'key_digest: actor.proved_key()', 'unchecked'),
            ("the operator listener performs mutual TLS before constructing the actor",
             'actor: OperatorActor::from_handshake(&certified)', 'unchecked'),
            ("maintenance rechecks the Control registration before each action",
             'self.agent.admits_control(peer).await', 'unchecked'),
            ("Control rechecks the operator permit before sending maintenance",
             'plane.advance_operator(permit).await', 'unchecked'),
            ("a block flush checks the grant before lookup and the current attachment before use",
             'check_attachment(&principal, &database, node,', 'unchecked'),
            ("operator requests check retired fields before dispatch",
             'CheckedRequestCodec::default()', 'ProstCodec::default()'),
            ("block flush passes the sole configured account and rejects a capability",
             'step::flush_account(capability, values.next(), values.next().is_some())', 'step::flush_account(false, values.next(), false)'),
            ("pool retirement uses the admitted grant and the requested mode under one permit",
             'retire_pool(permit, pool, mode, body.retry_key, chain)', 'retire_pool(permit, pool, mode, body.retry_key, Vec::new())'),
            ("client swaps reject retired operator selectors",
             'proto::SwapFenceLineageReply, CheckedRequestCodec::default()', 'proto::SwapFenceLineageReply'),
            ("operator replies check retired fields before release",
             'OperatorClient, CheckedReplyCodec, CheckedReplyCodec::new', 'OperatorClient, ProstCodec, ProstCodec::new'),
            ("each typed RPC advances its permit before release",
             'advance_operator(&$p).await', 'unchecked'),
            ("a read call of the operator service gets the read port alone",
             'let $reads = s.reads(); $call', 'let $reads = s; $call'),
            ("a write call of the operator service ends as a typed write status",
             'Write, WriteStatus, WriteStatus::into_status,', 'Write, Status, std::convert::identity,'),
            ("a node that ended a maintenance call without a typed error leaves it open",
             '.map_err(WriteStatus::of_node)', '.map_err(WriteStatus::refused)'),
            ("an operator's Move of a database that this node does not hold is no success",
             'HandedOver::NotHeld => Err(Anomaly::from_code(', 'HandedOver::NotHeld => Ok(()), _ => Err(Anomaly::from_code('),
            ("a handover that failed behind its fence may have moved the database",
             'Err(MayStand::behind(refused.unwrap_or_else(dispatch_unavailable)).into_anomaly())', 'Err(refused.unwrap_or_else(dispatch_unavailable))'),
            ("a move that sent its fence without an answer may have closed the segment",
             'behind_what_stands(true, fenced.and_then(rtdb_writer::FencedForMove::confirmed))', 'fenced.and_then(rtdb_writer::FencedForMove::confirmed)'),
            ("a failed park says from the writer whether its segment may be closed",
             'behind_what_stands(closed, parked)', 'parked'),
            ("a writer without a seat or with a seen fence may be fenced",
             'is_none_or(|seat| seat.stand().fence_seen())', 'is_some_and(|seat| seat.stand().fence_seen())'),
            ("only the owner of an edit can say that it was not applied",
             'Fate::Unknown { .. } => RefusalEffect::MayHaveApplied', 'Fate::Unknown { .. } => RefusalEffect::NotApplied'),
            ("only the owner of an edit can say that it was not applied",
             'None => Self(unsettled_write_status(status))', 'None => Self(status)'),
            ("the operator read port keeps the control plane private",
             "    plane: &'a ControlPlane,\n    home", "    pub plane: &'a ControlPlane,\n    home"),
        ):
            self.check_rejected_replacements("operator-authority", law, original, (mutant,))
        forged = "let actor = rtdb_trust::operator::OperatorActor::from_handshake(&forged);"
        forbid = next(check for check in json.loads((RULES / "operator-authority.json").read_text())["checks"]
                      if "forbid" in check)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "operator-authority.json"
            manifest.write_text(json.dumps({"checks": [forbid]}))
            for relative in ("rust/crates/adapter-server/src/admin/root_admin.rs", "rust/crates/trust/src/operator.rs",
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
             'cell-control/rtdb-cell/authority-cut/*"])}},',
             'cell-control/rtdb-cell/principal-receipt-birth/*"])}},'),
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
             "incarnation.as_u128(), roots.valid(), roots.version(), roots.roots().len()",
             "incarnation.as_u128(), roots.valid(), roots.version(), 0"),
            ("root admission receives the exact incarnation and checked set",
             "roots.valid(), roots.version()", "true, roots.version()"),
            ("the empty predecessor stays unpublished",
             "roots_step::is_published(roots.version())", "true"),
            ("a root edit needs the installed stream predecessor",
             ".ok_or_else(epoch_closed)?;", ".unwrap_or_else(|| unreachable!());"),
            ("a successor keeps the observed incarnation",
             "GrantRootRegisters::encode(observed.incarnation, &value)?", "GrantRootRegisters::encode(Uuid::new_v4(), &value)?"),
            ("the installed predecessor never changes incarnation",
             "roots_step::installed_epoch(held, incarnation.as_u128())", "held.is_some()"),
            ("a data host observes the stream it read",
             "PoolRoots::new(cell, pool, held.value.roots, signer).in_stream(stream)", "PoolRoots::new(cell, pool, held.value.roots, signer)"),
            ("the stream predecessor is installed before activation",
             "install_epoch(cell, plan.successor).await?;", ""),
            ("a root monitor never switches streams",
             "&& last.stream().is_none_or(|stream| roots.stream() == Some(stream))", ""),
            ("provenance needs the observed stream position at the admitted version",
             "if position.version() != database.positions.cell { return Err(invalid_grant()); }", ""),
            ("a configured grant id commits the account, key and contents",
             "rights: rights.bits(), control,", "rights: 0, control,"),
            ("Control opens the authority epoch before its first grant root",
             "let active = match plane.open_authority_epoch().await? {",
             "let active = match Ok::<_, Anomaly>(rtdb_cell::records::AuthorityEpoch::LegacyClosed)? {"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.position()?;\n                }\n                let grant = policy.grant_on(database);",
             "let _ = cell;\n                }\n                let grant = policy.grant_on(database);"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.position()?;\n            }\n            let grant = policy.grant_on(database);\n            if login_step::over_whole_database",
             "let _ = cell;\n            }\n            let grant = policy.grant_on(database);\n            if login_step::over_whole_database"),
            ("a cell node decides no configured read, write or revalidation at a drifted policy",
             "cell.position()?;\n                }\n                if let Some(credentials) = refresh {",
             "let _ = cell;\n                }\n                if let Some(credentials) = refresh {"),
            ("a configured write Permit records its grant id at the recorded policy position",
             "let grant = policy.grant_id_on(&actor, database);", "let grant = policy.grant_id_on(&actor, \"*\");"),
            ("a configured position is the revision that recorded the node's own digest",
             "Some(policy) if policy.digest() == digest => stream.position(policy.version()),",
             "Some(policy) => stream.position(policy.version()),"),
            ("Control records the configured policy after the assignment-root genesis",
             "plane.record_configured_policy(configured_access.policy_digest(&realm)?).await?;", "let _ = (&configured_access, &realm);"),
            ("the grant-root set carries accepted terminal revocations without removing or replacing a row",
             "for row in &self.revocations {\n            carried.observe(row.clone())?;\n        }",
             "for row in &self.revocations[..0] {\n            carried.observe(row.clone())?;\n        }"),
            ("a data host reads terminal revocations from its grant-root observation",
             "for row in self.roots.revocations() {", "for row in self.roots.revocations().iter().take(0) {"),
            ("Control carries each recorded terminal revocation into the grant-root stream",
             "self.carry_terminal_revocations().await.map_err(MayStand::behind)?;\n        Ok(row.revocation_id())", "Ok(row.revocation_id())"),
            ("Control carries each recorded terminal revocation into the grant-root stream",
             "self.carry_terminal_revocations().await.map_err(MayStand::behind)?;", "self.carry_terminal_revocations().await?;"),
            ("a carry of revocations that lost to another publication is repeated over the set that won",
             "if held.value.version() == lost_to {\n                return Err(error);\n            }", "return Err(error);"),
            ("Control start carries its accepted terminal revocations",
             "plane.carry_terminal_revocations().await?;", ""),
            ("Control carries what the published grant roots lack at a steady pace",
             "plane.run_revocation_carry(cancellation).await;", "let _ = (&plane, cancellation);"),
            ("a carry of revocations that keeps failing reaches an operator",
             "let open = failed.iter().map(|_| ()).collect();", "let open = BTreeSet::new();"),
            ("a configured session write records its configured provenance",
             "DatabaseAdmission::Configured(_) => principal.configured_provenance(database),", "DatabaseAdmission::Configured(_) => Ok(None),"),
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
             "if self.shutdown.is_cancelled() {",
             "if false {"),
            ("public liveness reports the running listener",
             '        HealthResponse { status: 200, body: "Alive." }',
             '        liveness(self.node.catalog().open_database_map().get(DEFAULT_DATABASE))'),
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
             "self.founder_authority(cell, Db(founder)).await",
             ("self.founder_authority(cell, member).await",)),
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
             "let act = if created_fresh && !continued { act } else { act.retried() };",
             ("let act = if created_fresh { act } else { act.retried() };",)),
            ("Control selects the initial founder bound from the exact birth reservation",
             "&& reserved.stale_work_bound_micros == request.stale_work_bound_micros)",
             ("&& true)",)),
            ("The create-only founder entry starts at revision one with the selected bound",
             "let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), initial_bound)?;",
             ("let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), StaleWorkBound::Undeclared)?;",)),
            ("A lowering retains the typed outcome without replacing the signed declaration",
             "FounderEditOutcome::Lowered => FounderOutcome::BoundLowered,",
             ("FounderEditOutcome::Lowered => FounderOutcome::Accepted(self.authority.clone()),",)),
            ("An operator raise keeps the exact client stamp and retry key under the Control principal",
             "key: rtdb_value::ordered_hex::hex_bytes(&retry_key),",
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

    def test_logical_predecessor_is_authenticated(self):
        shell = "founder-authority"
        for law, original, mutants in (
            ("the head binds its logical predecessor from its keeper seal and retains it across physical rolls",
             "let birth = if rolls.is_some() { birth } else { birth.after_seal(&next.head, epoch) };",
             ("let birth = birth.after_seal(&next.head, epoch);",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_pool_adoption_cannot_drop_the_active_slot_or_fired_index(self):
        self.check_rejected_replacements(
            "row-deadline-move", "the moved head preserves both committed deadline roots",
            "annex: head.annex == next.annex,",
            ("annex: true,",),
        )
        self.check_rejected_replacements(
            "row-deadline-move", "the deadline index is named by its cell and its database, and by no pool",
            "INDEX_PAGES.key(cell, &[&database.to_string()])",
            ("INDEX_PAGES.key(cell, &[pool.as_str(), &database.to_string()])",),
        )
        self.check_rejected_replacements(
            "row-deadline-move", "the destination arms what the moved head owes only after it adopted it",
            "self.stage_moved_dues(guard, fence.id()?, log, &head.head).await?;",
            ("",),
        )
        for original, mutant in (
            ("self.stage_moved_dues(guard, fence.id()?, log, &head.head).await?;", ""),
            ("self.stage_moved_dues(guard, fence.id()?, log, &head.head).await?;",
             "self.registers.timers().stage_database_move(guard, fence.database).await?;"),
            ("adopt_run::begin(expected_version, step, Arc::clone(&old))",
             "adopt_run::begin(expected_version, MoveStep::Fenced, Arc::clone(&old))"),
        ):
            self.check_rejected_replacements(
                "pool-due-move", "a retried move arms what an earlier attempt left out", original, (mutant,),
            )
        for law, original, mutant in (
            ("a stager checks its move again after its last write and takes back what a finished move left",
             "if is_given_back(staged.is_ok(), current.is_ok()) {", "if is_given_back(staged.is_ok(), true) {"),
            ("a review waits until no move is selected",
             "if log.move_control(&observed).await.map_err(rtdb_log::log_error)?.is_some() { return Ok(EndedCopies::Stored); }", ""),
            ("a whole index goes only on a record that nothing reads this database again",
             "if unread.database() != db.0 { return", "if false { return"),
            ("what a late stager left is judged against the head that was read after the listing",
             "        let (timers, fired) = named.unnamed(&copies);\n", "        return Ok(());\n"),
            ("a removal at a move asks the head that selects it",
             "if self.head.selects().await? { return Ok(()); }", "return Ok(());"),
            ("a finisher removes only the write it read before it checked the move",
             "                guard.check().await?;\n                self.store.delete_tagged(&REMOVABLE.removable_tag(&tag)?).await?;",
             "                self.store.delete_tagged(&REMOVABLE.removable_tag(&tag)?).await?;"),
            ("a move is taken off the head only after the source's copies are gone",
             "                selected.check().await?;\n", "                guard.check().await?;\n"),
            ("a settled disposal is proof only once its writer's last write has landed",
             "leases.after_late_writes().filter(", "Some(leases).filter("),
            ("a released loss is proof only once the last write of its fenced writer has landed",
             "UnreadHead::of_settled(self.database, self.lease_deadline, now)",
             "UnreadHead::of_settled(self.database, rtdb_log::WitnessedDeadline::from_micros(0), now)"),
            ("the record of an ended database carries the leases of its fenced writer",
             "FinalRetirement::from_keys(db_id, ending, leases, retired)?",
             "FinalRetirement::from_keys(db_id, ending, rtdb_log::WitnessedDeadline::from_micros(0), retired)?"),
        ):
            self.check_rejected_replacements("deadline-copies", law, original, (mutant,))

    def test_a_pool_move_never_completes_with_a_source_only_due(self):
        for law, original, mutants in (
            ("the writer park uses the same merge and home-history certification as the Cold park",
             "let writer_epoch = self.database.prepare_park().await?;",
             ("let writer_epoch = self.database.authority()?;",)),
            ("the destination pulls only the checked parked version from its admitted source",
             "log.adopt_move_at(old, fence.id()?).ours().await",
             ("from_log.adopt_move_at(old, fence.id()?).ours().await",)),
            ("publication and cleanup follow successful adoption",
             "CarryTold::Adopted(end_position),\n                    Ok(_) => CarryTold::Odd,",
             ("CarryTold::Adopted(end_position),\n                    Ok(_) => CarryTold::Adopted(0),",)),
            ("a source hands over and clears exact database and row subjects",
             'let prefix = format!("{root}{db}-");', ('let prefix = format!("{root}{db}/");',)),
            ("a handed over due is removed only at the generation that was listed",
             "self.clear_generation(marker, *generation, Clearing::Dispose).await?", ("self.clear_disposed(marker).await?",)),
            ("database obligations move and pool admission and cleanup invitations stay",
             "Self::Erasure | Self::Collect | Self::Maintenance | Self::PinExpiry",
             ("Self::Erasure | Self::Maintenance | Self::PinExpiry",
              "Self::Erasure | Self::Collect | Self::PinExpiry")),
            ("database obligations move and pool admission and cleanup invitations stay",
             "Self::AfterErase | Self::ScopeJob | Self::IndexExpiry => true,",
             ("Self::AfterErase | Self::ScopeJob => true,",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "let held = matches!(self.due_place(&work.marker).await, Ok(DuePlace::Held));",
             ("let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref()); let held = false;",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "if held {\n            if let Some(waiting) = timers.retime",
             ("if false {\n            if let Some(waiting) = timers.retime",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Away, None),",
             ("Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Here, None),",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "DuePlace::Held => return Ok(FireOutcome::NotYet),\n            DuePlace::Elsewhere(pool) => {",
             ("DuePlace::Held => return Ok(FireOutcome::NotYet),\n            DuePlace::Elsewhere(_) if false => {",)),
            ("a fenced source neither starts a due nor supersedes a pending copy",
             "match claim_end(fired, after) {\n            ClaimEnd::Discharge => timers",
             ("match claim_end(fired, PlaceAfter::Here) {\n            ClaimEnd::Discharge => timers",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "return Ok(if moving { DuePlace::Held } else { DuePlace::Here });", ("return Ok(DuePlace::Here);",)),
            ("the admitted route and the head's placement hold due fire outside the current pool",
             "Ok(DuePlace::away(holder, routed.as_ref()))", ("Ok(DuePlace::Held)", "Ok(DuePlace::Here)")),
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
             "        guard.check().await?;\n        timers.clear_left(&left).await?;", ("        timers.clear_left(&left).await?;",)),
            ("the source of a move arms what it holds in the destination, checks the move, and then removes the generation it read",
             "if registers.arm_database_dues(cell, db, None, &dues).await? != *guard.destination() {", ("if false {",)),
            ("a request for dues is judged for a live member of the asking pool, then counted, then decided from the records",
             "Needs::AskingPool => Membership::admits_published_peer(records, cell, wall, peer).await,", ("Needs::AskingPool => Ok(true),",)),
            ("a request for dues is judged for a live member of the asking pool, then counted, then decided from the records",
             "self.asked.take(&from, asked.works.len())?;", ("",)),
            ("every refusal before the right is proved is the same one",
             "Ok(asker) if may_ask(asker) => asker,", ("Ok(asker) => asker,",)),
            ("only a holder in the asking pool reaches the founder check",
             "self.observe(asked.asker).await?", ("self.observe(asked.database).await?",)),
            ("only a holder in the asking pool reaches the founder check",
             "asked_dues_step::family_check(held)", ("asked_dues_step::family_check(true)",)),
            ("a routed database must show departure instead of a terminal observation",
             "if routed { None }", ("if !routed { None }", "if routed { Some(true) }")),
            ("a routed database must show departure instead of a terminal observation",
             "self.departed(from, asked.database).await?", ("true", "self.departed(from, asked.asker).await?")),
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
            ("a departure uses the move first and otherwise the attachment of the same pool and database",
             "self.attached_from(from, database).await?", ("true",)),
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

    def test_pool_move_cannot_fire_in_the_source_pool_after_the_move_fence(self):
        shell = "row-deadline-move"
        self.check_rejected_replacements(
            shell, "a source invitation settles only when the published route matches the new head pool",
            "return Ok(ends_with_the_move(routed));",
            ("return Ok(true);",),
        )
        self.check_rejected_replacements(
            shell, "a source invitation settles only when the published route matches the new head pool",
            "route.value.pool.as_str() == observed.pool.name.as_str()",
            ("route.value.pool == *pool",),
        )
        self.check_rejected_replacements(
            shell, "source cleanup waits for the destination pool in the shared head",
            "if adopted.head.pool != destination.db.pool {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "destination work before the head exists remains eligible for retry",
            "rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })",
            ("rtdb_log::log_error(error)",),
        )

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
             "let intent = RouteIntent { nonce: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()), pool, write };",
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
             "None => (self.snapshot_route_tip(cell, pool).await?, None),",
             ("None => (self.route_tip(cell, pool).await?, None),",)),
            ("a listing tells a database whose route does not decode apart from one that left",
             "Indexed::Unknown(why) => unread.push(UnreadRoute { database, why }),", ("Indexed::Unknown(_) => {}",)),
            ("a route listing names each database whose route does not decode",
             "unread: page.unread.iter().map(wire_unread).collect(),", ("unread: Vec::new(),",)),
            ("a pool stays while a route that may name it does not decode",
             "(database, Indexed::Held(_) | Indexed::Unknown(_)) => return Ok(Some(database)),\n                    (_, Indexed::Elsewhere) => {}",
             ("(database, Indexed::Held(_)) => return Ok(Some(database)),\n                    (_, Indexed::Elsewhere | Indexed::Unknown(_)) => {}",)),
            ("the balancer passes over a database whose route does not decode and says so",
             "for unread in &snapshot.unread { self.passes_over(unread.database, pool); }", ("",)),
            ("a hold on a pool is named by its key alone",
             "if self.pool_segment_hold_key(pool, database)?.as_str() != key {", ("if false {",)),
            ("one bounded lookahead turn survives saturation without advancing ordinary admission",
             "let traversal = if free == 0 { &mut self.overflow.traversal } else { &mut self.admission };",
             ("let traversal = &mut self.admission;",)),
            ("each departure keeps its original tag through promotion and only completion permits release",
             "if let Err(error) = releases.records.release_pool_segments(&held).await {",
             ("releases.records.release_pool_segments(&held).await?; if false {",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_publication_keeps_fork_evidence_and_discard_bound_to_their_authority(self):
        for law, original, mutants in (
            ("the hosted discard passes its routed child and original feed and retry keys",
             "let order = fork_discard_order(self.desk.cell(), &self.pool, &req);",
             ("let order = wrong_order;",)),
            ("both hosted order digests come from the same reservation inputs",
             "feed_key: &req.feed_key, retry_key: req.retry_key.wire_bytes()",
             ("feed_key: &[], retry_key: req.retry_key.wire_bytes()", "feed_key: &req.feed_key, retry_key: [0; 32]")),
            ("the discard order is derived from the reservation's identity",
             ".chain_update(self.source.parent)", ("",)),
            ("the discard order is derived from the reservation's identity",
             ".chain_update(self.source.cut.position.to_be_bytes())", ("",)),
            ("the discard order is derived from the reservation's identity",
             ".chain_update([u8::from(stamp.is_some())])", ("",)),
            ("the discard order is derived from the reservation's identity",
             ".chain_update([u8::from(self.source.filtered)])", ("",)),
            ("both hosted order digests come from the same reservation inputs",
             "reservation: digests.reservation, decision: digests.decision",
             ("reservation: digests.decision, decision: digests.reservation",)),
            ("the discard order is derived from the reservation's identity",
             ".chain_update(self.pool.as_bytes())", (".chain_update(self.cell.as_bytes())", "")),
            ("the discard order is derived from the reservation's identity",
             ".chain_update(reservation)", (".chain_update(self.retry_key)",)),
            ("the discard order is derived from the reservation's identity",
             "rtdb/fork-discard/v2", ("rtdb/fork-reservation/v2",)),
            ("the reservation binds the original fork retry key",
             ".chain_update(self.retry_key)", (".chain_update([0; 32])",)),
            ("the receipt names the requested child in the reservation pool",
             "receipt.pool != order.pool", ("false",)),
            ("the receipt and unborn fence match the ordered digests",
             "receipt.reservation.as_ref() != expected.reservation", ("false",)),
            ("an unborn retirement names the ordered home child feed and decision",
             "fence.child.db != DbId(u128::from_be_bytes(child))", ("false",)),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, mutants)
        for original in (
            "record.feed_key == feed_key",
            "record.fork_source == Some(ForkSource { parent: target.parent, cut: target.cut })",
            "prepared.reservation == order.reservation",
            "prepared.filtered == target.filtered",
        ):
            self.check_rejected_replacements(
                "fork-discard-fence", "disposal checks the source, effective feed, original reservation and filter presence before admission",
                original, ("true",),
            )
        for original in (
            "record.fork_reservation_pool != named.fork_reservation_pool",
            "crate::lifecycle::desk::another_reservation(record, order, target, expected_feed_key)",
        ):
            self.check_rejected_replacements(
                "fork-discard-fence", "a discard runs only for the matching reservation feed key and source",
                original, ("false",),
            )
        self.check_rejected_replacements(
            "fork-discard-fence", "a discard writes no birth record for a fork that already ended",
            "|| self.heads.database_end(child).await?.is_some()),", ("|| false),",),
        )
        self.check_rejected_replacements(
            "fork-discard-fence", "a discard writes no birth record for a fork that already ended",
            "ForkDisposition::Ended { .. } | ForkDisposition::Expired => Found::EndsItself,",
            ("ForkDisposition::Ended { .. } | ForkDisposition::Expired => Found::Free,",),
        )
        self.check_rejected_replacements(
            "fork-discard-fence", "a discard ends a fork only under its own order and target",
            "if self.heads.selected_drop(child, head.version).await? != discard_evidence(order, target) {", ("if false {",),
        )
        self.check_rejected_replacements(
            "fork-discard-fence", "a discard records its end over its own claim",
            "if latest == Some(finished) { Told::Recorded(fence) }", ("if true { Told::Recorded(fence) }",),
        )
        self.check_rejected_replacements(
            "fork-discard-fence", "an expiry is written over nothing or over the claim that was read",
            "ForkDisposition::Attaching { .. } => Found::Attaching,", ("ForkDisposition::Attaching { .. } => Found::Claimed(prior),",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "fork filter lookup requires feed or current child read authority",
            "watch.confirm_fork_opening(&self.heads, &self.principal, id).await",
            ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the feed grant must cover the childs birth key and database",
            "let (admitted, key) = self.member_birth_key(node, principal, db)",
            ("let (admitted, key) = self.any_birth_key(node, db)",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the feed grant must cover the childs birth key and database",
            "let (child, key) = node.access.fork_opening_birth_feed_key(db, principal.tenant_member())",
            ("let (child, key) = node.access.fork_opening_birth_feed_key(db, None)",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the source reader and its parent birth key are checked before the child lookup",
            "!parent.access.admits(member) || !may_read(parent.birth.name.as_deref(), &key)?",
            ("!may_read(parent.birth.name.as_deref(), &key)?", "!parent.access.admits(member)"),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the reservation matches both child facts and returns the parent identity",
            "record.value.fork_source == Some(source),", ("true,",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the reservation matches both child facts and returns the parent identity",
            "record.value.feed_key == rtdb_log::feed_key::at_birth(feed_key, child.0),",
            ("record.value.feed_key == key,", "true,"),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "only a hidden audience has no vote",
            "let own = if own.is_hidden() {", ("let own = if !own.admits(member) {",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "one decision says whether the audience of a fork or of its parent admits a caller",
            "(ForkAudience::AsksParent, None) | (ForkAudience::Refuses, _) => Ok(false),", ("_ => Ok(true),",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "a fork filter opens for the audience that decides over the child",
            "self.fork_admits(&records, &child.access, &child.birth, member).await?", ("true",),
        )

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
             "if !pool_takes(intent.write.act(&slot.value.state), closed, retired) {",
             ("if false {", "if !pool_takes(intent.write.act(&slot.value.state), false, retired) {")),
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
             "RouteTold::Marked,\n                    _ => RouteTold::Odd,", ("RouteTold::Marked,\n                    _ => RouteTold::Marked,",)),
            ("a published route is marked at its source before its reservation is released",
             "{ RouteTold::Held } else { RouteTold::Over }", ("{ RouteTold::Over } else { RouteTold::Over }",)),
            ("A peer can act only for its selected source stamp, pools and phase",
             "source.route.stamp() == proof.source && selected == Some(proof.destination)\n                    && &source.route.pool == self.from && to == self.to",
             ("selected == Some(proof.destination) && &source.route.pool == self.from && to == self.to",
              "source.route.stamp() == proof.source && &source.route.pool == self.from && to == self.to"),),
            ("Source preparation checks the selected route after capturing the keeper version",
             "guard.check().await?;\n                let version = observed.head.version.0;",
             ("let version = observed.head.version.0;",)),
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
            "-> Reply<(proto::RouteSnapshotPage, AnswerRelease)> {\n        self.reads_the_cell()?;", ("-> Reply<(proto::RouteSnapshotPage, AnswerRelease)> {",),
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
             "may_bear(covers_pool(wanted.cover, pool), room,", ("may_bear(true, room,",)),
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
             "Some(birth) if birth.pool == self.pool => birth.held_until_micros,", ("Some(birth) => birth.held_until_micros,", "Some(birth) if birth.pool == self.pool => Some(i64::MAX),",)),
            ("the unbound timer ends no birth that its caller can still continue",
             'Some(pool) if pool == self.pool => Some(i64::MAX),', ('Some(_) => Some(i64::MAX),',)),
            ("the unbound timer ends no birth that its caller can still continue",
             'Some(_) => return Ok(Caller::Elsewhere),\n            None => match GenesisDatabase', ('Some(_) => None,\n            None => match GenesisDatabase',)),
            ("the unbound timer ends no birth that its caller can still continue",
             'Some(_) => return Ok(Caller::Elsewhere),\n                None => None,', ('Some(_) => None,\n                None => None,',)),
            ("the unbound timer ends no birth that its caller can still continue",
             'Some(self.heads.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.lo_micros())',
             ('Some(self.heads.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros())',)),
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
             '.is_some() || self.heads.birth_began(db).await?,', ('.is_some(),', '.is_some() || !self.heads.birth_began(db).await?,',)),
            ("the unbound timer spends no id under which nothing was recorded",
             'self.records.fork_disposition(&self.pool, db).await?.is_some() || self.heads', ('self.heads',)),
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
             'marker.kind == DueKind::Unbound) { return Ok(()); }', ('marker.kind == DueKind::Unbound) { return Ok(()); } return Ok(());',)),
            ("Control arms the timer of a birth by the time of the pool's keepers",
             'Some(&expires_at.to_string())', ('None',)),
            ("no birth record is written under an id that already has a head slot",
             'Ok(_) => return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{db} has a head"))),', ('Ok(_) => {}',)),
            ("a declared create arms its timer before its birth record",
             'self.reserve_birth(pool_ref, *planned, &birth).await?;', ('self.records.create_named(&self.cell, *planned, &birth).await?;',)),
            ("a first claim that meets the birth of the same reservation is answered as its retry",
             'let own = (held && created_fresh && !continued)', ('let own = (created_fresh && !continued)',)),
            ("only an unfinished declaration of the same birth keeps an id for genesis",
             'genesis_step::awaited(record.created, record.database.pool)', ('Some(record.database.pool)',)),
            ("a recovery barrier passes over a birth record without a route only when its head slot holds no database",
             'if self.unborn(db).await? { return Ok(None); }', ('if true { return Ok(None); }',)),
            ("a recovery barrier passes over a birth record without a route only when its head slot holds no database",
             'let Some(pool) = pool else { return Ok(false) };', ('let Some(pool) = pool else { return Ok(true) };',)),
            ("a birth is told only after its head was published",
             "self.bind_born(db, name).await?;\n                Told::Published", ("Told::Published",)),
            ("a birth is told only after its head was published",
             "if !view.standing.is_unbound() { return Ok(Told::Found(Found::Published)); }", ("return Ok(Told::Found(Found::Published));",)),
            ("a birth is told only after its head was published",
             "SealOp::CommitStanding { expected_version: version, next_standing: standing.bound() }",
             ("SealOp::CommitStanding { expected_version: version, next_standing: standing }",)),
            ("the unbound timer ends no published birth",
             "Ok(Some(view)) if view.standing.is_unbound() => Found::Unpublished(view),", ("Ok(Some(view)) => Found::Unpublished(view),",)),
            ("an End without an order compares a head that nobody was told of",
             "return if committed.standing.is_unbound() { Ok(()) }", ("return if true { Ok(()) }",)),
            ("each birth is born with the mark that nobody was told of it",
             "Standing::at_birth().encode()?;", ("Standing::default().encode()?;",)),
            ("each birth is born with the mark that nobody was told of it",
             "if log.scoped_heads().is_none() { return Ok(row_deadlines.into()); }", ("return Ok(row_deadlines.into());",)),
            ("only the last write of the Move of an attach publishes a moved fork",
             "matches!(guard.authority(), rtdb_cell_records::records::MoveAuthority::PreparedFork(_))", ("true",)),
            ("a birth that finds its database ended frees the name only after a drop",
             "NameNext::Serves | NameNext::Keep => {}\n            NameNext::Free => self", ("NameNext::Serves | NameNext::Keep | NameNext::Free => self",)),
            ("that another birth holds an id is told only to a caller that reaches it",
             "Some(self.reads.require_reach(capability, actor, database).await)",
             ("Some(Ok(()))",)),
            ("an anomaly alone never tells that another birth holds an id",
             "Kind::Forbidden(ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken) => Reason::Forbidden(Empty {}),",
             ("Kind::Forbidden(ForbiddenKind::IdTaken) => Reason::DatabaseIdTaken(Empty {}),",)),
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
            ("a fence of a refused move never takes the head",
             "retired: standing.retired_move(id),", ("retired: false,",)),
            ("a fence of a refused move never takes the head",
             "quarantined: standing.is_quarantined(),", ("quarantined: false,",)),
            ("a source holds its pool and reads the refusal of the move before it fences",
             "self.records.hold_pool_segments(&self.pool, db).await?;\n                Told::Held(leaving)", ("Told::Held(leaving)",)),
            ("a source holds its pool and reads the refusal of the move before it fences",
             "if observed.head != head { return Err(head_moved(db, \"the settled Move cut changed\")); }", ("",)),
            ("a source refuses a move over the head it read before it checked the route",
             "if fenced.is_none() { return self.commit_standing(db, version, &next).await; }",
             ("if fenced.is_none() { return self.commit_standing(db, self.read_standing(db).await?.0, &next).await; }",)),
            ("a source refuses a move over the head it read before it checked the route",
             "let freed = log.finish_move(&observed, id, next.encode()?)",
             ("let observed = log.observe_head().await.map_err(log_error)?;\n                let freed = log.finish_move(&observed, id, next.encode()?)",)),
            ("a source refuses a move over the head it read before it checked the route",
             "let next = standing.step(StandingEvent::RetireMove { id, fenced }).map_err(StandingRefusal::into_anomaly)?;",
             ("let next = standing.clone();",)),
            ("a client's Move is put to its source only where that excludes it, and a stopped one after any failure",
             "Judge::Always, name, source.pool.clone(),", ("Judge::Excluded, name, source.pool.clone(),",)),
            ("a client's Move is put to its source only where that excludes it, and a stopped one after any failure",
             "Judge::Excluded, name, source, destination,", ("Judge::Always, name, source, destination,",)),
            ("a balance move that was given back is not ordered again before its wait is over",
             "if self.waits_after_return(route.database, &to) { return Ok(None); }", ("",)),
            ("a balance move that was given back is not ordered again before its wait is over",
             "all.insert((work.db, work.to.clone()), next);", ("",)),
            ("a source is marked only once no head selects its move",
             "Told::Selected { step, head: SelectingHead { adopted, fence } }",
             ("Told::Selected { step: MoveStep::Adopted, head: SelectingHead { adopted, fence } }",)),
            ("a source is marked only once no head selects its move",
             "held.is_none_or(|(held, _)| held != id)", ("true",)),
            ("a head that selects a move answers no refusal of it",
             "        log.require_not_moving(&observed.head).await.map_err(log_error)?;\n        if observed.head.pool != log.db.pool {\n            return Err(self.records.departure(",
             ("        if observed.head.pool != log.db.pool {\n            return Err(self.records.departure(",)),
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
             "candidate_domain == domain\n"
             "                        && pressure.get(pool).is_some_and(|load| load.accepts(source_load, database))",
             ("pressure.get(pool).is_some_and(|load| load.accepts(source_load, database))", "candidate_domain == domain")),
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

    def test_quarantine_cancels_only_the_unadopted_move(self):
        law = "an authenticated quarantine clears only the unadopted Move and preserves the adopted digest"
        for original, mutant in (
            ("let incident = self.records.read_quarantine_evidence(&self.cell, db, &mark.evidence_digest).await?;",
             ""),
            ("|| excludes_dispute(&observed.head.value, incident, local.verifier.as_ref())", "|| true"),
            ("owner.finish_move(&observed, id, fence.standing.encode()?).await",
             "owner.compare_control_annex(observed.head.clone(), fence.standing.encode()?).await"),
            ("fence.original_digest = Some(fence.selected_digest(&observed.head)?);",
             "fence.original_digest = None;"),
        ):
            self.check_rejected_replacements("route-journal", law, original, (mutant,))

    def test_an_unnamed_fork_publishes_only_for_its_reservation_owner(self):
        for law, original, mutants in (
            ("fork attachment is owned by the original reservation",
             "if caller.in_pool(pool, Some(reservation_receipt)) != CallerStep::Held {", ("if caller.in_pool(pool, None) != CallerStep::Held {",)),
            ("fork attachment is owned by the original reservation",
             "if prior.owner == *reservation_receipt && prior.name.as_deref() == route_name && prior.audience == *audience",
             ("if prior.name.as_deref() == route_name && prior.audience == *audience",
              "if prior.owner == *reservation_receipt")),
            ("a reserved birth alone can publish after admission closes",
             "(reference.pool.clone(), RouteWrite::PublishBirth)", ("(reference.pool.clone(), RouteWrite::ReserveBirth)",)),
            ("a fork reserves and adopts its destination before publication",
             "Told::Reserved { moves: at != *pool, at }",
             ("Told::Reserved { moves: false, at }",)),
            ("a fork reserves and adopts its destination before publication",
             "Ok(LifecycleOutcome::PoolMoved { .. }) => Told::Carried(at),", ("Ok(_) => Told::Carried(at),",)),
            ("a fork reserves and adopts its destination before publication",
             "Err(why) if why.is(&Kind::Conflict(ConflictKind::ForkDiscardSelected)) => Told::Refused(why),", ("",)),
            ("an attach is claimed with the placement that it can use, and is finished from its claim alone",
             "self.require_fork_placement(pool, placement).await?;", ("",)),
            ("an attach is claimed with the placement that it can use, and is finished from its claim alone",
             "                    placement: placement.clone(),\n", ("",)),
            ("an attach is recorded as finished only after its source is marked",
             "Err(why) => Told::NotMarked { fork, why },", ("Err(_) => Told::Marked(fork),",)),
            ("an attach is recorded as finished only after its source is marked",
             "Some(ForkDisposition::Attached { .. }) => Told::Marked(fork),\n                _ => Told::Open,",
             ("Some(_) => Told::Marked(fork),\n                _ => Told::Open,",)),
            ("a fork attach that two scans in a row find is finished without its client",
             "(child, self.desk.complete_attach(pool, child, budget).await)",
             ("(child, self.desk.records().fork_disposition(pool, child).await)",)),
            ("the scan for stopped attaches lists every claim of the preparation pool that has not ended",
             "Ok(Some((child, attach)))", ("Ok(None)",)),
            ("due recovery proceeds independently of client replay or membership changes",
             "() = self.recover_attaches() => {}", ("",)),
            ("an attach is claimed with the placement that it can use, and is finished from its claim alone",
             "AttachName::Taken | AttachName::Overtaken => continue,",
             ("AttachName::Taken => continue,\n                        AttachName::Overtaken => return Err(fork_ended()),",)),
            ("no move is reserved for a fork while its attach is open",
             "self.require_no_open_attach(cell, database).await?;", ("",)),
            ("a pool retires only over a scan that follows its drain and finds no route, attach, timer or segment",
             "if !draining {", ("if false {",)),
            ("a pool retires only over a scan that follows its drain and finds no route, attach, timer or segment",
             "if let Some(database) = self.route_in_pool(cell, pool).await? {", ("if let Some(database) = None {",)),
            ("a pool retires only over a scan that follows its drain and finds no route, attach, timer or segment",
             "if let Some(child) = self.attach_in_pool(pool).await? {", ("if let Some(child) = None {",)),
            ("a pool retires only over a scan that follows its drain and finds no route, attach, timer or segment",
             "if let Some(timer) = self.armed_timer(pool).await? {", ("if let Some(timer) = None {",)),
            ("an attach asks whether its pool drains only after its claim stands",
             "return self.withdraw_claim(pool, db, claimed, closed).await;", ("let _ = closed;",)),
            ("the end of a fork is written before its reservations are given up",
             "if let Some(binding) = self.record_attach_end(pool, db, |_| true).await? {",
             ("if let Some(binding) = self.fork_disposition(pool, db).await?.and_then(|attach| attach.value.binding().cloned()) {",)),
            ("the end of a fork is written before its reservations are given up",
             "if !super::life_step::kept_long_enough(*seen, now_millis, ENDED_ATTACH_KEPT_MILLIS) { return Ok(()); }", ("",)),
            ("a fork is prepared only in a pool that does not drain once its timer stands",
             "                self.records.require_open_route_pool(&self.cell, &self.pool).await?;\n                Told::PoolOpen",
             ("                Told::PoolOpen",)),
            ("the attach of a lost fork ends before its slot is vacated",
             "self.end_lost_attach(cell, previous).await?;", ("",)),
            ("the receipt of an attach whose claim ended does not refuse another name",
             "(held.outcome.is_some(), held.request_fingerprint == fingerprint)",
             ("(held.outcome.is_some(), false)", "(false, held.request_fingerprint == fingerprint)")),
            ("the receipt of an attach whose claim ended does not refuse another name",
             "(binding.owner == *owner, binding.name.as_deref() == name.map(DatabaseName::as_str))",
             ("(true, binding.name.as_deref() == name.map(DatabaseName::as_str))", "(binding.owner == *owner, true)")),
            ("the receipt of an attach whose claim ended does not refuse another name",
             "delete_unfinished_receipt(pool, receipt_key, held.request_fingerprint)",
             ("delete_unfinished_receipt(pool, receipt_key, fingerprint)",)),
            ("an attach refusal closes only on the selected discard and readable disposition of that child",
             "attach_abandoned(selected, disposition)", ("attach_abandoned(true, disposition)", "attach_abandoned(selected, Ok::<_, ()>(Some(true)))")),
            ("an attach refusal closes only on the selected discard and readable disposition of that child",
             ".await.map(|found| found.map(|state| state.value.never_attached()))", (".await.map(|_| Some(true))", ".await.or(Ok::<_, ()>(None)).map(|_| Some(true))")),
            ("the receipt of an attach whose claim ended does not refuse another name",
             "        Ok(freed.goes_on)\n", ("        Ok(false)\n",)),
            ("only the call that deleted the claim says that nothing of the attach remains",
             "if ended.is_deleted() {", ("if true {",)),
            ("an attach is claimed with the placement that it can use, and is finished from its claim alone",
             "budget: &DispatchBudget) -> AfterApply<AttachEnd> {", ("budget: &DispatchBudget) -> Result<AttachEnd> {",)),
            ("source sealing requires completed destination admission",
             "let carried: AfterApply<LifecycleOutcome> = async {", ("let carried: Result<LifecycleOutcome> = async {",)),
            ("what an attach reserved is given up unless the attach is read as open after it",
             "Some(ForkDisposition::Attaching { binding: open }) if open == *binding => Told::Open,",
             ("Some(ForkDisposition::Attaching { .. }) => Told::Open,",)),
            ("what an attach reserved is given up unless the attach is read as open after it",
             "self.records.release_fork_placement(&self.cell, child, binding.name.as_deref()).await?;\n                Told::Released",
             ("Told::Released",)),
            ("a fork reserves and adopts its destination before publication",
             "self.dispatcher.dispatch(&at, publish, budget).await?",
             ("self.dispatcher.dispatch(pool, publish, budget).await?",)),
            ("fork route publication is authorized at its chosen destination",
             "|| records.birth_pool(cell, db).await?.as_ref() != Some(&pool)", ("|| false",)),
            ("attach publishes one route with or without a name",
             "self.records.publish_unnamed_route(&self.cell, &self.pool, db).await?,", ("{},",)),
            ("unpublished forks do not yield an admission birth key",
             "binding.filter(|binding| binding.access.admits(member))",
             ("binding",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_the_fired_index_never_misses_a_pending_fire(self):
        record = "registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await?;"
        self.check_rejected_replacements(
            "fired-row-dues", "a fire records its fired index entry before the head CAS that publishes it",
            record, ("", "let _ = registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await;"),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a pool move indexes the pending fires of the head that the destination adopted",
            "registers.fired_dues().reconcile_move(guard, &pending).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a parked restore re-indexes the restored pending fires",
            "registers.fired_dues().reconcile(pool, db, &stored.fired, &pending, &armed).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "an awake restore re-indexes the restored pending fires",
            "self.registers.fired_dues().reconcile(&self.pool, db, &stored.fired, &fired, &armed).await", ("Ok(())",),
        )
        for law, original, mutant in (
            ("an index without its secret is damaged and never empty",
             "self.secrets()?.open(self.database, self).await?.ok_or_else(", "self.secrets()?.open(self.database, self).await?.unwrap_or_else("),
            ("a page of the deadline index is stored sealed for its own name",
             "let sealed = self.written_subkeys().await?.seal(&key, &bytes)?;", "let sealed = bytes;"),
            ("a root of the deadline index is stored sealed",
             "let sealed = self.written_subkeys().await?.seal(&self.root_place(), &root.encode())?;", "let sealed = root.encode();"),
            ("a timer names its row only by a digest under a key of the database",
             "TimerId(uuid::Builder::from_custom_bytes(self.0.keyed_name(&slot)).into_uuid())", "TimerId(event)"),
            ("the secret of a database is created once and read back",
             "record.create(wrapped.into()).await?;", ""),
        ):
            self.check_rejected_replacements("deadline-copies", law, original, (mutant,))
        for original in ("if born.is_none() { return Ok(Some(child)); }", "Err(Refusal::NotFound) => return Ok(Some(child)),"):
            self.check_rejected_replacements(
                "deadline-copies", "the deadlines of an ended database stay until every birth from it has its head", original, ("",),
            )
        self.check_rejected_replacements(
            "deadline-copies", "an arm of a row deadline always writes its register",
            "marks, extends, marker.kind == DueKind::RowDeadline);", ("marks, extends, false);",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "every record writes its keys also where they stand",
            "while self.store.cas(Expected::at(key, stored.as_ref())?, encode_envelope(FIRED_FORMAT, due)?).await? == CasOutcome::Conflict {", ("while false {",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a fired entry is forgotten only at the writes it was listed at",
            "if !self.store.delete_tagged(&REMOVABLE.removable_tag(tag)?).await?.is_absent() { return Ok(false); }", ("self.store.delete(&removable_key(tag.key())?).await?;",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a parked restore records the fires it brings back before the head names them",
            "for fired in &restored.refired {", ("for fired in [] {",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a restore arms the timers that it owes and names the fires that it brings back",
            "refired.extend(rtdb_row_deadlines::refired_timers(&held, &restored).iter().map(RowDeadlineDue::from));", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a restore decides its wakes by the enrollments that it returns to",
            "woken = Some(taken.decide(&registry, rewind.marker, keys)?)", ("woken = Some(taken.decide(&owner.registry, rewind.marker, keys)?)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a pool database never restores over a log without scoped heads",
            "if log.scoped_heads().is_none() && self.database.options.due_reporter.is_some() {", ("if false {",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the work a member still owes an erase starts before the incident",
            "if (lapsed || drive != Drive::Waits)", ("if lapsed",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a parked member is woken only for an erase its newest root does not show",
            "if !writer_helps.await? { return Ok(()); }", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a listed timer is cleared only at the write it was listed at",
            "if let Wanted::Listed(tag) = wanted && index.tag != *tag { return Ok(Told::Rearmed); }", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a review clears timers only after the head moved",
            "if !clear_unnamed(registers, &unnamed, &unfired).await? || from.is_some() { head = moved; continue; }",
            ("", "if !clear_unnamed(registers, &unnamed, &unfired).await? || false { head = moved; continue; }"),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the head lets go of the checkpoints of an erased row before the listing leaves out what it names",
            "if changed && index.owes_scrub(roots, kept.oldest).await? { head = observed; continue; }", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "only a head that moved after the listing lets the sweep delete",
            "Ok(moved) if rtdb_row_deadlines::fences_publication(before.0, moved.version.0) => moved,", ("Ok(moved) => moved,",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "only a version after the erase and under no mask gives a counted key to live data",
            "counted_row_stands(ended, self.reflected_at, at.1, self.shown(table, iid, at))",
            ("counted_row_stands(Ended::Versions, self.reflected_at, at.1, self.shown(table, iid, at))",
             "counted_row_stands(ended, self.reflected_at, at.1, true)"),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a counted row is live only in the present table and under no mask",
            "!predates_generation((self.generation)(table), Some(version))", ("true",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a counted row is live only in the present table and under no mask",
            "current.then(|| self.masks.erases(table, iid, time, version, ordinal))",
            ("Some(false)", "current.then_some(false)"),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase that names single versions of a counted row reaches its counter",
            "versions.chain(whole)", ("whole", "versions"),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase that names single versions of a counted row reaches its counter",
            "combine_end(*prior, more)", ("more", "*prior"),
        )
        self.check_rejected_replacements(
            "deadline-copies", "unknown counter reach stays distinct from a known empty ledger",
            "counter_needed(reached)", ("counter_needed(Some(reached.unwrap_or_default()))",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a member retires its images only once no kept census declaration names an erased row",
            "&& let Some(held) = self.census_names_erased(", ("&& let Some(held) = self.no_census(",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a member retires its images only once no kept root holds a turn from before the erase",
            "if kept.is_some() && let Some(held) = self.turns_before(member, reflected_at).await? {",
            ("if kept.is_some() && let Some(held) = self.turns_before(member, position).await? {",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "writer need is read at the resolved image version",
            "Ok(retained::needs_writer(turn))", ("Ok(false)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "missing images keep a root in the holder review",
            "if !retained::needs_writer(turn) { continue; }",
            ("if turn.is_none() || !retained::needs_writer(turn) { continue; }",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a root that cannot be read counts as one that holds a turn",
            ".is_none_or(|image| image.reservation_register().holds_turn_from(reflected_at));",
            (".is_some_and(|image| image.reservation_register().holds_turn_from(reflected_at));",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the turns of every kept root are read, not only those of the newest",
            "            if holds { held = Some(ImagesHeld::Turns { current }); }\n", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a section built beside later rows is judged by the events it follows",
            "reached.extend(derived(self.kind(), site, erased, may_end, |file| {",
            ("reached.extend(derived(self.kind(), site, erased, may_hold, |file| {",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a turn from before an erase is one whose sequence is at or below it",
            "self.reservations.range(..=through).next().is_some()", ("self.reservations.range(..through).next().is_some()",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a review held by a census declaration says which entries to drop",
            "CensusKey { entries: named }", ("CensusKey { entries: BTreeSet::new() }",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the declaration of a filtered birth leaves below the floor",
            "Arc::make_mut(birth).aggregate = Aggregate::empty(CensusRegister::ungrouped());", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "what compacts below a floor forgets declarations too",
            "next.census_mut().forget_below(floor);", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "what compacts below a floor forgets declarations too",
            "next.index_mut().erasure.compact_settlements(floor);", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "what compacts below a floor forgets declarations too",
            "if let Some(series) = next.instant_series().compact_below(floor)? { next.index_mut().instant_series = series; }", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a head whose floor rises compacts below it",
            "self.meta.compact_below(floor).map_or_else(|_| Arc::clone(&self.meta), Arc::new)", ("Arc::clone(&self.meta)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a counter is judged by every entry that names a row the erase ended",
            "erases.push(subjects);", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a place is live only by a row known to be there and under no mask",
            "identifies_place(alone, told, iid.0[..4] == own) && self.shown", ("self.shown",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the group and the prefix witness belong to this same place",
            "all(|other| prefix(other) != own)", ("any(|other| prefix(other) != own)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "live expiry evidence follows the exact key and the end under review",
            "seek::expires_key(place, at, id)", ("seek::expires_key(place, 0, id)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "only a readable end of this row can release the selected expiry entry",
            "ShownEnd::Never | ShownEnd::Unread => None,", ("ShownEnd::Never | ShownEnd::Unread => Some(*at),",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "only a readable end of this row can release the selected expiry entry",
            "named_end(*at, left, taken(key, *at))", ("named_end(*at, left, Some(false))",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a wake on an erased place keeps the review owed",
            "if !ended && let Some(held) = waits_for_wake(&index, db, [roots, retained], kept, places).await? { return Ok(held); }",
            ("return Ok(EndedCopies::Cleared);",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase whose rows nothing records can have ended one at any place",
            "(unnamed || !self.shares_erase(member, issuer, position).await?)", ("unnamed",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase by unit is proven on another history only past a resolution that lies in it",
            "mask, self.entries.is_some(), resolution)",
            ("mask, false, resolution)", "mask, self.entries.is_some(), mask)",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase by unit is proven on another history only past a resolution that lies in it",
            "IssuedRows::Owed => return None,", ("IssuedRows::Owed => return Some(ordered),",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an erase by unit is proven on another history only past a resolution that lies in it",
            "image.contains_origin(Basis::new(*database.as_bytes(), at))",
            ("true",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "every review of an erase reads its resolutions from the ledgers of the whole chain",
            ".chain([member])",
            ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "every review of an erase reads its resolutions from the ledgers of the whole chain",
            "self.ancestors(member).await?.into_iter().chain([member])",
            ("[member].into_iter()",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "the rows a member inherited from a fork are named by that fork's resolution",
            "{ entries.extend(named.map(|at| (ancestor, at))); }", ("{}",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "an ended deadline is judged by a head read after its timers were listed",
            "if !named.contains(event) { timers.clear_listed(listed).await?; }", ("timers.clear_listed(listed).await?;",),
        )
        for original, replacement in (
            ("for (enrollment, generation) in index.reaction_conversions_due(next).await? {", "for (enrollment, generation) in index.reaction_conversions_due(pre_roots).await? {"),
            ("if let Some(at_micros) = index.next_automatic_expiry(next).await? {", "if let Some(at_micros) = index.next_automatic_expiry(pre_roots).await? {"),
            ("reporter.arm_row_expiry(self.database.options.database, at_micros).await?;", "let _ = at_micros;"),
        ):
            self.check_rejected_replacements(
                "deadline-copies", "a parked restore arms its conversions and its first row expiry from the roots it returns, before the head names them",
                original, (replacement,),
            )
        self.check_rejected_replacements(
            "deadline-copies", "a parked restore arms its dues after its receipt and before its private park",
            "forks.expose_restore(log, epoch, sealed, recorded, admission).await?;", ("",),
        )
        self.check_rejected_replacements(
            "deadline-copies", "a parked restore arms its deadlines before the head names them",
            "for timer in &restored.armed {", ("for timer in [] {",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a write forgets the fired slots it ended only after its append settled",
            "settle_reservation(&self.log, Some((seat, self.append))).await?;",
            ("let _ = settle_reservation(&self.log, Some((seat, self.append))).await;", "",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "the settle that forgets ended fires follows the append",
            "reserved.settle(&self.seat).await.map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(error)))?;", ("",),
        )

    def test_the_fired_index_forgets_only_what_is_no_longer_pending(self):
        self.check_rejected_replacements(
            "fired-row-dues", "a write ends every fired slot pending before it and not pending under that firing after it",
            "edits.ended.push(FiredRow { row: row.clone(), role: (*role).to_owned(), slot: *fired });", ("",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "the pool forgets every fired slot a settled write ended",
            "if !named.contains(event) { fired.forget_listed(listed).await?; }", ("", "fired.forget_listed(listed).await?;"),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader lists an entry only while its slot holds that event fired and pending",
            "match index.named_slot(roots, due.timer.id).await? {",
            ("match index.first_slot(roots).await? {",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader keeps an entry whose fire or adoption may still land",
            "Some(NamedSlot { slot: Slot::Armed(_), .. }) => FiredStanding::Unlisted(entry_left(EntrySeen::Armed)),",
            ("Some(NamedSlot { slot: Slot::Armed(_), .. }) => FiredStanding::Unlisted(entry_left(EntrySeen::NoSlot)),",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader keeps an entry whose fire or adoption may still land",
            "Err(Refusal::NotFound) => return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::NoHead))),",
            ("Err(Refusal::NotFound) => return Ok(FiredStanding::Unlisted(entry_left(EntrySeen::NoSlot))),",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "readers hide and retain the fired projection until route publication",
            "if self.registers.control_records().holds_incoming_dues(&self.cell, pool, due.db).await? {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "readers hide and retain the fired projection until route publication",
            "let routed_away = route.is_some_and(|route| route.value.pool != *pool);",
            ("let routed_away = true;",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader forgets only the entry it listed before it read the head again",
            "if let FiredStanding::Unlisted(EntryLeft::Forget) = self.fired_standing(pool, &listed.due).await?", ("if true",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a page examines at most its scan of the selection's fired index",
            "let want = (FIRED_DEADLINE_SCAN - examined).min(rtdb_cell_due::fired_dues::LIST_PAGE);",
            ("let want = rtdb_cell_due::fired_dues::LIST_PAGE;",),
        )
        for law, original, mutants in (
            ("a walk of the databases with a fire applies the caller's authority before it counts, verifies or names one",
             "if !admits.admits(&due).await? { return Ok(FirstFired::Refused); }", ("",)),
            ("a walk of the databases with a fire leaves a database only at a pending due, unjudged by name or at its last entry",
             "JudgedFired::Nothing => {}", ("JudgedFired::Nothing => return Ok(FirstFired::Nothing),",)),
            ("a walk of the databases with a fire applies the caller's authority before it counts, verifies or names one",
             "if !admits.admits_database(db).await? { return Ok(FirstFired::Refused); }", ("",)),
            ("a walk of the databases with a fire leaves a database only at a pending due, unjudged by name or at its last entry",
             "JudgedFired::Unjudged => return Ok(FirstFired::Unjudged),", ("JudgedFired::Unjudged => return Ok(FirstFired::Nothing),",)),
            ("a page of one fired due per database passes the common judgement and goes on at the first due it withheld",
             "standing.unjudged.extend(unjudged);", ("",)),
            ("a page of armed deadlines names the databases that the listing or the judgement could not tell",
             "        unjudged.extend(page.unjudged);\n", ("",)),
            ("a page of fired deadlines names the databases that the listing or the judgement could not tell",
             "standing.unjudged.extend(page.unjudged);", ("",)),
            ("a database whose head moved on is read again and one that cannot be read is named",
             "break Judgement::Unjudged;", ("return Err(error);",)),
            ("a fired deadline that cannot be judged names its database and ends no page",
             "JudgedFired::Unjudged => { unjudged.insert(entry.db); }", ("JudgedFired::Unjudged => {}",)),
            ("a walk of the databases with a fire leaves a database only at a pending due, unjudged by name or at its last entry",
             "return Ok(FirstFired::Stopped(timer));", ("return Ok(FirstFired::Nothing);",)),
            ("a page of one fired due per database passes the common judgement and goes on at the first due it withheld",
             "stopped.or(resume)", ("resume",)),
            ("a page of armed deadlines names the databases that the listing or the judgement could not tell",
             "unnamed_entries: Some(page.unnamed),", ("unnamed_entries: Some(0),",)),
            ("a page of fired deadlines names the databases that the listing or the judgement could not tell",
             "unnamed_entries: Some(unnamed),", ("unnamed_entries: Some(0),",)),
            ("a key of the fired index that names no database is counted by the page and ends none",
             "let Some(entry) = entry else {\n                    unnamed += 1;", ("let Some(entry) = entry else {",)),
            ("a name in the walk of the databases with a fire that is no database's is counted, and a stray timer names its database",
             "*strayed = true;", ("",)),
            ("a name in the walk of the databases with a fire that is no database's is counted, and a stray timer names its database",
             "                    unnamed += 1;\n", ("",)),
            ("only a refusal that speaks of the whole pool, or of none, is not laid to the database that was read",
             "        Refused::OfDatabase\n    };", ("        Refused::OfPool\n    };",)),
            ("a fired deadline that cannot be judged names its database and ends no page",
             "*silent = left;", ("",)),
            ("the pool watch names the databases that it does not read once nothing answers",
             "                clipped.insert(db);\n                continue;", ("                continue;",)),
            ("the pool watch names the databases that it does not read once nothing answers",
             "pool_watch_step::due_limit(silent, fired.len(), ROW_DUES_PER_PAGE)", ("Some(ROW_DUES_PER_PAGE)",)),
            ("the pool watch names the databases that it does not read once nothing answers",
             "pool_watch_step::silence_left(silent, read.silent, rtdb_cell::head_access::SILENT_DATABASES)", ("silent",)),
            ("both pages follow the databases that they name, so that one that stays is told to an operator",
             "        self.heads.unjudged.page(&unjudged, standing.deadlines.iter().map(|(armed, _, _)| armed.db), watch.monotonic.now());\n", ("",)),
            ("a key of the due queue that may be a row deadline and cannot be read is counted by the page and told to an operator",
             "                            unnamed += 1;\n", ("",)),
            ("a key of the fired index that names nothing is told to an operator and ends no listing",
             "if named.is_none() { self.strays.tell(\"fired deadlines\", key); }", ("",)),
        ):
            self.check_rejected_replacements("fired-row-dues", law, original, mutants)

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
                "let current = self.members.current(&account).await?;\n            if !current.is_some_and(|record| record.state == CellAccountState::Open) {",
                "let current = self.members.current(&account).await?;\n            if current.is_none() {",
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
                "vec![Resource::TypedRegisters, Resource::AllHeadObjects, Resource::AllHeadAnnexes], Condition::Unconditional",
                "vec![Resource::Root(\"rtdb/*\"), Resource::AllHeadObjects, Resource::AllHeadAnnexes], Condition::Unconditional",
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Self::AllHeadObjects => vec![cell_prefixes(Part::Id(&cell)).heads.pattern()],',
                'Self::AllHeadObjects => vec!["registers/head/*".into()],',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Resource::AllHeadObjects => one(cell_prefixes(cell).heads.pattern()),',
                'Resource::AllHeadObjects => one("registers/head/*".into()),',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Self::TypedRegisters => vec![typed_registers_path()],',
                'Self::TypedRegisters => vec!["rtdb/*".into()],',
            ),
            (
                "unconditional typed register writes are denied in their physical space",
                'Resource::TypedRegisters => one(typed_registers_path()),',
                'Resource::TypedRegisters => one("rtdb/*".into()),',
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
                'one(locator.path(binding, literal))',
                'one(format!("rtdb/cell/{binding}/*"))',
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
                "if logkeeper_net::s3_denied(status, error.as_service_error().and_then(ProvideErrorMetadata::code)) {\n        return Err(Anomaly::from(rtdb_blob::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() }));",
                "if logkeeper_net::s3_denied(status, error.as_service_error().and_then(ProvideErrorMetadata::code)) {\n        return Ok(None);",
            ),
            (
                "a denied issuer point read is the typed storage denial, never absence",
                "if logkeeper_net::s3_denied(status, error.as_service_error().and_then(ProvideErrorMetadata::code)) {\n        return Err(Anomaly::from(rtdb_blob::Error::PermissionDenied { key: key.to_owned(), message: error.to_string() }));",
                "if logkeeper_net::s3_denied(status, error.as_service_error().and_then(ProvideErrorMetadata::code)) {\n        return Err(unavailable(error));",
            ),
            (
                "only a 404 with NoSuchKey proves an issuer record is absent",
                "Some(404) if matches!(error.as_service_error(), Some(GetObjectError::NoSuchKey(_))) => Ok(None),",
                "_ if matches!(error.as_service_error(), Some(GetObjectError::NoSuchKey(_))) => Ok(None),",
            ),
            (
                "the issuer requests a complete S3 record",
                ".customize().interceptor(logkeeper_net::CompleteS3Read)",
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
             "prefix_list_id    = var.cell.trusted_prefix_lists.ipv6", "prefix_list_id    = null"),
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
             "MemberAddressError::Ipv4 | MemberAddressError::Ipv4Mapped => errors::MEMBER_IPV4,",
             "MemberAddressError::Ipv4 | MemberAddressError::Ipv4Mapped => errors::ADDRESS_KIND,"),
            ("socket addresses use Logkeeper's member contract",
             "logkeeper_proto::member_address(address).map(drop).map_err(member_address_refusal)", "Ok(())"),
            ("literal endpoints use Logkeeper's member contract",
             "match logkeeper_proto::member_endpoint(endpoint) {", "match endpoint.parse::<SocketAddr>() {"),
            ("all DNS answers are checked before dialing",
             "for addr in &addrs {\n        addr.require_member_family()?;\n    }", ""),
            ("a concrete member bind is checked before the transport is opened",
             "addr.require_member_family()?;\n        self.0.bind(addr).await", "self.0.bind(addr).await"),
            ("peer TLS checks the remote IP before admitting identity",
             "stream.peer_addr().require_member_family()?;", ""),
            ("an advertised IP is checked before publication",
             "rtdb_net::check_member_endpoint(&endpoint)?;", ""),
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
            "membership", "data peer admission checks the authenticated scope and tests the lease after the exact key read",
            "let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;\n        let now = rtdb_cell_records::timing::wall_millis(wall);",
            ("let now = rtdb_cell_records::timing::wall_millis(wall);\n        let advertisement = records.read_member(pool, &NodeId::new(peer.node.to_string())).await?;",),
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
            "trusted_prefix_list_ids = toset([var.trusted_prefix_lists.ipv6])",
            ("trusted_prefix_list_ids = toset([])",),
        )
        self.check_forbidden_replacements(
            shell, "Logkeeper owns keeper admission", 'module "keepers" {',
            ('resource "aws_vpc_security_group_ingress_rule" "keeper_trusted" {}\n\nmodule "keepers" {',),
        )
        self.check_rejected_replacements(
            shell, "the RTDB keeper transport uses Logkeeper's directory",
            "logkeeper_net::connect(transport_identity, directory.discovery().clone())",
            ("logkeeper_net::connect(transport_identity, direct_addresses)",),
        )
        self.check_forbidden_replacements(
            shell, "RTDB has no keeper family fallback",
            "hints, cell, zones.names().to_vec(), scale.node_buckets, rtdb_effects::system::wall(), [],",
            ("hints, cell, zones.names().to_vec(), scale.node_buckets, rtdb_effects::system::wall(), [], Family::Ipv4,",),
        )

    def test_logkeeper_head_writes_stay_within_the_nodes_storage_domain(self):
        shell = "logkeeper-head-domains"
        for law, original, mutant in (
            ("head resources derive only from the registered domain",
             'Resource::DomainHeads => one(domain_prefixes(cell, domain).heads.pattern())',
             'Resource::DomainHeads => one(cell_prefixes(cell).heads.pattern())'),
            ("the node swap is an If-Match put of only heads in its domain",
             'vec![Resource::DomainHeads, Resource::DomainHeadAnnexes], Some(Condition::CompareAndSwap)',
             'vec![Resource::AllHeadObjects], Some(Condition::CompareAndSwap)'),
            ("the node create requires absence within its registered domain",
             'vec![Resource::DomainHeads, Resource::DomainHeadAnnexes], Some(Condition::CreateOnly)',
             'vec![Resource::AllHeadObjects], Some(Condition::CreateOnly)'),
            ("the cell IAM domain comes from the declared storage domain",
             'domain      = var.storage.domain', 'domain      = "other"'),
            ("the cell renders member head grants in its single storage domain",
             'domain       = local.domain', 'domain       = "other"'),
            ("the cell renders member head grants in its single storage domain",
             'node     = local.registers_policy.member_node\n', 'node     = local.registers_policy.node\n'),
            ("member register grants preserve action conditions and match the account scoped role",
             'op => merge(try(jsondecode(grants[0].rule).Condition[op], {}), try(local.member_conditions[jsondecode(grants[0].roles)[0]][op], {}))',
             'op => try(jsondecode(grants[0].rule).Condition[op], {})'),
            ("member register grants preserve action conditions and match the account scoped role",
             'jsonencode([grant.rule, grant.roles]) => grant...', 'jsonencode([grant.rule]) => grant...'),
            ("pool task role head grants inherit the cell domain",
             'domain     = var.cell.domain', 'domain     = "other"'),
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
             'failed = self.records.confirm_pool_domain(&self.pool, opened).await.err();', 'failed = None;'),
            ("a process that waits to enter takes no work",
             'if self.opened.is_some() && !self.entered.load(Ordering::Acquire) { mark_draining(&mut role, true); }', ''),
            ("a process that may not enter tells it as an incident and ends",
             'let _ = tokio::time::timeout(self.config.ttl, self.withdraw()).await;\n                    return Err(error);', 'continue;'),
            ("a process that runs has entered",
             'if !self.enter(&cancellation).await? { return Ok(()); }', 'let _ = self.enter(&cancellation).await;'),
            ("a node replays its served log and settles its claims only after it entered its pool",
             'if let Err(error) = served.recover_served().await {', 'if let Err(error) = served.run_served(cancellation.clone()).await {'),
            ("a node retires keys only after it entered its pool",
             'driver.spawn(async move { retiring.start_retirements() });', 'retiring.start_retirements()?;'),
            ("no component starts before the process entered its pool",
             '() = entered.cancelled() => {}', '() = std::future::ready(()) => {}'),
            ("only an entry, or a process that enters no pool, lets the components start",
             'if !self.enters { self.entered.cancel(); }', 'self.entered.cancel();'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

        self.check_forbidden_replacements(
            shell, "cell and pool IAM do not enumerate a Terraform pool inventory",
            'node     = local.registers_policy.member_node\n',
            ('node     = concat(local.registers_policy.member_node, var.node_pools)\n',),
        )

        swap_condition = '["${registers}/head/${domain}/*"], ["${registers}/head-annex/${domain}/*"]))}, "Condition": {"Null": {"s3:if-match": "false"'
        for root in ("cell", "pool"):
            self.check_rejected_replacements(
                shell, f"the rendered {root} swap targets only the registered domain", swap_condition,
                (swap_condition.replace("${domain}/", ""), swap_condition.replace('"false"', '"true"')),
            )
            self.check_forbidden_replacements(
                shell, f"a rendered {root} allow cannot write wildcard head prefixes",
                swap_condition, (swap_condition.replace("${domain}/", ""),),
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
                "[\"rtdb\", cell, \"control\"] if home =>",
                "[\"rtdb\", cell, \"control\"] =>",
            ),
            (
                "the issuer rejects another accounts pool namespace",
                "if (home && cell_account.is_some()) || (!home && cell_account != Some(account)) {",
                "if home && cell_account.is_some() {",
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
            ("Root::Membership => {}", "Root::Membership => root.include(keys, &data, None),"),
            ("for place in places {", "for place in &selection.places {"),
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
        self.check_rejected_replacements(
            "pool-feed", "a head retry depends on consuming the held segment end",
            "if retry_head(applied) {", ("if true {",),
        )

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
            "FeedEnd::Corrupted | FeedEnd::MalformedFrame { .. } => FeedFault::Corrupted,",
            ("FeedEnd::Corrupted | FeedEnd::MalformedFrame { .. } => return None,",),
        )

    def test_pool_envelope_preserves_the_cell_gate_and_the_published_estimates(self):
        self.check_rejected_replacements(
            "membership", "the serving envelope checks the principal before reading its publication",
            "CellRead::Envelope, self.principal.capability(), false",
            ("CellRead::Envelope, None, false", "CellRead::Journal, self.principal.capability(), false"),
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
        for law, original, mutant in (
            (
                "only a drained keeper range supplies a page horizon",
                "is_some_and(|held| !sampled.contains_key(&held.range_id))",
                "is_none()",
            ),
            (
                "the horizon vector includes live and waiting successor ranges without inventing timestamps",
                ".chain(&position.pending_merges).map(|cursor|",
                ".map(|cursor|",
            ),
            (
                "a page claims completeness only with a sweep's claim",
                "named_in_pages: claim.as_ref().map(Claim::pages),",
                "named_in_pages: None,",
            ),
            (
                "a sweep takes its databases and the pages that named them together",
                "let pages = state.pages;",
                "let pages = state.pages + 1;",
            ),
            (
                "an advance is told only to a reader that the audience of its database admits",
                "cursors.get(&id).map(|held| held.admitted)",
                "cursors.get(&id).map(|_| true)",
            ),
            (
                "only a consumed change with authenticated cursor and matching birth can trigger a due probe",
                "birth.witness.genesis.db.same_database(&change.db),",
                "true,",
            ),
            (
                "only a consumed change with authenticated cursor and matching birth can trigger a due probe",
                "pool_watch_step::notify_due(applied,",
                "pool_watch_step::notify_due(Applied::Consumed,",
            ),
            (
                "a linked head borrows a stamp only through the cut decision and a repeated seal needs quorum",
                "pool_watch_step::head_cut(prior, at, cut.time_micros, lost)",
                "pool_watch_step::head_cut(prior, at, cut.time_micros, true)",
            ),
            (
                "a linked head borrows a stamp only through the cut decision and a repeated seal needs quorum",
                "SealStep::Duplicate => false,",
                "SealStep::Duplicate => true,",
            ),
            (
                "a cursor that a request brought proves no audience",
                "HeldCursor { cursor, admitted: false, _memory: None }",
                "HeldCursor { cursor, admitted: true, _memory: None }",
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
                "FirstRead::Missing => {\n                        not_covered.insert(database);",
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
                "shard_horizons: Vec::new(), owner_counters,",
                "shard_horizons: wire_horizons(&feed_page.horizons, sweeps), owner_counters,",
            ),
            (
                "a full subscription page carries no horizon from its undelivered tail",
                "}, full, delivered.as_ref(), delivered.as_ref()).await;",
                "}, full, delivered.as_ref(), Some(&feed_page.position)).await;",
            ),
            (
                "repair keeps its original span pinned until its final page",
                "at: next,",
                "at: encode_cursor_token(&through_cursor, &through_vec),",
            ),
        ):
            self.check_rejected_replacements("pool-feed", law, original, (mutant,))

    def test_pool_feed_moves_cursors_per_range_and_drains_and_expands_closed_ranges(self):
        more = "a More page advances only its own range's cursor"
        self.check_rejected_replacements("pool-feed", more, "if &next_cursor.range_id != range_id {", ("if false {",))
        self.check_rejected_replacements("pool-feed", more, "*slot = next_cursor;", ("next.cursors.push(next_cursor);",))
        drained = "a range leaves the position only as the drained one, after its terminal page is decoded"
        self.check_rejected_replacements(
            "pool-feed", drained, "next.cursors.retain(|c| &c.range_id != drained_id);", ("next.cursors.clear();",))
        self.check_rejected_replacements(
            "pool-feed", drained, "if !position.cursors.iter().any(|c| &c.range_id == drained_id) {", ("if false {",))
        self.check_rejected_replacements(
            "pool-feed", drained, "decode_advances(selection, page.entries, &mut changes)?;",
            ("if matches!(page.end, RangePageEnd::More { .. }) { decode_advances(selection, page.entries, &mut changes)?; }",),
        )
        successors = "every successor in the interval is held live or pending at its exact start cursor"
        self.check_rejected_replacements(
            "pool-feed", successors, "next.pending_merges.push(cursor.clone());", ("let _ = cursor;",))
        self.check_rejected_replacements(
            "pool-feed", successors, "if !intersects_selection(&cursor.range_id.interval, selection) {", ("if true {",))
        merge = "a merged successor is activated only once no live cursor overlaps it"
        self.check_rejected_replacements("pool-feed", merge, "if blocked_by_live {", ("if false {",))
        busy = "a keeper refusal or malformed answer fails the page"
        self.check_rejected_replacements(
            "pool-feed", busy, "\n                    return Err(FeedPollError::KeeperRefused(r));", ("\n                    break;",))
        self.check_rejected_replacements(
            "pool-feed", busy, "\n                            return Err(FeedPollError::KeeperRefused(r));",
            ("\n                            break;",),
        )

    def test_an_oversized_cell_item_settles_alone_unless_it_exceeds_transport(self):
        law = "a Cell page accepts an oversized first item and defers the next unless the item alone exceeds transport"
        self.check_rejected_replacements(
            "pool-feed", law, "room(self.first.is_none(), self.bytes, bytes, target, transport_bytes)",
            ("room(false, self.bytes, bytes, target, transport_bytes)", "room(self.first.is_none(), 0, bytes, target, transport_bytes)",
             "room(self.first.is_none(), self.bytes, bytes, target, usize::MAX)"),
        )

    def test_a_cell_byte_spill_keeps_the_initial_live_keeper_sample(self):
        self.check_rejected_replacements(
            "pool-feed", "a byte spill narrows the original live keeper sample",
            "FeedWindow::Live(Some(&sampled))", ("FeedWindow::Live(None)",),
        )

    def test_pool_head_replay_uses_the_admitted_sample(self):
        stays_at_ceiling = "bounded replay uses only the sampled retained span and completes only at its ceiling"
        self.check_rejected_replacements(
            "pool-feed", stays_at_ceiling, "to: Some(end.at.clone()), limit: remaining, selection",
            ("to: None, limit: remaining, selection", "to: Some(cursor.at.clone()), limit: remaining, selection"),
        )
        self.check_rejected_replacements(
            "pool-feed", stays_at_ceiling, "&& position.cursors.iter().all(|cursor| through.cursors.contains(cursor));",
            (";",),
        )
        self.check_rejected_replacements(
            "pool-feed", "replay passes the admitted original start and sampled ceiling to Cell",
            "through: &request.through_position,", ("through: &request.after_position,",),
        )
        self.check_rejected_replacements(
            "pool-feed", "a replay without a start is refused before dispatch",
            'request.after.ok_or_else(|| invalid_request_status("missing head replay start"))?', ("request.after.unwrap_or_default()",),
        )
        self.check_rejected_replacements(
            "pool-feed", "bounded replay checks each comparable endpoint against the ceiling before any retained read",
            "&& !self.source.admits_replay_bounds(cursor, end)", ("&& false",),
        )
        self.check_rejected_replacements(
            "pool-feed", "bounded replay validates returned progress before decoding and settlement",
            "remaining -= scanned;", ("remaining -= changes.len();",),
        )
        self.check_rejected_replacements(
            "pool-feed", "bounded replay settles a proved prefix before a later gap",
            "if !advanced {", ("if true {",),
        )
        self.check_rejected_replacements(
            "pool-feed", "keeper replay validates the exact nested ceiling and source order before routing",
            "after.owner == through.owner && after.generation == through.generation && after.seq > through.seq", ("false",),
        )

    def test_pool_feed_replays_losses_as_explicit_reset_and_never_skips_entries(self):
        self.check_rejected_replacements(
            "pool-feed",
            "a hole in retained entries refuses replay",
            ("let span = ReplaySpan { to: Some(keeper_floor), limit: remaining, selection };\n"
             "                    match self.source.replay(cursor, &span).await {"),
            (("let span = ReplaySpan { to: Some(keeper_floor), limit: remaining, selection };\n"
              "                    match self.source.replay(&RangeCursor { range_id: cursor.range_id.clone(), at: span.to.clone().unwrap_or_default() }, &span).await {"),),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a hole in retained entries refuses replay",
            "if from_replay {",
            ("if false && from_replay {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "if advanced || !changes.is_empty() {\n                                // Settle the verified prefix, including one with no selected changes;\n                                // do not advance `cursor`, so the next read surfaces `Reset`.\n                                return Ok(FeedPage {\n                                    changes,\n                                    horizons: page_horizons(&pos, &sampled),\n                                    position: pos,\n                                    continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::More,\n                                });\n                            }",
            ("",),
        )
        for original, mutant in (
            ("if advanced || !changes.is_empty() {", "if !changes.is_empty() {"),
            (("*held = next_cursor;\n"
              "                        advanced = true;"), "*held = next_cursor;"),
            ("advanced |= next_pos != pos;", "advanced |= !changes.is_empty();"),
        ):
            self.check_rejected_replacements(
                "pool-feed", "a settled position preserves even an empty prefix before a gap",
                original, (mutant,),
            )
        self.check_rejected_replacements(
            "pool-feed",
            "a keeper page with examined work cannot reuse its continuing cursor",
            "if examined != 0 {",
            ("if !changes.is_empty() {", "if false {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "continuity: Continuity::Reset {\n                                    reason: ResetReason::Gap {\n                                        range: gap.range,\n                                        from: gap.from,\n                                        to: gap.to,\n                                    },\n                                },",
            ("continuity: Continuity::Continuous,",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::More,",
            ("continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::CaughtUp,",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a feed page reports More unless every live cursor reported no further advance",
            "end: if remaining == 0 { FeedPageEnd::More } else { FeedPageEnd::CaughtUp },",
            ("end: FeedPageEnd::CaughtUp,", "end: if changes.is_empty() { FeedPageEnd::CaughtUp } else { FeedPageEnd::More },"),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "ReplayEnd::Continue => proto::pool_head_replay_page::Remainder::Continuation(encoded.clone()),",
            ("ReplayEnd::Continue => proto::pool_head_replay_page::Remainder::Complete(Empty {}),",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "pool_watch_step::replay_end(gap, page.end == FeedPageEnd::More)",
            ("pool_watch_step::replay_end(gap, false)",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "limit = pool_watch_step::retry_limit(index, limit).ok_or_else(incomplete)?;",
            ("let _ = index;\n            return Ok(AppliedPage { changes, position: page.position, continuity: page.continuity, end: page.end });",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "Applied::AwaitingPredecessor => return Err(incomplete()),",
            ("Applied::AwaitingPredecessor => {}", "Applied::AwaitingPredecessor => continue,"),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay refuses with history loss only on a Reset, naming only the lost range",
            "let lost = lost.interval.intersect(&range).ok_or_else(incomplete)?;",
            ("let lost = range.clone();",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay refuses with history loss only on a Reset, naming only the lost range",
            "Continuity::Reset { reason: ResetReason::Gap { range: lost, .. } } => Some(lost),",
            ("Continuity::Reset { .. } => None,",),
        )
        self.check_forbidden_replacements(
            "pool-feed",
            "a second history-loss refusal in pool watch or replay",
            "Applied::AwaitingPredecessor => return Err(incomplete()),",
            ("Applied::AwaitingPredecessor => return Err(Reason::PoolHeadReplayHistoryLoss(Default::default())),",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "expired-range replay returns a resumable repaired position",
            "position: Some(position),\n        };\n        changes.check_transport",
            ("position: None,\n        };\n        changes.check_transport",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "expired-range replay returns a resumable repaired position",
            "let encoded = Bytes::from(page.position.encode()",
            ("let encoded = Bytes::from(start_pos.clone().unwrap_or_default().encode()",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay starts at the decoded continuation when it is present",
            'Some(bytes) => Some(FeedPosition::decode(&bytes).map_err(|_| invalid_request_status("invalid head replay continuation"))?),',
            ("Some(_) => None,",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay passes the admitted original start and sampled ceiling to Cell",
            "continuation: request.resume.as_ref(),",
            ("continuation: None,",),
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
        self.check_rejected_replacements(
            "pool-feed",
            "every selected head or lifecycle transition reaches the replay page",
            "let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root).map_err(|e| {\n            FeedPollError::MalformedFrame { detail: e.to_string() }\n        })?;\n        out.push(FeedChange {",
            ("let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root).map_err(|e| {\n            FeedPollError::MalformedFrame { detail: e.to_string() }\n        })?;\n        if matches!(kind, FeedChangeKind::RowDue { .. }) { continue; }\n        out.push(FeedChange {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "every selected head or lifecycle transition reaches the replay page",
            "decode_advances(selection, page.entries, &mut changes)?;",
            ("let _ = (selection, page.entries);",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "the pinned span refuses a position below its durable replay floor",
            "Err(Refusal::CursorExpired { .. } | Refusal::NotFound) => {",
            (
                "Err(Refusal::NotFound) => {",
                "Err(Refusal::CursorExpired { .. } | Refusal::NotFound | Refusal::Corrupted) => {",
            ),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "the pinned span refuses a position below its durable replay floor",
            "log.advance_replay_vector(&floor)\n                        .await\n                        .map_err(ReadRangeError::KeeperRefused)?",
            ("log.advance_replay_vector(&floor).await.unwrap_or_default()",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "the pinned span refuses a position below its durable replay floor",
            "return Err(ReadRangeError::CursorExpired {\n                    keeper_floor: encode_cursor_token(&floor, &floor_vec),\n                });",
            ("return Ok(RangePage { entries: Vec::new(), end: RangePageEnd::More { next_cursor: cursor.clone() } });",),
        )
        replay_law = "keeper replay stops before selected coordinates without a historical opening"
        self.check_rejected_replacements(
            "pool-feed", replay_law,
            "span.selection.iter().any(|interval| interval.contains(change.feed_key.as_bytes()))",
            ("false", "true"),
        )
        self.check_forbidden_replacements(
            "pool-feed", "keeper repair substituting a mutable head register for a historical transition",
            "let next = if page.more {",
            ("let _ = self.tier.scoped_heads();\n        let next = if page.more {",),
        )
        self.check_rejected_replacements(
            "pool-feed", "keeper replay charges excluded coordinates before settling a position",
            "remaining -= examined;", ("remaining -= changes.len();",),
        )
        ceiling_law = "keeper replay validates the exact nested ceiling and source order before routing"
        self.check_rejected_replacements(
            "pool-feed", ceiling_law, "resume.through.as_slice() != to_bytes", ("false",),
        )
        self.check_rejected_replacements(
            "pool-feed", ceiling_law,
            "through_vec.get(source).copied().unwrap_or(0) < after",
            ("through_vec.get(source).copied().unwrap_or(0) <= after", "false"),
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = (ROOT / "rust/crates/pool-feed/src/lib.rs").read_text()
            target = root / "rust/crates/pool-feed/src/lib.rs"
            target.parent.mkdir(parents=True, exist_ok=True)
            mutated = source.replace(
                "let read_result = self.source.read(cursor, read_limit).await;",
                "let _ = self.source.current_head(cursor);\n            let read_result = self.source.read(cursor, read_limit).await;",
                1,
            )
            self.assertNotEqual(mutated, source)
            target.write_text(mutated)
            manifest = root / "pool-feed.json"
            check = next(check for check in json.loads((RULES / "pool-feed.json").read_text())["checks"]
                         if "a writer, keeper, or current head lookup in range replay" in check.get("forbid", {}))
            manifest.write_text(json.dumps({"checks": [{"paths": check["paths"], "forbid": check["forbid"]}]}))
            failures = check_shell(SourceTree(root), manifest)
            self.assertEqual(len(failures), 1, failures)
            self.assertIn("forbidden a writer, keeper, or current head lookup in range replay", failures[0])

    def test_drop_deadlines_state_the_configured_bound(self):
        shell = "drop-deadline"
        default = "rtdb_history::erasure_time::LEGAL_ERASURE_BOUND"
        for law, original, mutants in (
            ("the drop deadline uses checked native erasure arming and refuses overflow",
             "legal_erase_by_bound(admitted, legal_erasure_bound)",
             ("legal_erase_by_bound(admitted, std::time::Duration::ZERO)",)),
            ("every drop a desk admits is stamped with the bound the desk was configured with (K11)",
             "DropRecord::stamp(fork_time_lo_micros, self.legal_erasure_bound, origin, holds)",
             (f"DropRecord::stamp(fork_time_lo_micros, {default}, origin, holds)",
              "DropRecord::stamp(fork_time_lo_micros, std::time::Duration::ZERO, origin, holds)")),
            ("a drop a node ends itself is stamped with that node's configured bound (K11)",
             "DropRecord::stamp(lo, self.legal_erasure_bound,",
             (f"DropRecord::stamp(lo, {default},",)),
            ("the control plane's drop is stamped through its desk's configured bound (K11)",
             "let record = self.desk.drop_record(lo_micros, origin, holds, rtdb_cell_records::records::DropCounters::ordered(owed_counters_abandoned))?;",
             (f"let record = DropRecord::stamp(lo_micros, {default}, origin, holds);",
              "let record = self.desk.drop_record(lo_micros, DropOrigin::default(), holds, rtdb_cell_records::records::DropCounters::ordered(owed_counters_abandoned))?;")),
            ("a node's lifecycle acts take the bound its storage domain is configured with (K11)",
             "databases.opener().legal_erasure_bound(),",
             (f"{default},",)),
            ("a node's lifecycle desk takes the deployment's stated legal erasure bound (K11)",
             "storage_configuration.domain_storage.legal_erasure_bound,",
             (f"{default},",)),
            ("the control process's desk takes the deployment's stated legal erasure bound (K11)",
             "&effects, legal_erasure_bound,",
             ("&effects, rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,",)),
            ("the control process parses the bound its deployment states, and no other (K11)",
             "let legal_erasure_bound = rtdb_host::config::parse_duration(&self.legal_erasure_bound)",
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
            ("let legal_erasure_bound = rtdb_host::config::parse_duration(&self.legal_erasure_bound)",
             ("let legal_erasure_bound = rtdb_host::config::parse_duration(&self.legal_erasure_bound).unwrap_or(fallback); let _ = legal_erasure_bound",
              "let legal_erasure_bound = self.legal_erasure_bound_secs; let _ = rtdb_host::config::parse_duration(&self.legal_erasure_bound)")),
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
             ("fn stray(now: Timestamp) { rtdb_history::erasure_time::legal_erase_by(now); }\npub struct ControlPlane {",)),
            ("a drop's deadline never carries the default bound: it comes from the configured bound or the stamped record (K11)",
             "pub struct DueReportRecord {",
             ("const STRAY: i64 = LEGAL_ERASURE_BOUND;\npub struct DueReportRecord {",)),
            ("no erase or drop deadline is a literal thirty days: it comes from the configured bound or the stamped record (K11)",
             "pub struct ControlPlane {",
             ("const DROP_BOUND_SECS: u64 = 30 * 24 * 60 * 60;\npub struct ControlPlane {",
              "const DROP_BOUND_SECS: u64 = 30 * 86_400;\npub struct ControlPlane {",
              "const DROP_BOUND_SECS: u64 = 2_592_000;\npub struct ControlPlane {")),
            ("no erase or drop deadline is a literal thirty days: it comes from the configured bound or the stamped record (K11)",
             "const LEGAL_ERASURE_BOUND_SECS: u64 = rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_secs();",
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
            "drop-deadline", "Drop selects its evidence at the exact keeper predecessor",
            "predecessor: committed.version(), database: db, cut: through.0, over_restore: None, evidence: evidence.clone(),",
            ("predecessor: committed.version() + 1, database: db, cut: through.0, over_restore: None, evidence: evidence.clone(),",),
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
                "rust/crates/cell-due/src/due_runner.rs",
                "pub const TIMER_FAILURE_SERIES: usize =",
                "fn restore_drop_timers() {} pub const TIMER_FAILURE_SERIES: usize =",
            ),
            (
                "rust/crates/cell-due/src/due_runner/firing.rs",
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
            "drop-deadline", "the erasure proof encodes the drop reply and preserves its deadline",
            "proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros",
            ("proof: dropped.encode_to_vec(), unreadable_by_micros: retry_deadline",
             "proof: Vec::new(), unreadable_by_micros: dropped.unreadable_by_micros"),
        )
        self.check_rejected_replacements(
            "drop-deadline", "the erasure proof encodes the drop reply and preserves its deadline",
            "Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.name, &dropped)),",
            ("Ok(Done::Dropped(_)) => Ok(erasure_proof(request.name, &proto::Dropped::default())),",),
        )

    def test_drop_paging_covers_every_unfinished_disposal_outcome(self):
        condition = "if !matches!(step, Ok(None)) {\n            self.page_unfinished_drop(ended.db()).await;\n            return step;\n        }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal pass judges every unfinished result and returns the same result",
            condition, (condition.replace("!matches!(step, Ok(None))", "matches!(step, Ok(Some(_)))"),
                        condition.replace("!matches!(step, Ok(None))", "matches!(step, Ok(None))")),
        )

    def test_drop_paging_uses_the_keeper_margin(self):
        gate = "if late { super::erasure::ErasureIncident::DropUnreadableLate { database, unreadable_by }.raise(self.storage.incidents()); }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal collector pages within the margin or with an unreadable deadline",
            gate, (gate.replace("if late", "if !late"), ""),
        )

    def test_disposal_pages_when_the_drop_register_is_unreadable(self):
        self.check_rejected_replacements(
            "drop-deadline", "a failed drop-register read pages with an unknown deadline",
            "collection.page_unfinished_drop(opener, &time, db, None).await;", ("",),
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
            armed, ("Invitation::Absent => return Ok(()),",),
        )
        retained = "if self.0.control_records().dropped(pool, db).await?.is_some() {"
        self.check_rejected_replacements(
            shell, "control checks the exact invitation and retained drop record before cleanup",
            retained, ("if self.0.control_records().dropped(pool, db).await?.is_none() {",),
        )
        owner = "if !claim.is_some_and(|claim| claim.node == *node && owners.ranks_first(pool, node, &claim.shard.rank_key(pool), now)) {"
        self.check_rejected_replacements(
            shell, "control disposes only for the node holding the invitation's claim from a due shard it ranks first for",
            owner, (owner.replace("claim.node == *node && ", ""),
                    owner.replace("owners.ranks_first(pool, node, &claim.shard.rank_key(pool), now)", "true"),
                    owner.replace("!claim.is_some_and", "claim.is_none_or"),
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
            "membership.as_ref(), &heads, now, &key)", ("&EveryOwner, &heads, now, &key)",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "&heads, now, &key)", ("&crate::disposal::Dropped, now, &key)",),
        )
        proof = "control disposes only a database whose head proves its drop, and only the registers of the claim's pool and of pools the database left"
        for original, replacement in (
            ("Ok(_) => {\n                let end = ", "Ok(_) | Err(_) => {\n                let end = "),
            ("HeadProof::Ended { told: end.is_some() }", "HeadProof::Ended { told: true }"),
            ("None => (HeadProof::Absent, None, None),", "None => (HeadProof::Unborn, None, None),"),
            ("RegistersNext::Keep => DropProof::Unproven,", "RegistersNext::Keep => DropProof::Disposed,"),
            ("DropProof::Disposed => Ok(()),\n            DropProof::Unproven => Err(",
             "DropProof::Disposed | DropProof::Unproven => Ok(()),\n            _ => Err("),
            ("if bound_pool != *pool && self.names_as_its_own(&bound_pool, name, db).await? {", "if false {"),
            ("        if let Some(elsewhere) = named_elsewhere {\n            return Err(", "        if let Some(elsewhere) = named_elsewhere {\n            let _ = ("),
        ):
            self.check_rejected_replacements(shell, proof, original, (replacement,))
        for law, original, replacement in (
            ("disposal records the end of a database before its birth record goes",
             "records.record_end(cell, db, &rtdb_cell_records::records::EndedDatabase::of(db, birth, end, at, access)).await?;", ""),
            ("disposal records an unborn end for its caller before the birth record goes",
             "Some(_) => Some(UnbornBirth::retired_fork(db)),", "Some(_) => None,"),
            ("disposal records an unborn end for its caller before the birth record goes",
             "UnbornBirth::of(db, reserved)", "None"),
            ("disposal records an unborn end for its caller before the birth record goes",
             "if end.is_none() && let Some(birth) = &birth {", "if let Some(birth) = &birth {"),
            ("disposal records an unborn end for its caller before the birth record goes",
             "records.record_unborn(cell, db, &unborn).await?;", ""),
            ("a disposal finds its dues by the index and never clears its own work item",
             "marker.db() == Some(db) && marker.kind != DueKind::Dispose && !marker", "marker.db() == Some(db) && !marker"),
            ("an unborn end keeps the birth record that another pool reserved",
             "            && reserved != pool\n", "            && false\n"),
            ("an unborn end keeps the birth record that another pool reserved",
             "        // Only an unborn id proves that nothing",
             "        let birth = records.named(cell, db).await?.map(|record| record.value);\n        // Only an unborn id proves that nothing"),
            ("a fence bars a birth in every pool of its storage domain",
             "            // The slot is one per storage domain, so the fence",
             "            if receipt.child.pool != address.pool { return Ok(None); }\n            // The slot is one per storage domain, so the fence"),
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
             "ended.audience(db, &realm, member), covered)", "rtdb_head_look::told_end::AudienceRead::Admits, covered)"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "Some(access) => covers(&access.pool, birth_key)?,", "Some(_) => true,"),
            ("the kept end holds a digest of the birth key and no name", "Members(BTreeSet<[u8; 32]>)", "Members(BTreeSet<TenantSelector>)"),
            ("an end is read only after the birth admits the caller and its grant covers the kept key",
             "if matches!(&through, ReadThrough::Route(pool) if !covers(pool, &birth_key)?) { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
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
            "Ok(Answer::Refused(refusal)) if refusal.is(&Kind::Forbidden(ForbiddenKind::NotOwner)) => return Ok(Disposal::NotOwner),",
            ("Ok(Answer::Refused(refusal)) if true => return Ok(Disposal::NotOwner),",),
        )
        for original, replacement in (
            (("return match self.work.dispose(ended).await? {\n"
              "                    None => Ok(FireOutcome::Done),\n"
              "                    Some(at) => Ok(FireOutcome::Later { at }),"), ("return match self.work.dispose(ended).await? {\n"
                                                            "                    None => Ok(FireOutcome::Done),\n"
                                                            "                    Some(_) => Ok(FireOutcome::NotYet),")),
            ("            Unended::Wait => {}\n", "            Unended::Wait => return Ok(FireOutcome::NotYet),\n"),
        ):
            self.check_rejected_replacements(
                shell, "a disposal asking to fire later re-fires when it asked, and an admitted drop whose head never seals is a failure that escalates",
                original, (replacement,),
            )

    def test_quiet_receipt_maintenance_keeps_its_invitation(self):
        for law, original, mutant in (
            ("reached files cannot hide a later witness",
             "receipt::from_summaries(tries.files(), floor, file_horizon)", "receipt::from_summaries(tries.files(), None, file_horizon)"),
            ("the first receipt wake uses every published file without an assumed clock floor",
             "ReceiptWork::from_files(&tries, None)", "ReceiptWork::from_files(&tries, Some(Timestamp::MAX))"),
            ("unavailable named roots cannot certify an empty receipt catalog",
             "Ok(Some(super::ReceiptWork::from_files(&tries, floor)))", "Ok(None)"),
            ("quiet receipt rewriting uses the planning floor and four-file limit",
             "expired(crate::jobs::file_horizon(file), Some(retry_floor))", "expired(crate::jobs::file_horizon(file), None)"),
            ("the seated pass rechecks the root and tenure before settling",
             "let more = owed || work.rewrite_pending;", "let more = owed;"),
            ("the seated pass rechecks the root and tenure before settling",
             "&seat.planning, &cancellation).await;", "&seat.planning, &cancellation).await?;"),
            ("the seated pass rechecks the root and tenure before settling", "passed.map(|_| progress)", "Ok(progress)"),
            ("the seated pass rechecks the root and tenure before settling",
             "seat.writer().apply_lineage_masks().await?;\n        seat.writer().flush().await?;", "seat.writer().flush().await?;"),
            ("future horizons rearm above the pacing floor", "Left::Until(rtdb_cell_due::pacing::pacing_millis(at_micros))", "Left::Until(at_micros / 1_000)"),
            ("the maintenance fire reserves before dispatch and settles its successor",
             "timers.retime_fire(&claim.work, now, again_at, Attempt::Succeeded)", "timers.settle(&claim.work, now)"),
            ("a simultaneous rearm survives successful settlement",
             "if clearing == Clearing::Settle && entry.body.claim.as_ref().is_some_and(|claim| claim.rearmed)", "if false"),
        ):
            self.check_rejected_replacements("authz-receipt-birth", law, original, (mutant,))

    def test_an_unborn_end_is_told_to_its_own_caller_alone(self):
        self.check_rejected_replacements(
            "route-journal", "that a birth ended unborn is told only to the caller that reserved it with the same request", "reserved.owned_by(owner) && reserved.request == request =>",
            ("reserved.request == request =>", "reserved.owned_by(owner) =>"),
        )

    def test_a_due_is_settled_only_by_an_outcome_that_ends_it(self):
        self.check_rejected_replacements(
            "due-report", "a due is settled only after its act ran, was superseded or was handed over, and not where its database left the pool while the act ran",
            "FireOutcome::NotYet | FireOutcome::Deferred => (Fired::NotYet, now, String::new()),",
            ("FireOutcome::NotYet | FireOutcome::Deferred => (Fired::Done, now, String::new()),",),
        )
        self.check_rejected_replacements(
            "due-report", "a due is settled only after its act ran, was superseded or was handed over, and not where its database left the pool while the act ran",
            "Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Away, None),",
            ("Ok(DuePlace::Held | DuePlace::Elsewhere(_)) => (PlaceAfter::Here, None),",),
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

    def test_staging_disposal_requires_its_fence_and_checks_its_obligations(self):
        self.check_rejected_replacements(
            "staging-disposal", "a drain preserves each attached upload with an unproved outcome",
            "settling(phase.stage(), phase.slot(upload, None), phase.live())", ("Ruling::Write(Next::Unfinished)",),
        )
        shell = "staging-disposal"
        for law, original, mutant in (
            ("discard checks the actual fork child and preserves an attached route",
             "Some(MemberRoute::Attached) => Some(true),", "Some(MemberRoute::Attached) => Some(false),"),
            ("discard checks the actual fork child and preserves an attached route",
             "u128::from_be_bytes(child.id), self.root(id)", "u128::from_be_bytes(id), self.root(id)"),
            ("discard checks the actual fork child and preserves an attached route",
             "BornDiscard::KeepAttached => Ok(Discard::AttachSelected),", "BornDiscard::KeepAttached => Ok(Discard::Ended),"),
            ("a drain preserves each attached upload with an unproved outcome",
             ".filter(|(_, upload)| owes(upload.fence.custody()))", ""),
            ("a drain preserves each attached upload with an unproved outcome",
             "Self::Attached(_) => Custody::Attached,", "Self::Attached(_) => Custody::Unarmed,"),
            ("a drain preserves each attached upload with an unproved outcome",
             "Ruling::Keep => Ok(()),", "Ruling::Keep => self.resolve(attempt, &upload).await,"),
            ("a writing attempt closes only after the witnessed deadline",
             "expiring(phase.stage(), phase.deadline(), witnessed_lower)", "expiring(phase.stage(), Some(0), witnessed_lower)"),
            ("authorization consumes exact allocated custody only in Writing",
             "Some(recorded) if recorded == named => Slot::Named,", "Some(_) => Slot::Named,"),
            ("the closed visit uses the proved slot and wait caps",
             "admitting(phase.stage(), phase.slot(upload, None), phase.live())", "admitting(phase.stage(), phase.slot(upload, None), 0)"),
            ("settlement updates the selected domain child and attempt",
             "Ruling::Refuse(()) => Ruling::Refuse(staging_pending()),\n            }\n        }).await?.into_update(&key)?.or_contended(&key)?;\n        Ok(())",
             "Ruling::Refuse(()) => Ruling::Keep,\n            }\n        }).await?.into_update(&key)?.or_contended(&key)?;\n        Ok(())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            shell, "provider replies must match handle and request",
            "if &self.token != token || self.request != request {",
            ("if self.request != request {", "if &self.token != token {"),
        )
        self.check_rejected_replacements(
            shell, "native cancellation and completion must open their own replies",
            ".cancel_fork(token).await?.open(token, ())", (".cancel_fork(token).await",),
        )
        self.check_rejected_replacements(
            shell, "the staging timer is durable before admission and the write precedes its completion",
            "if records.fork_staging_closed(child.0).await? {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "storage closure survives attached disposition cleanup",
            "self.has_final_retirement(database).await? || self.disposal_admitted(database).await?",
            ("self.disposal_admitted(database).await?", "self.is_disposed(database).await?"),
        )
        self.check_rejected_replacements(
            shell, "only full child page exhaustion clears staging",
            "self.scan_until(|_, phase| phase.has_writers()).await",
            ("self.scan_until(|_, phase| phase.has_open_writers()).await",),
        )
        self.check_rejected_replacements(
            shell, "only full child page exhaustion clears staging",
            "if page.len() > 128 { return Err(staging_pending()); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "only full child page exhaustion clears staging",
            "walk.advance(next, None).map_err(|_| staging_pending())?;", ("if next.is_none() { return Ok(false); }",),
        )
        self.check_rejected_replacements(
            shell, "settlement evidence is scoped to the complete allocation or attachment",
            "&self.obligation == expected", ("self.obligation.upload == expected.upload",),
        )
        self.check_rejected_replacements(
            shell, "retirement keeps upload tags while fork staging is unresolved",
            "if self.fork_uploads_in_flight(db).await? {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "history collection waits for the same unresolved fork staging",
            "|| self.fork_uploads_in_flight(db).await?", ("",),
        )
        self.check_rejected_replacements(
            shell, "fork birth output and its genesis tag use the same staged attempt",
            "Arc::new(parent_units.units().with_fork_staging(staging.clone())),", ("parent_units.store(),",),
        )
        for path in ("ordinary", "prepared"):
            self.check_rejected_replacements(
                shell, f"{path} birth checks the staging child after witnessing time",
                "staging.ensure_open_for(child.0).await?;",
                ("staging.ensure_open().await?;", "staging.ensure_open_for(parent.0).await?;", ""),
            )
        self.check_rejected_replacements(
            shell, "a staged birth uses the immutable mount and the payload admission path",
            "&self.inner.immutable.fork_uploads(), key, bytes, fork,",
            ("&self.inner.units.fork_uploads(), key, bytes, fork,",),
        )
        self.check_rejected_replacements(
            shell, "recovery selects the recorded mount before opening a provider reply",
            "KeyFamily::RootOfPositions => self.inner.immutable.fork_uploads(),",
            ("KeyFamily::RootOfPositions => self.inner.units.fork_uploads(),",),
        )
        self.check_rejected_replacements(
            shell, "a staged claim checks its child and attempt before publication",
            "staging.ensure_open_for(tag.database())", ("staging.ensure_open()",),
        )
        self.check_rejected_replacements(
            shell, "fork birth output and its genesis tag use the same staged attempt",
            "Arc::new(parent_units.units().with_fork_staging(staging.clone())),", ("Arc::clone(&self.database.store),",),
        )
        self.check_rejected_replacements(
            shell, "filtered fork births use the shared fork upload binding",
            "let (units, tag) = self.birth_uploads(child, staging);",
            ("let (units, tag) = self.birth_uploads(child, None);",),
        )
        admission = "self.registers.timers().arm_named(&due, self.node.as_str(), Some(&token)).await?;\n        let writing = stages.start(preparing).await?;"
        self.check_rejected_replacements(
            shell, "the staging timer is durable before admission and the write precedes its completion",
            admission, ("\n        ".join(reversed(admission.splitlines())),),
        )
        completion = "Ok(staged) => {\n                writing.finish().await?;"
        self.check_rejected_replacements(
            shell, "the staging timer is durable before admission and the write precedes its completion",
            completion, ("\n        ".join(reversed(completion.splitlines())),),
        )
        self.check_rejected_replacements(
            shell, "settlement updates the selected domain child and attempt",
            "self.register.key(&self.domain, &[&self.child, &attempt.simple().to_string()])",
            ("self.register.key(&other, &[&self.child, &attempt.simple().to_string()])",
             "self.register.key(&self.domain, &[&other, &attempt.simple().to_string()])",
             "self.register.key(&self.domain, &[&self.child, &other.simple().to_string()])"),
        )
        self.check_rejected_replacements(
            shell, "a staging sweep can only remove the version that it observed settled",
            "if observed.value.has_writers() { return Err(staging_pending()); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "a writing attempt closes only after the witnessed deadline",
            "let ruling = expiring(phase.stage(), phase.deadline(), witnessed_lower);\n            if let Ruling::Write(()) = ruling { phase.drain(); }",
            ("let ruling = Ruling::Write(());\n            phase.drain();",
             "let ruling = expiring(phase.stage(), phase.deadline(), witnessed_lower);\n            phase.drain();"),
        )
        admission = "fork.admit(&upload).await.map_err(staging_error)?;"
        self.check_rejected_replacements(
            shell, "the upload is recorded before the provider may receive its bytes",
            ("fork.admit(&upload).await?;\n"
             "    let token = units.allocate_fork(key, upload.id, size).await?;"), (("let token = units.allocate_fork(key, upload.id, size).await?;\n"
                                                "    fork.admit(&upload).await?;"),),
        )
        self.check_rejected_replacements(
            shell, "the upload is recorded before the provider may receive its bytes",
            ("let attached = fork.authorize(&allocated).await?;\n"
             "    let receipt = units.transfer_fork(key, upload.id, &token, payload, digest, size).await?;"), ("", ("let receipt = units.transfer_fork(key, upload.id, &token, payload, digest, size).await?;\n"
                                           "    let attached = fork.authorize(&allocated).await?;"),),
        )
        self.check_rejected_replacements(
            shell, "the file upload uses the same durable publication as byte uploads",
            "publish_fork_staged(units, key, StagePayload::File(source.to_path_buf()), digest, size, fork, entropy).await",
            ("units.publish_file(key, source).await",),
        )
        self.check_rejected_replacements(
            shell, "authorization consumes exact allocated custody only in Writing",
            "arming(phase.stage(), phase.slot(upload, Some(&attached)), attached.fence.custody())",
            ("arming(phase.stage(), Slot::Named, attached.fence.custody())",
             "arming(Stage::Writing, phase.slot(upload, Some(&attached)), attached.fence.custody())"),
        )
        self.check_rejected_replacements(
            shell, "an uncertain attach authorizes transfer only after reading the exact open attachment",
            "if uploads.get(&upload.id) == Some(&attached)", ("",),
        )
        self.check_rejected_replacements(
            shell, "a drain preserves each attached upload with an unproved outcome",
            "answer), CancelObligation::PhysicallyDischarged(_)", ("answer), _",),
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "Ok(answer) => answer.fences_transfer(),", ("Ok(answer) => answer.releases_allocation(),",)
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "Either::Right((Ok(Some(_)), _))", ("Either::Right((Ok(_), _))",),
        )
        self.check_rejected_replacements(
            shell, "fork recovery fences the attached provider handle before using object absence",
            "ByHead::Other => (true, false, false),", ("ByHead::Other => (true, true, false),",),
        )
        self.check_rejected_replacements(
            shell, "an attempt holds at most 64 uploads at a time",
            "const MAX_LIVE_UPLOADS: usize = 64;", ("const MAX_LIVE_UPLOADS: usize = 65;",),
        )
        self.check_rejected_replacements(
            shell, "S3 allocation records only an upload ID before the parts worker runs",
            "let upload_id = fork_multipart_id(token, &self.namespace)?.to_owned();\n        let key = token.key().clone();\n        let operation_id",
            ("let upload_id = String::new();\n        let key = token.key().clone();\n        let operation_id",),
        )
        self.check_rejected_replacements(
            shell, "S3 cancels the upload that its own token names",
            "let upload_id = fork_multipart_id(token, &self.namespace)?.to_owned();\n        let key = token.key().clone();\n        let physical",
            ("let upload_id = String::new();\n        let key = token.key().clone();\n        let physical",),
        )
        self.check_rejected_replacements(
            shell, "only an open attempt may reuse an immutable unit",
            "fork.ensure_open().await?;", ("",), occurrences=2,
        )
        self.check_rejected_replacements(
            shell, "a transfer receipt binds the handle and exact bytes after terminal evidence",
            "&self.token == token && ", ("",),
        )
        self.check_rejected_replacements(
            shell, "a drain preserves each attached upload with an unproved outcome",
            "=> Some(after.0.as_u128()),", ("=> None,",),
        )
        self.check_rejected_replacements(
            shell, "due recovery closes admission on a signed lower bound before draining",
            "if observed.value.has_physical_obligations() {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "the unborn fence is built from the matching Logkeeper CAS reply",
            "Ok(RetireOutcome::Unborn(receipt.bytes()))",
            ("Ok(RetireOutcome::Unborn(retirement.receipt().bytes()))",),
        )
        self.check_rejected_replacements(
            shell, "the unsealed fork witness requires a checked drop at the inherited cut",
            "if ended.end != inherited { return Err(not_ended(db)); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "discard reclaims on the named reservation feed key",
            "self.heads.retire_unborn(child, order, &expected_feed_key).await?",
            ("self.heads.retire_unborn(child, order, &target.feed_key).await?",),
        )
        self.check_rejected_replacements(
            shell, "the unborn end requires the receipt of the expected retirement request",
            "if *receipt != request.receipt() { return Err(not_ended(db)); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "disposal records retirement before writing the tombstone",
            "reclamation.record_disposal(plan.database, log_end, plan.include_root_objects).await?;",
            ("",),
        )

    def test_resume_rejects_stale_grants(self):
        self.check_rejected_replacements(
            "standing", "Resume cannot complete using a different held grant or an old epoch",
            "same: held.kind == kind && held.grant == grant,", ("same: true,",),
        )

    def test_point_directory_calls_pass_decoded_database_identities(self):
        shell = "route-journal"
        self.check_rejected_replacements(
            shell, "route and scope directory calls pass decoded database identities",
            "backend.route(asked).await",
            ("backend.route(crate::protocol::decode::cell::DecodedRoute { reservation: None, ..asked }).await",),
        )
        self.check_rejected_replacements(
            shell, "a reservation carries the original query only for its own parent and exact cut",
            "reservation_pair(&database.0, &parent.database_id, child.0.as_bytes())",
            ("reservation_pair(&database.0, &database.0, child.0.as_bytes())",),
        )
        self.check_rejected_replacements(
            shell, "confirm scopes uses decoded identities and preserves batch order",
            ".buffered(32)\n        .collect::<Vec<Result<_, Status>>>()",
            (".buffer_unordered(32)\n        .collect::<Vec<Result<_, Status>>>()",),
        )

        self.check_rejected_replacements(
            shell, "confirm scopes uses decoded identities and preserves batch order",
            ".buffered(32)\n        .collect::<Vec<_>>().await.into_iter().collect::<Result<Vec<_>, Status>>()?;",
            (".buffer_unordered(32)\n        .collect::<Vec<_>>().await.into_iter().collect::<Result<Vec<_>, Status>>()?;",),
        )

    def test_a_due_report_never_falls_below_what_the_head_owes(self):
        shell = "due-report"
        stage = "    Cover,\n    /// Confirmed post-seal report at log position `lsn`.\n    Sealed(Lsn),\n"
        fire = "a row deadline is deferred while suspended and fires only at a live head"
        join = "equal covers join toward firing: the entry that fires first stays"
        derive = "a moved database owes nothing, a dropped one only disposal, and only a parked one a row-expiry wake"
        for law, original, replacement in (
            ("a report position orders by head version first and within a version a cover below every sealed report",
             stage, "    /// Confirmed post-seal report at log position `lsn`.\n    Sealed(Lsn),\n    Cover,\n"),
            ("the exact reporting port accepts a typed physical LSN",
             "pub const fn sealed(head_version: u64, lsn: Lsn) -> Self", "pub const fn sealed(head_version: u64, lsn: u64) -> Self"),
            ("the serving report uses the seated writer epoch and folded physical head",
             "let through = Lsn(state.head.0);", "let through = Lsn(state.stream.version(state.head)?.0);"),
            (join, "if fires_no_later(self.due_at(), other.due_at()) { self } else { other }",
             "if fires_no_later(self.due_at(), other.due_at()) { other } else { self }"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "let merged = current_set.join(&normalized);", "let merged = normalized.clone();"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "ReportStep::Keep => ReportApplied::Ignored,",
             "ReportStep::Keep => ReportApplied::Updated { position: incoming_pos, set: normalized, superseded: Vec::new() },"),
            ("a higher seal replaces, covers join at the stored rank, and a lower seal joins a first cover",
             "position: current_pos,", "position: incoming_pos,"),
            (derive, "if disposition == Disposition::Parked &&", "if disposition != Disposition::Ended(EndDisposition::Moved) &&"),
            (derive, "Disposition::Ended(EndDisposition::Moved) => return DueSet::empty(),", "Disposition::Ended(EndDisposition::Moved) => {}"),
            ("a seal plan joins the standing set with the exact one and reports the cover at the planned successor version",
             "let joined = standing.join(&exact);", "let joined = exact.clone();"),
            ("a seal plan joins the standing set with the exact one and reports the cover at the planned successor version",
             "ReportPosition::cover(self.successor_version)", "ReportPosition::cover(0)"),
            ("a seal plan reports its cover before the seal and its exact set after it", "if !plan.seal.ends() { verbs::require_live(db, &self.heads.read_standing(db).await?.2)?; }", ""),
            ("only a drop, a seal, a split and a declared loss write the dues of an ended database",
             "Self::End { .. } | Self::Drop { .. } |", "Self::End { .. } | Self::Suspend { .. } | Self::Drop { .. } |"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "            self.due_reporter.report(db.0, plan.cover_position(), cover).await?;\n", "            let _ = cover;\n"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "ReportPosition::sealed(*version, Lsn(*lsn))", "ReportPosition::sealed(plan.successor_version, plan.sealed_lsn)"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "let finished: AfterApply<()> = async {", "let finished: Result<()> = async {"),
            (fire, "HeadFireState::Suspended => Ok(FireOutcome::Deferred),", "HeadFireState::Suspended => Ok(FireOutcome::Superseded),"),
            ("a report arms its invitations before the record CAS",
             "for due in crate::due::due_commit(&set) {", "for due in Vec::<crate::due::Due>::new() {"),
            ("a report arms its invitations before the record CAS",
             "DuePurpose::AfterErase(after) => arm_after_erase(registers, cell, pool, db, after, db, armed_by).await?,", ""),
            ("a report arms its invitations before the record CAS",
             "DuePurpose::ScopeJob { due, at_micros } => arm_scope_job(registers, cell, pool, db, due, *at_micros, db, armed_by).await?,", ""),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "        if !timers.current(work).await? {\n            return Ok(());\n        }\n        let ceiling", "        let ceiling"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "() = self.monotonic.sleep(ceiling / 4) =>", "() = self.monotonic.sleep(ceiling * 2) =>"),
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
             "index.value.get(&item).filter(|entry| entry.generation == work.generation) else {\n                return Ok(None);\n            };\n            let rearmed", "index.value.get(&item) else {\n                return Ok(None);\n            };\n            let rearmed"),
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
             "DueKind::ReactionConversion | DueKind::RowExpiry);", "DueKind::ReactionConversion);"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "(marker.at == 0 || body.waits.is_some()) && marker.kind.pays_all_owed(), armed.id != armed.subject(),",
             "marker.at == 0 && marker.kind.pays_all_owed(), armed.id != armed.subject(),"),
            ("an arm finds its item under any generation's key and never indexes it twice",
             "let owes_now = (marker.at == 0 || body.waits.is_some()) && marker.kind.pays_all_owed();",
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
            ("a reconciliation keeps a claimed or backed-off row deadline and clears one only by its id and the deadline it was armed for",
             "reaction, desired.contains(&(listed.marker.id.clone(), listed.deadline))", "reaction, desired.contains(&(listed.marker.id.clone(), listed.marker.at))"),
            ("the due runner rejects zero backoff or escalation durations",
             "if escalation_ceiling.is_zero() || initial_backoff.is_zero()", "if initial_backoff.is_zero()"),
            ("the due runner rejects zero backoff or escalation durations",
             "if escalation_ceiling.is_zero() || initial_backoff.is_zero()", "if escalation_ceiling.is_zero()"),
            ("a failing item escalates at the required non-zero ceiling",
             "None => self.config.escalation_ceiling,", "None => self.config.initial_backoff,"),
            ("rank changes revoke the indexed worker until join",
             "revoked.push(shard.clone());", "drop(shard);"),
            ("a revocation stops the worker of its shard",
             "{ stop.cancel(); }", "{ drop(stop); }"),
            ("the scanner returns its exact standby across grants",
             "(shard, rotation, standby, lease)", "(shard, rotation, None, lease)"),
            ("parked children keep a process charge through join and shutdown",
             "self.parked.take(shard),", "None,"),
            ("parked children keep a process charge through join and shutdown",
             "while parks || !self.children.lock().is_empty()", "while parks"),
            ("pressure leaves a finite sweep that reads, merges and splits nothing",
             "Self { phase: Phase::Waiting, sweeping: true, repair_first: true, ..self }",
             "Self { phase: Phase::Waiting, sweeping: self.scanned, repair_first: true, ..self }"),
            ("every director pays process capacity before spawning",
             "capacity: Arc::clone(&WORKERS)", "capacity: Arc::new(Semaphore::new(64))"),
            ("every director pays process capacity before spawning",
             "self.runner.observe_delivery(&self.runner.capacity);", ""),
            ("saturated workers yield after a finite sweep",
             "self.saturation.notify_waiters();", "self.saturation.notify_one();"),
            ("saturated workers yield after a finite sweep",
             "while !initially_full && !full()", "while !full()"),
            ("one standby keeps the existing fire and drains on rank loss",
             "self.observe_delivery(&self.promotions);", ""),
            ("pending survivors precede new prefixes",
             "pending.extend(owned);", "pending.clear();"),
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
            ("ordinary node startup revisits lease pages without a writer",
             "self.restore_collections(cancellation.clone()),", ""),
            ("lease discovery pages the register family",
             "self.store.list_page(&directory, after, 16)", "self.store.list_page(&directory, None, 16)"),
            ("first demand is advertised under a fresh identity before lease publication",
             "if self.advertise_segment_demand(database).await? { Told::Hinted(row) } else { Told::Moved }", "Told::Hinted(row)"),
            ("cleanup fences the empty lease before deleting just the sampled marker",
             "demand_run::open_row(leases.pending_segments.len(), (leases, tag))", "demand_run::open_row(0, (leases, tag))"),
            ("cleanup fences the empty lease before deleting just the sampled marker",
             "let installed = self.publish_lease_row(&key, tag.as_ref(), LeaseRow::Open(leases)).await?;", "let installed = true;"),
            ("cleanup fences the empty lease before deleting just the sampled marker",
             "demand_run::fence_result(installed, observed)", "demand_run::fence_result(true, observed)"),
            ("demand traversal retries a failed continuation and compares the original pool tag",
             "Expected::at(&pass.key, pass.tag.as_ref())?, &position, COLLECTION_PASS_FORMAT", "Expected::at(&pass.key, None)?, &position, COLLECTION_PASS_FORMAT"),
            ("restore reads the lease before a bounded routed arm",
             "arm_member_drops(registers, cell, pool, db, db, &[DueKind::Collect]).await", "Ok(())"),
            ("live pending names request a writer pass",
             "log.segment_key_state(&log.db, segment).await, rtdb_log::SegmentKeyState::Live",
             "log.segment_key_state(&log.db, segment).await, rtdb_log::SegmentKeyState::Missing"),
            ("missing head still reopens registered decisions",
             "CollectionRecords::new(self.storage.store().as_ref()).recover_segment_leases(log).await?;", ""),
            ("idle collection counts the remaining segment names after recovery",
             "collected.pending += records.retired_key_leases(db).await?.pending_segments.len();", ""),
            ("a keeper wake cannot settle outstanding collection",
             "_ if collected.pending != 0 => FireOutcome::NotYet,", ""),
            ("a tenure asks whether it still ranks first before every fire of a batch, and ends when it does not",
             "} else if self.ranks_first(self.now()) {", "} else if true {"),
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
             "FireOutcome::NotHandedOver { .. } => Some(crate::due_kind::Told::not_handed_over()),", ""),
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
        forbid_check = next(
            check for check in json.loads((RULES / "due-report.json").read_text())["checks"]
            if "obligations and row deadlines go through Pass C DueReporter instead of the deleted obligation_sink bridge" in check.get("forbid", {})
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trial = root / "due-report.json"
            trial.write_text(json.dumps({"checks": [forbid_check]}))
            for relative in forbid_check["paths"]:
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text((ROOT / relative).read_text())
            self.assertEqual(check_shell(SourceTree(root), trial), [])
            for relative in forbid_check["paths"]:
                source = (ROOT / relative).read_text()
                target = root / relative
                for injected in ("with_obligation_sink", "TimerSink"):
                    with self.subTest(relative=relative, injected=injected):
                        target.write_text(source + f"\n// {injected}\n")
                        failures = check_shell(SourceTree(root), trial)
                        self.assertEqual(len(failures), 1, failures)
                        self.assertIn("forbidden obligations and row deadlines go through Pass C DueReporter", failures[0])
                target.write_text(source)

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
            ("a displaced agent drains under its park deadline and exits",
             "let _ = tokio::time::timeout(\n                    self.config.displaced_park_deadline,\n                    self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline),\n                )\n                .await;",
             "self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline).await;"),
            ("a later terminal page cannot erase earlier omissions",
             "coverage.exhaustive |= exhaustive && !coverage.missing_names,", "coverage.exhaustive |= exhaustive,"),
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
             "Ok(None) if !self.store.space().certifies_tagged_absence() => Err(Anomaly::from_code(",
             "Ok(None) if false => Err(Anomaly::from_code("),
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
            ("a retry sleeps only within its remaining caller budget",
             ": Duration) -> bool {\n        let now = self.clock.now();\n        if now >= self.deadline { return false; }\n        self.clock.sleep_until(now + delay.min(self.deadline - now)).await;", ": Duration) -> bool {\n        let now = self.clock.now();\n        if now >= self.deadline { return false; }\n        self.clock.sleep( delay).await;"),
            ("retirement rechecks its operator permit after verifying the grant and before dispatch",
             'let (now, lists_databases) = self.admit_pool_retirement(&target_pool, &chain, proved_key).await?;', 'unchecked'),
            ("retirement rechecks its operator permit after verifying the grant and before dispatch",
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
             "version_of(key, 1).is_some_and(|version| version < checkpoint_floor)",
             "version_of(key, 1).is_some_and(|version| version <= checkpoint_floor)"),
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
             "matches!(answer, Err(WriteError::Definite(_)))", "answer.is_err()"),
            ("an End counts as sent until every send of it is refused",
             "Ok((Err(end_run::Unfinished::Refused(_) | end_run::Unfinished::Passed(_)), _))", "Ok((Err(_), _))"),
            ("the park of a Suspend and of a Move counts as a write of the order",
             "if matches!(purpose, ParkPurpose::Suspend { .. } | ParkPurpose::Move { .. }) { crate::lifecycle::may_stand(); }",
             "if matches!(purpose, ParkPurpose::Move { .. }) { crate::lifecycle::may_stand(); }"),
            ("a restore may stand unless the writer refused it as not applied",
             "Err(refused) if refused.effect() == OutcomeEffect::NotApplied", "Err(_)"),
            ("a second attempt marks the receipt before it acts",
             "self.records.order_again(pool, receipt_key, fingerprint).await?", "self.records.receipts().read(&key).await?"),
            ("the first attempt looks for a second one after its refusal",
             "None => (true, !record.value.ordered_again),", "None => (true, true),"),
            ("an order that is found done is never told as undone",
             "        crate::lifecycle::may_stand();\n        let db = tenancy.db();", "        let db = tenancy.db();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "no shipped line sends a write of an order to Logkeeper without counting it",
            "log.suspend_parked(before, standing.encode()?).ours().await", ("log.suspend_parked(before, standing.encode()?).await",))

    def test_lifecycle_receipts_replay_their_recorded_outcome_under_the_pool_watermark(self):
        shell = "lifecycle-receipts"
        for law, original, replacement in (
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "check_receipt_admission(receipt_key, now_millis, self.max_future_skew_millis, watermark)?;", ""),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let confirmed_watermark = self\n            .records\n            .receipt_watermarks()\n            .read(&self.records.receipt_watermark_key(pool)?)\n            .await?\n            .map_or(i64::MIN, |t| t.value);",
             "let confirmed_watermark = watermark;"),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let existing_view = existing.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: record.request_fingerprint == fingerprint,",
             "let existing_view = existing.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: true,"),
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
             "ReceiptAdmissionStep::Expired => {\n                if created_fresh && !matches!(claim, ReceiptClaim::Move(_)) {\n                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;\n                }",
             "ReceiptAdmissionStep::Expired => {\n                if created_fresh && !matches!(claim, ReceiptClaim::Move(_)) {\n                }"),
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
            ("only a fork outcome supplies the recorded child for attachment",
             "reserved_child(recorded, child.0.as_u128())", "reserved_child(recorded, recorded.unwrap_or_default())"),
            ("the fork key carries a big-endian timestamp and exactly 24 bytes of nonce",
             "receipt_write_step::fork_stamp(word)", "receipt_write_step::fork_stamp(0)"),
            ("the fork receipt encodes the whole original key under the given principal",
             "bytes[8..].copy_from_slice(&self.nonce);", "bytes[8..].fill(0);"),
            ("a fork reservation reopens only the canonical key and its own issue time",
             "same_fork_stamp(key.issued_at_millis, reservation.issued_at_millis)",
             "same_fork_stamp(key.issued_at_millis, key.issued_at_millis)"),
            ("discard records its answer outside the original fork key",
             'format!("discard-{}", fork.key)', "fork.key"),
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
             "ReceiptClaim::Loss(plan) => Some(plan.clone()),", "ReceiptClaim::Loss(_) => None,"),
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
             "MoveReservation::Lost => Ok(LifecycleOutcome::Refused {\n                        code: rtdb_cell_records::errors::MOVE_CONFLICT.name.to_owned(),",
             "MoveReservation::Lost => Ok(LifecycleOutcome::Refused {\n                        code: rtdb_cell_records::errors::ACT_ANSWER.name.to_owned(),"),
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
            ("a replay tells no end of a birth of another origin",
             "self.require_fork_of(child, *parent).await?;\n                Told::OfParent", "Told::OfParent"),
            ("a fork never fences an id that another birth planned",
             "named.value.fork_source.as_ref().is_none_or(|source| source.parent != parent)", "false"),
            ("an occupied head slot leaves the refusal of the attempt",
             "AbandonedUnborn::Occupied => Ok(false),", "AbandonedUnborn::Occupied => Ok(true),"),
            ("every refused preparation asks whether its id is spent",
             "Err(refused) => Err(self.refused_fork(child, origin, refused).await),\n            prepared => prepared,",
             "prepared => prepared,"),
            ("a parent forks no more only when it is closed and no image can be adopted",
             "\n            || rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await?.is_none())", ")"),
            ("only an unborn fence or a drop ends a head slot for every fork",
             "_ => BirthSlot::Held,", "_ => BirthSlot::Dropped,"),
            ("a free or held head slot leaves an id unspent",
             "Self::Fenced | Self::Dropped)", "Self::Free | Self::Fenced | Self::Dropped)"),
            ("a replay of a spent id says so and writes nothing",
             "Told::Spent(self.heads.fork_id_spent(child).await?),", "Told::Spent(false),"),
            ("a replay tells the end of a child before it says that the id is spent",
             "Told::End(self.fork_end(child).await?),", "Told::End(None),"),
            ("a hosted caller learns the end only of a fork that is tied to its parent",
             "hosted_step::replay_end(end, ours, unread, lost)", "hosted_step::replay_end(end, true, unread, lost)"),
            ("a hosted caller learns the end only of a fork that is tied to its parent",
             "hosted_step::replay_end(end, ours, unread, lost)", "hosted_step::replay_end(end, ours, false, lost)"),
            ("a hosted caller learns the end only of a fork that is tied to its parent",
             "let lost = matches!(&end, DatabaseEnd::Lost(_));", "let lost = false;"),
            ("a hosted caller learns the end only of a fork that is tied to its parent",
             "Reason::Gone(gone) => Ok(Done::EndedChild(gone)),", "Reason::Gone(gone) => Err(Refused::replayed(Reason::Gone(gone))),"),
            ("an ended fork of another parent is refused",
             "Some(source) if source == Some(parent.0.into_bytes()) => Ok(true),", "Some(_) if true => Ok(true),"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_expiry_keeps_recorded_outcomes_and_marks_unresolved_prior_use(self):
        move_law = "a Move returns its recorded outcome after publication and source cleanup across expiry"
        for shell, law, original, replacement in (
            ("lifecycle-receipts", "an expired lifecycle key carries indeterminate prior use",
             '\n        .with_prior_use_unknown()\n}', '\n}'),
            ("lifecycle-receipts", "a receipt the refused admission created is cleaned up after the confirming read",
             "return Err(rtdb_cell_records::errors::receipt_expired().into());",
             'return Err(Anomaly::from_code(rtdb_cell_records::errors::RECEIPT_EXPIRED, "Expired").into());'),
            ("lifecycle-receipts", "an expired fork reservation leaves prior use indeterminate",
             "return Err(rtdb_cell_records::errors::receipt_expired());",
             'return Err(Anomaly::from_code(rtdb_cell_records::errors::FORK_RESERVATION_MISSING, "Expired"));'),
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
            ("inherited-restore", "rewind uses the committed annex or the authenticated inherited floor",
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

    def test_an_unseated_fork_uses_its_lsn_for_evidence_and_version_for_admission(self):
        for shell, law, original, mutant in (
            ("inherited-restore", "a forked head with no birth evidence refuses rather than reporting no birth",
             "let at = next(root_lsn)?;", "let at = next(self.database.require_prefix()?.stream.own_lsn(Version(root_lsn.0))?)?;"),
            ("inherited-restore", "rewind uses inherited proof only at the floor and exact above it",
             "self.birth_version().await?.is_some_and(|inherited| target <= inherited)",
             "head.meta.birth_edge().is_some_and(|edge| target <= edge.through)"),
            ("restore-scales", "unseated fork restore admits versions through the folded inherited frontier",
             "let frontier = if let Some(inherited) = self.unwoken_version()? {", "let frontier = if let Some(inherited) = None {"),
            ("restore-scales", "the unseated fork is recognized by its root LSN and exposes the inherited version",
             "Some(root_lsn) if state.head == Lsn(root_lsn.0) =>", "Some(root_lsn) if state.stream.version(state.head).ok() == Some(Version(root_lsn.0)) =>"),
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
            ("the aligned cold receipt uses only the existing stored wire fields and verifies without an extension",
             "assert_eq!(wire, expected);", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_unborn_discard_needs_its_own_retirement_receipt_and_resolution(self):
        shell = "fork-discard-fence"
        for law, original, replacement in (
            ("an unborn end requires the expected retirement receipt",
             "        if *receipt != request.receipt() { return Err(not_ended(db)); }\n", ""),
            ("the unborn fence is the matching receipt of the retirement derived from the child, reserved feed key and discard order",
             "RetireUnbornOutcome::RetiredUnborn(receipt) if receipt == retirement.receipt() =>",
             "RetireUnbornOutcome::RetiredUnborn(receipt) =>"),
            ("the retirement names the child, its reserved feed key and the order's reservation and decision",
             "reservation: order.reservation, decision: order.decision };",
             "reservation: order.decision, decision: order.decision };"),
            ("an unborn end keeps its distinct checked ending",
             "EndKind::Unborn => Ok(CheckedEnding::unborn(db)),",
             "EndKind::Unborn => Ok(CheckedEnding::dropped(db, end, None)),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_node_builds_a_shard_front_only_for_remote_shards_and_trusts_only_the_certificate(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("a follower or an analytical reader is refused every one-shot cell act",
             "PoolRole::Ingress | PoolRole::Keeper => false,\n    };\n    may_ask(", "PoolRole::Ingress | PoolRole::Keeper => true,\n    };\n    may_ask("),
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
            "pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;",
            ("pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn listen() { let _ = TcpListener::bind(\"0.0.0.0:0\"); }",))

    def test_idle_owner_admission_reads_no_clock(self):
        self.check_forbidden_replacements(
            "remote-port", "no shard peer call decides on a clock or a timeout",
            "pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;",
            ("pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn late() { let _ = std::time::Instant::now(); }",
             "pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn late() { let _ = tokio::time::timeout(d, f); }"))

    def test_a_shards_collected_prefix_is_evidence_on_homes_line_for_every_storage_incarnation(self):
        shell = "floor-evidence"
        for law, original, mutant in (
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "let LeaseRow::Open(current) = row else { return Ok(Told::Sealed) };", "let LeaseRow::Open(current) = row else { return Ok(Told::Same) };"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "let joined = bound.joined(!leases.pending_segments.is_empty(),", "let joined = bound.joined(false,"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "bound = made;", "bound = Completion::from(record);"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "if self.publish_lease_row(&key, tag.as_ref(), LeaseRow::Sealed).await? {", "if true {"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "lease_deadline: ready.lease_deadline", "lease_deadline: rtdb_log::WitnessedDeadline::from_micros(0)"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "leases.last_micros());\n            let Some(made)", "None);\n            let Some(made)"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "let Some(bound) = self.seal_disposal_leases(database, record).await? else { return Ok(None) };",
             "let bound = Completion::from(record);"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "if !disposal_step::publishable(bound, Completion::from(record)) {", "if false {"),
            ("the lease seal rejects late registration and preserves the bound before sweeping",
             "return Ok(Some(made));", "return Ok(Some(Completion::from(record)));"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "if self.is_disposed(database).await?\n            || self.has_final_retirement(database).await?",
             "if self.has_final_retirement(database).await?"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "|| self.has_final_retirement(database).await?", ""),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             '|| !self.store.list(Some(&Passthrough::roots(database)?)).await?.is_empty()', ""),
            ("terminal disposal and declared loss check the exact last identity",
             "ended_log_deadline(end, lost, &retirements, None)",
             "ended_log_deadline(end, retirements[0].0, &retirements, None)"),
            ("terminal disposal and declared loss check the exact last identity",
             "let terminal = local.first().map(", "let terminal = local.last().map("),
            ("terminal disposal and declared loss check the exact last identity",
             "ended_log_deadline(end, last, &rows, None)", "ended_log_deadline(end, rows[0].0, &rows, None)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            "disposal-tombstone", "absent storage cannot report Gone without reading the completion marker",
            "Disposal::Absent => self.disposal_progress(db_id).await,",
            ("Disposal::Absent => Ok(DisposalProgress::Gone),",))

    def test_a_change_scan_admits_a_marker_only_to_a_reader_covering_the_table(self):
        shell = "change-scan"
        for law, original, mutants in (
            ("feed event order is commit version followed by the opaque receipt key (SHARD-v2 R61)",
             "pub at: Version,\n    pub key: [u8; 32],",
             ("pub key: [u8; 32],\n    pub at: Version,",)),
            ("a delivered marker carries only its position and table (SHARD-v2 R61)",
             "pub table: TableRef,\n}",
             ("pub table: TableRef,\n    pub receipt_payload: Vec<u8>,\n}",)),
            ("a marker of a governed table is shown only to a reader whose visibility covers the whole table, so it never reveals a protected event",
             "super::changes_step::marker_visible(access.governed, matches!(reader, ScopeFilter::Unrestricted))",
             ("super::changes_step::marker_visible(access.governed, !matches!(reader, ScopeFilter::PublicOnly))",
              "super::changes_step::marker_visible(access.governed, matches!(reader, ScopeFilter::Unrestricted | ScopeFilter::Scoped { .. }))", "true")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "the cell stays internal: the delivered marker has no cell field", "pub struct Marker {",
            ("pub struct Marker {\n    pub cell: Cell,",))
        self.check_forbidden_replacements(
            shell, "no row key or label in an address's access", "pub governed: bool,",
            ("pub governed: bool,\n    pub label: Vec<u8>,",))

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
            "let region = self.logs.of(&pool).await?.require_region()?;",
            ("let region = rtdb_log::DatabaseLog::require_region(None)?;",),
        )
        for law, original, mutant in (
            ("a held mark serves a writer's own reading of the chain and clears no answer",
             "self.erasure_reader.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await.map(drop)",
             "self.erasure_reader.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await.map(drop)"),
            ("an answer is cleared only where its masks were asked for",
             "            None => head.opened(&self.observe_family_mask().await?),",
             "            None => crate::delivery::cleared::Cleared::checked(head, region),"),
            ("the region's evidence is asked for only beside a mask check",
             "self.view.handle().clear_family(&basis, Some(report), page).await",
             "self.view.handle().require_region().map(|region| (page, region))"),
        ):
            self.check_forbidden_replacements(shell, law, original, (mutant,))
        for law, original, mutants in (
            ("every admission and release of a read asks for the cell's region after it read the masks",
             "let masks = self.committed_masks().await?;\n        let region = self.require_region()?;",
             ("let region = self.require_region()?;\n        let masks = self.committed_masks().await?;",)),
            ("a recorded census asks for the cell's region after its masks were confirmed",
             "Ok(confirmed.then_some(region))", ("Ok(Some(region))",)),
            ("listed deadlines leave only from a cell whose region still answers",
             "self.logs.of(&pool).await?.require_region()?;\n",
             ("rtdb_log::DatabaseLog::require_region(None)?;\n",)),
            ("a confirmation asks the fence of the pool that it confirms",
             "self.logs.of(&Pool::new(pool)).await?.require_region().map(drop)", ("Ok(())",)),
            ("a scope is confirmed only from a cell whose region still answers",
             "backend.confirm_region(scope).await", ("backend.release_scope(database, scope).await",)),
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
             "Some(prepared), candidates.len())", ("Some(prepared), 0)",)),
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
            ("an imported root checks the source, binding, full cut and filter before driving the birth",
             "point.cut.basis.version.0, binding.cut.basis.version.0", "point.cut.basis.version.0, point.cut.basis.version.0"),
            ("an imported root checks the source, binding, full cut and filter before driving the birth",
             "root_step::whole_image(cut, point.filter.is_some())", "root_step::whole_image(cut, false)"),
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
            ("the partner binds an unfiltered image to the replacement, cut, family and loss before inheritance",
             "check_replacement(&birth)?;", ""),
            ("the partner binds an unfiltered image to the replacement, cut, family and loss before inheritance",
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
             "self.confirm_capture(at, &segment).await?;", ""),
            ("a serving capture checks the recorded segment and its key then confirms the same tenure after assembly",
             "writer.public_key().raw() != segment.genesis.segment_key.as_slice()", "false"),
            ("a serving barrier supplies the bucket time and only a park reads the keeper floor",
             "Some(time) => time,", "Some(_) => Timestamp(0),"),
            ("only the same occupied writer seat can lend its signer after tenure recording",
             "Arc::ptr_eq(&current.seat, &seated.seat)", "true"),
            ("only the same occupied writer seat can lend its signer after tenure recording",
             "|| !current.seat.writer().status().occupancy.holds(epoch.get())", ""),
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
             "if let Some(incident) = not_covered(database, at, &open.whole_rows) { self.incidents().record(incident); }", ("",)),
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
             "                self.keep_open_erases(*source, image).await?;\n", ("",)),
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
             "if named.loss != lost.loss() || named.source_cell != lost.cell() { return Err(malformed()); }", ("",)),
            ("a disposal names the lost regions before the sweep forgets the family",
             "collector.name_lost_regions(ended.db()).await?;", ("",)),
            ("a statement taken here is refused where the holds were read at or before the certified cut",
             "    if named.carried_from.is_none() { named.holds.read_after(lost)?; }\n", ("",)),
            ("a destroyed region is stated only with a decision about legal holds",
             "match region_of(form).map_err(field_refused)? {",
             ("match region_of(form).unwrap_or(RegionRuling::Released { statement: [0; 32] }) {",)),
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
             "Self::AfterErase(after) => DueKey::AfterErase(match after.purpose {",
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
             "DueKind::AfterErase | DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexExpiry | DueKind::ReactionConversion | DueKind::RowExpiry);",
             ("DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexExpiry | DueKind::ReactionConversion | DueKind::RowExpiry);",
              "DueKind::AfterErase | DueKind::Maintenance | DueKind::IndexExpiry | DueKind::ReactionConversion | DueKind::RowExpiry);",
              "DueKind::AfterErase | DueKind::ScopeJob | DueKind::Maintenance | DueKind::IndexExpiry | DueKind::RowExpiry);")),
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
             "Some(reporter) => reporter.arm_held_copies(self.database.options.database).await,", ("Some(_) => Ok(()),",)),
            ("the due of an erase looks at the log only over a settled prefix",
             "Err(error) if error.code == crate::errors::FLUSH_UNSETTLED => Ok(false),",
             ("Err(error) if error.code == crate::errors::FLUSH_UNSETTLED => Ok(true),",)),
            ("the due of an erase goes only where the ledgers were read and nothing is left",
             "&& self.database.erasure_reader.reading().is_some_and(|read| !read.erasures().has_unresolved()))", (")",)),
            ("a parked database answers the due of an erase as a seated one does",
             "if finishes { handle.writer().finish_erases().await } else { Ok(true) }", ("Ok(true)",)),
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

    def test_a_shards_row_deadline_is_homes_and_resolved_to_its_owner_when_it_fires(self):
        shell = "shard-due-route"
        for law, original, replacement in (
            ("a deadline-only submit names the deadline row's table for owner routing",
             "Mutation::RowDeadline(edit) => tables.extend(edit.address.key.typed_table()),", "Mutation::RowDeadline(_) => {},"),
            ("the pool arms and ends a deadline under the database the writer reports under, not the one whose head holds the roots (SHARD-v2 R4)",
             "reporter.arm_row_deadline(self.reported.0, timer).await", "reporter.arm_row_deadline(db.0, timer).await"),
            ("the pool arms and ends a deadline under the database the writer reports under, not the one whose head holds the roots (SHARD-v2 R4)",
             "reporter.row_deadlines_ended(self.reported.0, &self.ended,", "reporter.row_deadlines_ended(self.db.0, &self.ended,"),
            ("a deadline arms with the hint of the shard whose frame decided it (SHARD-v2 R4)",
             "let timer = |armed: Armed| RowDeadlineDue {\n                target,", "let timer = |armed: Armed| RowDeadlineDue {\n                target: DueTarget::Unsharded,"),
            ("a timer of a database of one shard encodes without a target, so its bytes are today's (SHARD-v2 R4)",
             "#[serde(default, skip_serializing_if = \"DueTarget::is_unsharded\")]\n    pub target: DueTarget,",
             "pub target: DueTarget,"),
            ("The runner fires against the database's own slots and retries a competing reaction conversion",
             "row_deadlines::fire_due(&self.registers, &self.log, &self.pool, db, due, &self.memory).await?",
             "row_deadlines::fire_due(&self.registers, &self.log, &self.pool, other, due, &self.memory).await?"),
            ("The runner fires against the database's own slots and retries a competing reaction conversion",
             "if !fired && !self.work.convert_reaction_due(db, due).await? {", "if !fired {"),
            ("Home matches the deadline event and records the fire before the head CAS",
             "index.stage_fire(roots, named.row.clone(), &named.role, named.slot.schedule().event_id, now)",
             "index.stage_fire(roots, named.row.clone(), &named.role, Uuid::nil(), now)"),
            ("Home matches the deadline event and records the fire before the head CAS",
             "        registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await?;\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        for original, replacement in (
            ("pub mod fired_dues;\n", "pub mod fired_dues;\npub mod shard_homes;\n"),
            ("    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {",
             "    async fn owning(&self, db: Db) -> Result<Db> { Ok(db) }\n    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {"),
            ("    pub(crate) fn timer_notices(&self)", "    pub fn shard_homes(&self) {}\n    pub(crate) fn timer_notices(&self)"),
            ("pub struct DueReportRecord {", "mod shard_homes;\npub struct DueReportRecord {"),
        ):
            self.check_forbidden_replacements(
                shell, "the shard-home register and the owning resolver are gone: a headless database's due is superseded (SHARD-v2 R4)",
                original, (replacement,),
            )

    def test_a_placed_sql_scan_reads_every_owner_under_one_pinned_capture(self):
        shell = "sql-pinned-capture"
        v = "SHARD-v2 ix-cut"
        for law, original, mutants in (
            ("the filtered read seals the root and staged extension before applying writes",
             "partition_share::require_single_log_meta(&root.meta)?;", ("",)),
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
             'context.partition.cut().timed()', ('read.cut().timed()',)),
            ("a vector read judges its calibration against the pinned cut's time (SHARD-v2 ix-cut)",
             'partition.partition.cut().recorded_time == Some(partition.bounds.system_time.lower())',
             ('read.cut().recorded_time == Some(partition.bounds.system_time.lower())',)),
            ("a search read judges expiry at the pinned cut's time (SHARD-v2 ix-cut)",
             'let now = partition.index_clock();', ('let now = partition.bounds.system_time.lower().0;',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_sql_sections_admit_canonical_places_and_keep_the_ranked_budget(self):
        for law, original, mutants in (
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "if owns_sql_place(partition, table, &place) {", ("if true {",)),
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "!place.is_empty() && matches!(sql_place(snapshot.lineage_keys(), class, place), Place::At(_))", ("true",)),
            ("SQL opens the projection through the whole resident owner before repair",
             "partition.require_pinned(&key.table)?;", ("",)),
            ("SQL opens the projection through the whole resident owner before repair",
             "super::section_snapshot(partition.read().head(), &key.table)?", ("partition.snapshot()",)),
            ("a placed SQL scan uses the pinned time and keeps the statement cap",
             "let next = snapshot.system_time_cap().unwrap_or(head.system_time).min(cap);",
             ("let next = head.system_time.min(cap);", "let next = snapshot.system_time_cap().unwrap_or(head.system_time);",)),
            ("the SQL planner reads claims from the captured declarations",
             "self.partitions().iter().flat_map(Partition::index_declarations)",
             ("self.partitions().iter().flat_map(|partition| partition.snapshot().index_declarations().cloned())",)),
        ):
            self.check_rejected_replacements("sql-pinned-capture", law, original, mutants)

    def test_loss_and_restore_validate_the_exact_annex_before_register_writes(self):
        for law, original, mutant in (
            ("declare loss validates the exact head annex replaced by its CAS",
             "                HeadAnnex::decode(&current.annex).ok_or_else(malformed)?;",
             "HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;"),
            ("cold restore validates the exact base annex before the register claim",
             "HeadAnnex::decode(&base.annex).ok_or(Refusal::Corrupted)?;\n        // No mark or resolution",
             "// No mark or resolution"),
            ("cold restore validates the exact base annex before the register claim",
             "if self.marked(db, annex).await.map_err(read_error)? {", "if false {"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (mutant,))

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
             "if evidence.database != *db {", "if false {"),
            ("a subscription reports an end by its version, never by its log position",
             "let version = self.version(end.0)?;", "let version = end.0;"),
            ("a subscription reports an end by its version, never by its log position",
             "let through = self.cut(committed)?;", "let through = committed;"),
            ("a subscription reports an end by its version, never by its log position",
             "held.filter(|_| version == at.0)", "held"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_terminal_successor_and_expected_time_keep_their_full_coordinates(self):
        for law, original, changes in (
            ("a hot local head must park and only cold heads classify as parked",
             "Place::Ended { moved: Some(pool_of(&current.pool)) }",
             ("Place::Ended { moved: None }",)),
            ("move evidence comes from the exact parked source register",
             "if record.db != *source {",
             ("if !record.db.same_database(source) {",)),
            ("the terminal successor must match the position and optional time floor",
             "(Some(as_of), Some(time)) => as_of >= time,",
             ("(Some(_), Some(_)) => true,",)),
            ("only a confirmed fork admits the successor order",
             "ChildBirth::Unrecorded => Err(decide::successor_unrecorded(successor)),", ("ChildBirth::Unrecorded => Ok(()),",)),
            ("terminal expected time compares the full options", "(_, _) => false,",
             ("(_, recorded) => recorded.is_none(),",)),
            ("a split ends its parent only while nothing after the cut was decided",
             "decided <= cut && cut <= head", ("decided <= head", "cut <= head")),
            ("a split judges the parked parent by the version it was decided through",
             "if split && !matches!(&observed.head.value, Head::Cold(_)) {", ("if false {",)),
            # A child of a split takes over no counter, so the parent's would be lost.
            ("a split judges the parked parent by the version it was decided through",
             "if folded.owed_owner_counters != 0 {", ("if !split && folded.owed_owner_counters != 0 {",)),
            # A mark that comes first leaves a database that can neither be resumed nor dropped.
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "if waits_for_counters(&evidence) && !standing.is_relied_on()", ("if false", "if waits_for_counters(&evidence)")),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "Ok(Some(owed)) if refuses && owed != 0 => return Err(counters_pending(db).into()),", ("",)),
            # A failure that comes again would keep the database from its end for ever.
            ("a Drop waits for the owed counters only where the read passes and somebody can deliver them",
             "Err(error) if !can_pass(&error) => {", ("Err(error) if false => {", "Err(error) => {")),
            ("a Drop waits for the owed counters only where the read passes and somebody can deliver them",
             "if self.heads.never_opens(db, version, ledgers).await? { return Ok(None); }", ("",)),
            ("a Drop waits for the owed counters only where the read passes and somebody can deliver them",
             "=> !record.counters.abandoned,", ("=> true,",)),
            ("only a confirmed fork admits the successor order",
             " if forks_at(at, as_of, version.0, evidence.cut_time_micros) => Ok(()),",
             (" => Ok(()),",)),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "if version == expected_version => Ok(self.seats.park(db).await?.head.version.0),",
             ("if version == expected_version => Ok(version),",)),
            ("a quarantined Drop preserves its observed revision and ordinary local writers park",
             "self.seats.park_selected(db, logkeeper_contract::HeadVersion(expected_version), &standing).await\n"
             "                            .map(|parked| parked.head.version.0)",
             ("Ok(expected_version)",)),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "let held = self.seats.held(db).is_some();", ("let held = false;",)),
            # A damaged entry would keep the Drop refused for as long as the writer is held, or an outage would end the head.
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "|| self.heads.never_parks(db, expected_version, ledgers, &evidence).await.unwrap_or(false);",
             (";", "|| self.heads.never_parks(db, expected_version, ledgers, &evidence).await.unwrap_or(true);")),
            # The statement would not count while this node holds the writer, or any outage would take the writer down.
            ("a held writer is given up only over a ledger that ends every park for good or with the order's statement",
             "Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Never(_)))",
             ("Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), false), LedgerWord::Never(_)))", "Ok(true)",
              "Ok(!matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Opens))")),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             ".ok_or_else(|| written_elsewhere(db))?", (".unwrap_or(Permit::Own)",)),
            ("a Drop ends a Hot head directly only where no writer can park it and never over a writer that can still park",
             "if self.heads.needs_empty_epoch(db, expected_version, &evidence, ledgers).await? {", ("if false {",)),
            ("a wake reads the erase ledgers before it moves the head, and an entry that is lost or cannot be read stops it",
             "lost: match refusal { Ok(refused) => refused, Err(_) => None },", ("lost: None,", "lost: refusal?,")),
            ("a wake reads the erase ledgers before it moves the head, and an entry that is lost or cannot be read stops it",
             "ledgers.refusal(db, &current.head.value),", ("ledgers.lost_entry(db, &current.head.value),",)),
            ("a wake reads the erase ledgers before it moves the head, and an entry that is lost or cannot be read stops it",
             "unkept: kept_root.err(),", ("unkept: None,",)),
            ("a seat reads the way below the head before any seal replaces it, and the seal is over that head",
             "None => self.look(db, &log, &current.head).await?,", ("None => todo!(),",)),
            ("a seat reads the way below the head before any seal replaces it, and the seal is over that head",
             "if !way.is_of(decided.version) {", ("if false {",)),
            ("the empty segment of a Drop is sealed over the head that was judged, and keeps no writer",
             "|| found != *standing {", ("{",)),
            # A key home that can be repaired would end a database, or an operator would have no way to its end.
            ("an undisputed Drop from Hot fences the segment and is admitted only where no writer can park",
             "match (ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), unread) {",
             ("match (ledger_word(unread_ledgers(unread.as_ref()), true), unread) {",
              "match (ledger_word(unread_ledgers(unread.as_ref()), false), unread) {")),
            ("an undisputed Drop from Hot fences the segment and is admitted only where no writer can park",
             "(LedgerWord::NotNow, Some(refused)) => Err(super::seats::counters_unread(db, refused)),", ("(LedgerWord::NotNow, Some(_)) => Ok(None),",)),
            ("an order over a head that nobody can suspend ends only an epoch without a commit",
             "may_precede_commits(unparkable, suspended, read_holds, tail.is_some(), committed.sealed_at != committed.writer_epoch)",
             ("may_precede_commits(unparkable, suspended, read_holds, tail.is_some(), false)", "false")),
            ("a seat asks for a lost entry and for one that cannot be read",
             "None => self.unread_entry(db, head).await,", ("None => Ok(None),",)),
            ("a listed entry under a mark at no position refuses every open unless it opens or is gone",
             "Err(error) => return Ok(Some(unnumbered(issuer, position, error))),", ("Err(_) => {}", "Err(error) => return Err(error),")),
            ("the mark of an ended database is closed at no position only over a ledger that never had another one",
             "if !is_whole(Some(mark.erase), positions.len(), told) => MarkStanding::Lost,",
             ("if !is_whole(Some(mark.erase), positions.len(), retired.is_some()) => MarkStanding::Lost,",)),
            ("the mark of an ended database is closed at no position only over a ledger that never had another one",
             "self.reread(ended.database(), positions.len(), told).await?;",
             ("self.reread(ended.database(), positions.len(), retired.is_some()).await?;",)),
            ("only an entry that the mark counts and the ledger lacks is answered as lost",
             "Counted::First(_) | Counted::Retired => None,", ("_ => None,",)),
            ("a Drop under a restore ends the base that the ledger, the standing and the order were judged on",
             "let why = if ledgers.lost_entry(db, &base.head.value).await?.is_some() {", ("let why = if true {",)),
            ("a Drop under a restore ends the base that the ledger, the standing and the order were judged on",
             "if matches!(ledger_word(unread_ledgers(unread.as_ref()), gives_up_counters), LedgerWord::Never(_)) {",
             ("if unread.is_some() {", "if matches!(ledger_word(unread_ledgers(unread.as_ref()), false), LedgerWord::Never(_)) {")),
            ("a Drop under a restore ends the base that the ledger, the standing and the order were judged on",
             "self.under_lost_restore(db, ledgers, lost, !waits_for_counters(&evidence), damaged)", ("self.under_lost_restore(db, ledgers, lost, true, damaged)",)),
            ("a Drop under a restore ends the base that the ledger, the standing and the order were judged on",
             "self.judge_drop(db, version, &base, Some(Unparkable::LostEntry), &evidence, Some(hidden.retry))?;", ("",)),
            # A restore undoes the lift of a hold. A decision over the head below it would end a database whose hold stands again.
            ("a hold decision ends a database under a restore only if it names that restore, and none elsewhere",
             "Some(Unparkable::LostEntry), &evidence, Some(hidden.retry))?;",
             ("Some(Unparkable::LostEntry), &evidence, None)?;", "Some(Unparkable::LostEntry), &evidence, record_restore)?;")),
            ("a hold decision ends a database under a restore only if it names that restore, and none elsewhere",
             "        record.holds.require_restore(db, hidden)\n    }\n", ("        Ok(())\n    }\n",)),
            # An order whose restore was shown or given up looked at other holds than those that stand.
            ("a hold decision ends a database under a restore only if it names that restore, and none elsewhere",
             "self.judge_drop(db, version, &committed, unparkable, &evidence, None)?;",
             ("self.judge_drop(db, version, &committed, unparkable, &evidence, record_restore)?;",)),
            ("only a confirmed drop create may answer with the proposed deadline",
             "Ok(Created::Theirs(existing)) => Ok(existing.value),", ("Ok(Created::Theirs(_)) => Ok(record.clone()),",)),
            ("only a confirmed drop create may answer with the proposed deadline",
             'Err(Unfinished::Unsettled) => Err(Anomaly::from_code(\n'
             '                rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} drop record outcome is unsettled"),\n'
             '            )),',
             ("Err(Unfinished::Unsettled) => Ok(record.clone()),",)),
            ("a hold decision over the head alone, or over another restore, is refused",
             "let Err(current) = drop_step::check_restore(named, hidden) else { return Ok(()) };",
             ("let current = hidden; if named.is_none() || named == hidden { return Ok(()); }",
              "let current = hidden; if named.is_some() == hidden.is_some() { return Ok(()); }",
              "let current = hidden; if hidden.is_none() || named == hidden { return Ok(()); }",
              "let Err(current) = drop_step::check_restore(named, named) else { return Ok(()) };")),
            ("a hold decision over the head alone, or over another restore, is refused",
             "Remedy::HoldsOverRestore { restore: current }", ("Remedy::HoldsOverRestore { restore: named }",)),
            ("a hold decision over the head alone, or over another restore, is refused",
             "Self::Unbound => None,\n        };\n        let Err(current)",
             ("Self::Unbound => hidden,\n        };\n        let Err(current)",)),
            ("a Drop under a restore ends the base that the ledger, the standing and the order were judged on",
             "match seal_end(&hidden.log, db, base.head.version,", ("match seal_end(&self.log(db), db, base.head.version,",)),
            ("only the one record of a restore that ended with the database may lie past its end",
             "end.saturating_add(u64::from(inquiry.over_restore))", ("end.saturating_add(1)", "u64::MAX")),
            ("a status over a ledger that lost an entry is refused, never answered as no erase",
             "None => lost_entry(store, &self.domain, self, issuer).await?.map_or(Ok(None), Err),", ("None => Ok(None),",)),
            ("a last Park repeats its seal with the cut root before it releases the writer",
             "self.names_active(&current, &ready.serving, ready.seated_epoch).is_some() && only_ends(&current.head)",
             ("self.names_active(&current, serving, seated_epoch).is_some()",)),
            ("another node's writer is gone only by its exact advertisement, for the selected version and writer",
             "if !absence.names(version, writer) { return Ok(None); }", ("",)),
            ("an undisputed Drop from Hot fences the segment and is admitted only where no writer can park",
             "matches!(&selected, DropScope::Quarantined { .. }), unparkable.is_some(),",
             ("matches!(&selected, DropScope::Quarantined { .. }), true,",)),
            ("a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies",
             "of_this: incident.database == db, named: named == Some(&incident.digest()),", ("of_this: true, named: true,",)),
            ("a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies",
             "Ordered::Quarantine { replaced: *version == predecessor }", ("Ordered::Quarantine { replaced: true }",)),
            ("a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies",
             "?.0 == genesis.predecessor_end()", ("?.0 >= genesis.predecessor_end()",)),
            ("a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies",
             "match seal_end(log, db, committed.head.version, next, envelope, bound).await? {",
             ("match seal_end(log, db, committed.head.version, next, envelope, None).await? {",)),
            ("a Drop without a corroborated held batch binds its incident and ends only at a tail that Logkeeper certifies",
             "Err(Refusal::InvalidFence) if guessed => Ok(place_run::Told::NotLast),",
             ("Err(_) if guessed => Ok(place_run::Told::NotLast),",)),
            ("an undisputed Drop from Hot fences the segment and is admitted only where no writer can park",
             "let late = order_may_precede_commits(committed, unparkable, evidence, tail.as_ref());", ("let late = false;",)),
            ("the terminal ending passes the requested position to the versioned seal",
             "expected_end: through,\n            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }",
             ("expected_end: Lsn(0),\n            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }",)),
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
            ("pending dues continues on the logical version line",
             "at: rtdb_value::coord::Version(undone.at),", "at: rtdb_value::coord::Version(undone.position),"),
            ("pending dues carries typed marker versions to the wire renderer",
             "Restored(Option<(Version, Version, Option<i64>)>),", "Restored(Option<(Version, u64, Option<i64>)>),"),
        ):
            self.check_rejected_replacements("restore-mark-versions", law, original, (mutant,))

    def test_cold_restore_outcomes_keep_the_authenticated_marker_lsn(self):
        for law, original, mutant in (
            ("persisted restore evidence binds the checkpoint LSN to the signed marker's predecessor",
             "|| next(Lsn(recorded.restore.through)).map_err(|_| invalid_restore())? != at",
             "|| next(Lsn(recorded.restore.at)).map_err(|_| invalid_restore())? != at"),
            ("initial restore and its retry report the authenticated marker LSN",
             "Told::Receipt(acts.restored_by(db, retry_digest, self.marker).await?)",
             "Told::Receipt(acts.restored_by(db, retry_digest, None).await?)"),
            ("initial restore and its retry report the authenticated marker LSN",
             "let marker_position = receipt.restored.as_ref().map(rtdb_cell_records::records::RestoredCut::marker_lsn)",
             "let marker_position = receipt.restored.as_ref().map(|cut| Ok(logkeeper_contract::Lsn(cut.mark.at)))"),
            ("the restored cut carries the checkpoint LSN to the adapter",
             "pub source_through: Lsn,", "pub source_through: u64,"),
            ("the restored cut writes the physical checkpoint and the logical marker into their wire fields",
             "source_through: cut.source_through.0,", "source_through: cut.mark.at.0,"),
        ):
            self.check_rejected_replacements("restore-receipt-coordinates", law, original, (mutant,))

    def test_terminal_and_lineage_use_the_selected_version_of_the_checked_root(self):
        for law, original, mutants in (
            ("a head birth takes the frontier only from the exact named checkpoint",
             "    Ok(Version(version))\n",
             ("    Ok(Version(fork.at))\n",)),
            ("the registered source binds the checkpoint before opening the logical frontier",
             "!ends_at(self.database.as_u128(), self.through.0, checkpoint.db.db.0, checkpoint.through.0)",
             ("checkpoint.through != self.through", "checkpoint.db.db.0 != self.database.as_u128()")),
            ("the registered source binds the checkpoint before opening the logical frontier",
             "self.at_checkpoint(image.basis.checkpoint().ok_or_else(unregistered)?)?;",
             ("",)),
            ("only a confirmed fork admits the successor order",
             "forks_at(at, as_of, version.0, evidence.cut_time_micros)",
             ("forks_at(at, as_of, recorded_at.0, evidence.cut_time_micros)",)),
            ("the default split source uses the observed head's logical version",
             "(db, version, evidence.cut_time_micros)",
             ("(db, Version(recorded_at.0), evidence.cut_time_micros)",)),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, mutants)

    def test_an_end_needs_the_seal_and_the_frame_of_its_cut_and_an_unopened_database_signs_one_first(self):
        kept = "a terminal cut above zero needs its exact seal and the frame that states its version"
        opened = "a recorded End is read at the position of the frame that states its version"
        for shell, law, original, mutants in (
            ("terminal-split", kept, "if cut == Version(0) { return Ok(None); }", ("return Ok(None);",)),
            ("terminal-split", kept, "inherited.filter(|through| cut <= *through)", ("None",)),
            ("terminal-split", kept, "if frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())? != cut {", ("if false {",)),
            ("terminal-split", opened, "if evidence.cut_version == Version(0) { Ok(Lsn(0)) } else { Err(terminal_unsettled()) }", ("Ok(Lsn(0))",)),
            ("terminal-split", opened, "log.facts())? != evidence.cut_version {", ("log.facts())? == Version(0) {",)),
            ("terminal-split", opened, "position: kept_cut(log, db, &evidence)?.0", ("position: evidence.cut_version.0",)),
            ("terminal-successor", "a suspension or a terminal seal seats an unopened database once",
             "if !self.heads.is_unopened(db).await? { return Ok(version); }", ("return Ok(version);",)),
            ("terminal-successor", "a database is unopened while it holds versions and no checkpoint",
             "Ok(line.version(head.recorded())? != Version(0))", ("Ok(head.recorded().0 > 0)",)),
            ("terminal-successor", "a parked terminal seal checks time and successor before ordering",
             "let opened = self.sign_birth(db, &tenancy, version).await?;", ("let opened = version;",)),
            ("terminal-successor", "a parked terminal seal checks time and successor before ordering",
             "if prepared.is_err() && opened != version { self.give_up_signer(db, &tenancy).await; }", ("",)),
            ("suspension", "suspend returns the original fence selected by the Park seal",
             "                self.give_up_signer(db, tenancy).await;\n                Told::GivenUp", ("                Told::GivenUp",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_terminal_time_uses_the_checked_recorded_position(self):
        for law, original, mutant in (
            ("a terminal timestamp is available only at the observed physical position",
             "line.version(observed.head.value.recorded()).ok().map(|version| version.0)",
             "Some(observed.head.value.recorded().0)"),
            ("a terminal timestamp is available only at the observed physical position",
             "terminal_step::witnessed(translated, expected.0)",
             "terminal_step::witnessed(Some(expected.0), expected.0)"),
            ("terminal uses the recorded time carried with the checked position",
             "recorded_cut.time_micros", "Some(head.0 as i64)"),
            ("cell's cut time takes a logical version",
             "cut_time(&self, db: Db, version: Version)", "cut_time(&self, db: Db, version: u64)"),
            ("writer's restore time port carries a logical version",
             "RestoreCapTime { version: Version, reply: Reply<Option<Timestamp>> }",
             "RestoreCapTime { version: u64, reply: Reply<Option<Timestamp>> }"),
        ):
            self.check_rejected_replacements("terminal-cut-time", law, original, (mutant,))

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
            ("parking resolves and installs the time at the parked root cut",
             "let time = self.database.fork_history().restore_cap_time(through).await?;",
             "let time = Some(root.root_publish.t_through);"),
            ("cold restore stages a head with the resolved marker time",
             "Ok(RecordedCut::parked(opening.fields.cap_time_micros, frame_digest))",
             "Ok(RecordedCut::parked(opening.fields.restore_time_micros, frame_digest))"),
            ("cold restore stages a head with the resolved marker time",
             "let cut = parked_restore_cut(at, &sealed_restore.opening, recorded.marker.frame_digest)?;",
             "let cut = RecordedCut::parked(self.database.fork_history().restore_cap_time(at.0).await?.map(|time| time.0), recorded.marker.frame_digest);"),
            ("exposing the restore checks its scope time against the staged cut",
             "let evidence = parked_restore_cut(head.value.recorded(), &last_restore.opening, recorded.marker.frame_digest)?;",
             "let evidence = RecordedCut::parked(None, recorded.marker.frame_digest);"),
            ("restore exposure retains the staged time option",
             "if cut != evidence { return Err(corrupt()); }", ""),
            ("restore exposure retains the staged time option",
             "marker.frame.opening.header.digest())", "[0; 32])"),
            ("exposing the restore checks its scope time against the staged cut",
             "retry: scope.retry_digest, cut: evidence, rewind: Some(&last_restore),",
             "retry: scope.retry_digest, cut: evidence, rewind: None,"),
            ("a dependency stamp exposes its parked head without a rewind",
             "retry: recorded.retry, cut: recorded.cut(), rewind: None,",
             "retry: recorded.retry, cut: recorded.cut(), rewind: Some(&last_restore),"),
            ("Heads delivers the cut time from the same head observation",
             "time_micros: observed.cut.time_micros,", "time_micros: None,"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))

    def test_the_explicit_park_keeps_the_prepared_cut(self):
        for law, original, mutant in (
            ("the private attachment verifies the same genesis, batch and cut before preparation",
             "genesis == Some(&proof.witness.genesis), stamped", "true, stamped"),
            ("the private attachment verifies the same genesis, batch and cut before preparation",
             "check_park_birth(current, image, cut, proof)?;", ""),
            ("the private attachment verifies the same genesis, batch and cut before preparation",
             "cut::reopen(image.cut.through.0, register_input.is_some(), body)",
             "cut::reopen(image.cut.through.0, true, body)"),
            ("the register preserves the full optional cut time",
             "cut::append(&mut bytes, cut);", "cut::append(&mut bytes, RecordedCut::default());"),
            ("the staged Park cut binds the database revision root position chain and annex",
             "cut::prepare(through.0, private, cut, &attachment)", "cut::prepare(0, private, cut, &attachment)"),
            ("park installs its cut under the same database version and through",
             "registers.prepare_park_cut(&envelope, cut, birth.map(|proof| (&observed.head.value, proof))).await?;", ""),
            ("park installs its cut under the same database version and through",
             "Route::ParkFromFence(Box::new(kept.checkpoint().clone()))", "Route::Park"),
            ("publication only takes the parked time at the matching cut",
             "self.open_park_cut(&next.db, current.version, image, &next.annex, register_input).await;",
             "self.open_park_cut(&next.db, next.version, image, &next.annex, register_input).await;"),
            ("the staged Park cut binds the database revision root position chain and annex",
             "let envelope = SealEnvelope::new(db, expected, cut).with_annex(annex.clone());",
             "let envelope = SealEnvelope::new(db, expected, cut);"),
            ("the staged Park cut binds the database revision root position chain and annex",
             "Some(input) => envelope.with_register_input(input.clone()).digest(),",
             "Some(_) => envelope.digest(),"),
            ("a contender cannot overwrite or borrow a different prepared Park cut",
             "Some(_) => Err(malformed()),\n        }\n    }", "Some(_) => Ok(()),\n        }\n    }"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (mutant,))

    def test_terminal_adoption_uses_the_moved_cut_time_and_digest(self):
        matching = "cold rehome changes placement by CAS and keeps the image, feed key and annex"
        for law, original, replacement in (
            (matching, "if !head.db.same_database(&next.db) { return Err(malformed()); }", ""),
            (matching, "if !annex_step::birth(next.version.0, matches!(&next.head, Head::Cold(_)), next.annex.len()) {",
             "if false {"),
            (matching, 'let Some(seal) = envelope else { return Err(judge_refusal("Only a Move seal changes the pool of a head")); };', ""),
            (matching, "if envelope.is_some_and(|seal| head.version != seal.expected()) { return Err(RegisterError::Lost); }",
             "if envelope.is_some_and(|seal| head.version < seal.expected()) { return Err(RegisterError::Lost); }"),
            (matching, "keeps_annex: matches!(seal.annex(), SealAnnex::Keep),", "keeps_annex: true,"),
            (matching, "consumes: seal.move_control() == Some(control.digest),", "consumes: true,"),
            (matching, "annex: head.annex == next.annex,", "annex: true,"),
            (matching, "(Head::Cold(fenced), Head::Cold(adopted)) if fenced == adopted", "(Head::Cold(_), Head::Cold(_))"),
            ("adoption verifies the inherited proof for the recorded origin under the empty annex",
             "if !has_floor { return Err(invalid()); }", ""),
            ("adoption bounds carried floor evidence by the moved cut",
             "if at > through || annex.floor_lsn.is_some_and", "if annex.floor_lsn.is_some_and"),
            ("cold move rechecks the raised floor seal before the destination CAS",
             "from_log, old, Some(&history), Version(floor.position),", "from_log, old, Some(&history), Version(1),"),
            ("cold move rechecks the raised floor seal before the destination CAS",
             "floor_frame.as_ref())?;", "floor_frame.as_ref());"),
            ("the shared head keeps the cut when its recorded position holds",
             "=> return Ok(*cut),", "=> {}"),
            ("pool adoption passes its checked source head for cut evidence",
             "log.adopt_move_at(old, fence.id()?).ours().await",
             "from_log.adopt_move_at(old, fence.id()?).ours().await"),
            ("a moved cut retains its time and digest from the checked source observation",
             "let encoded = encode_with_birth(epoch, cut, &bytes, birth, next.version)?;",
             "let encoded = encode_with_birth(epoch, RecordedCut::default(), &bytes, birth, next.version)?;"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))

    def test_single_stream_birth_reactions_use_the_logical_cut(self):
        for law, original, mutant in (
            ("single stream fork reactions select the inherited version of the registered image",
             "let position = folded.inherited_birth_version().ok_or_else(|| {",
             "let position = folded.birth_root_lsn().map(|lsn| Version(lsn.0)).ok_or_else(|| {"),
            ("cell reads the fold of the same registered fork before staging its reactions",
             "folded_fork_birth(registered).await", "folded_fork_birth(&another).await"),
            ("writer checks the registered fork image through cold admission",
             "&ColdRoot::Fork(birth.fork().clone())", "&ColdRoot::Fork(other.fork().clone())"),
        ):
            self.check_rejected_replacements("fork-reaction-version", law, original, (mutant,))

    def test_unsigned_discard_uses_the_checked_birth_version(self):
        law = "unsigned discard opens the inherited version of the checked registered birth"
        for original, mutant in (
            ("folded.inherited_birth_version() != Some(requested)",
             "folded.birth_root_lsn().map(|lsn| Version(lsn.0)) != Some(requested)"),
            ("Head::Cold(cold) if cold.root == image.root => &cold.basis,",
             "Head::Cold(cold) => &cold.basis,"),
            ("if *through == image.through && *digest == logkeeper_contract::root_digest(&image.root) => basis,",
             "if *through == image.through => basis,"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_a_discard_keeps_only_whether_its_fork_has_a_filter(self):
        for law, original, mutant in (
            ("a discard keeps whether its fork has a filter and never which",
             "    pub filtered: bool,\n", "    pub filter: Option<rtdb_history::fork_scope::ForkScopeFilter>,\n"),
            ("a signed birth is discarded only by an order that knows whether it has a filter",
             "\n                || point.filter.is_some() != target.filtered", ""),
            ("an unsigned birth is discarded only by an order that knows whether it has a filter",
             "|| fork.filtered.is_some() != target.filtered {", "{"),
        ):
            self.check_rejected_replacements("fork-discard-fence", law, original, (mutant,))

    def test_unsigned_discard_fences_the_checked_child_root(self):
        self.check_rejected_replacements(
            "fork-discard-fence",
            "the discard authority carries typed physical evidence for an unsealed birth",
            "Unsealed { root_lsn: Lsn },", ("Unsealed { root_lsn: u64 },",),
        )
        self.check_rejected_replacements(
            "fork-discard-fence",
            "unsigned discard carries the checked root LSN independently of the selected version",
            "VerifiedDiscardBirth::Unsealed { root_lsn: rtdb_value::coord::Lsn(image.through.0) }",
            ("VerifiedDiscardBirth::Unsealed { root_lsn: rtdb_value::coord::Lsn(requested.0) }",),
        )
        self.check_rejected_replacements(
            "staging-disposal", "the unsealed fork witness takes the inherited source cut",
            "if Lsn(position) == root_lsn",
            ("if position == target.cut.position", "if true"),
        )

    def test_pool_adoption_keeps_inherited_versions_distinct_from_positions(self):
        for law, original, mutant in (
            ("pool adoption reads the logical birth version from the checked source fold",
             "let inherited_version = match folded.inherited_birth_version {\n            Some(inherited) => Some(inherited),\n            None => self.imported_birth(log.database()).await?.map(|imported| imported.birth_version()),\n        };",
             "let inherited_version = folded.birth_root_lsn.map(|lsn| Version(lsn.0));"),
            ("the adoption port carries a typed inherited version alongside the recorded position",
             "source: &DbRef, inherited_version: Option<Version>, origin: Option<BirthOrigin>",
             "source: &DbRef, inherited_version: Option<u64>, origin: Option<BirthOrigin>"),
            ("adoption checks the inherited version against the folded version",
             "if signed_version != inherited_version",
             "if signed_version.is_some_and(|version| version.0 > through.0)"),
            ("adoption bounds carried floor evidence by the moved cut",
             "|birth| birth.witness.genesis.base > through",
             "|birth| birth.witness.genesis.predecessor_end() > through"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (mutant,))

    def test_scoped_loss_and_fork_floors_read_the_destination_observation(self):
        for law, original, replacement in (
            ("waking a cold head passes its declared loss birth into seat acquisition",
             "&looked.way, loss_predecessor).await", "&looked.way, None).await"),
            ("hot seal delegates directly to Seat::seal_hot",
             "rtdb_log::seat::Seat::seal_hot(log, decided, loss_predecessor).await?",
             "log.seal(expected, next.clone()).await"),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "head.fork_birth(&log.db).map_err(log_error)?", "None"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "succeeds: lost.0 == predecessor,", "succeeds: true,"),
            ("a fork that never woke takes its floor only from the birth root that its head stands on",
             "opened.meta.birth_edge() == installed.birth_edge() && opened.meta.lineage_id() == installed.lineage_id();", "opened.meta.birth_edge() == installed.birth_edge();"),
            ("a fork that never woke takes its floor only from the birth root that its head stands on",
             "birth.image() == &image, matches!", "true, matches!"),
            ("the restore marker pairs the acknowledged frame with its own seal",
             "log.acknowledged_frame(&segment, at, segment_end)", "log.acknowledged_frame(&segment, at, None)"),
            ("scoped rewind reads the fork birth from the observation",
             "        if log.scoped_heads().is_some() {\n            return Err(birth_evidence_missing());\n        }", ""),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "log.observed_frame(observed, at).await?", "log.observed_frame(observed, root_lsn).await?"),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "log.observed_frame(observed, at).await?\n            .into_option_or_loss()?",
             "log.observed_frame(observed, at).await?.into_option()"),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "if at > self.database.require_prefix()?.head {\n            return Err(birth_evidence_missing());\n        }",
             "if at > self.database.require_prefix()?.head {\n            return Ok(None);\n        }"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "Ask::Birth => view.require_durable_birth(log, segment).await?,", "Ask::Birth => {}"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "birth_run::Ask::Copy => self.birth_copied(log).await,", "birth_run::Ask::Copy => Ok(true),"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "self.ensure_durable_birth(epoch, log, segment, through).await", "Ok(())"),
            ("both restore readers bind the payload to the actual exact frame",
             "seal_evidence_step::read_floor(evidence, floor.exact_frame.as_ref())", "seal_evidence_step::read_floor(evidence, None)"),
            ("the reported inherited cut comes from its own evidence",
             "evidence: Some(evidence), exact_frame }", "evidence: Some(evidence), exact_frame: None }"),
            ("head validation requires a floor and checks the inherited proof",
             "fork_birth_proves(base, proof)", "true"),
            ("head validation requires a floor and checks the inherited proof",
             "genesis.predecessor_end().0, start.position, at, fork_birth_proves(base, proof)",
             "start.position, start.position, at, fork_birth_proves(base, proof)"),
            ("a proved fork floor uses the predecessor for imported histories and cannot exceed its cut",
             "if imported { predecessor } else { start }", "start"),
            ("a proved fork floor uses the predecessor for imported histories and cannot exceed its cut",
             "proved && boundary <= at", "proved"),
            ("a scoped head encodes birth and restore evidence slots", "let (birth, rest) = take_evidence(fields)?;", "let birth = &[];"),
            ("the scoped codec writes evidence in the same birth then restores order",
             "append_field(&mut bytes, birth.restores);", "append_field(&mut bytes, birth.birth);"),
            ("the scoped register reads and writes one verified evidence prefix",
             "evidence::header([0; HEADER_SIZE], epoch, birth)", "evidence::header([0; HEADER_SIZE], epoch, BirthEvidence::default())"),
            ("a pool move carries the source's birth slot to the destination head",
             "split_birth(replaced).ok_or_else(malformed)?.0", "BirthEvidence::default()"),
            ("a pool move carries the source's birth slot to the destination head",
             "let encoded = encode_with_birth(epoch, cut, &bytes, birth, next.version)?;",
             "let encoded = encode_with_birth(epoch, cut, &bytes, BirthEvidence::default(), next.version)?;"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))
        for law, original, replacement in (
            ("the link of a loss is asked over the head that the seat was decided on",
             "            verify_loss_link(log, lost, &image.basis).await?\n", "            Linked::no_loss()\n"),
            ("the link of a loss is asked over the head that the seat was decided on",
             "if child.version != decided.version {", "if false {"),
            ("the link of a loss is asked over one checked head of the lost database, whose annex and envelope are read too",
             "predecessor.check_head(&head.value).map_err(crate::log_error)?;", ""),
            ("the link of a loss is asked over one checked head of the lost database, whose annex and envelope are read too",
             "crate::head_annex::HeadAnnex::decode(&head.annex).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;",
             "let _ = crate::head_annex::HeadAnnex::decode(&head.annex);"),
            ("the link of a loss is asked over one checked head of the lost database, whose annex and envelope are read too",
             "    predecessor.require_end_envelope(&head).await.map_err(crate::log_error)?;\n    Ok(linked)", "    Ok(linked)"),
            ("a birth that names no lost database is the only way past the link",
             "Ok(Self::seal_linked(log, decided, linked).await)", "Ok(log.seal_hot_decided(decided).await)"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))
        for law, original, replacement in (
            ("only the first seat says that a birth names no lost database",
             "    pub fn no_loss() -> Self { Self(()) }\n}\n",
             "    pub fn no_loss() -> Self { Self(()) }\n}\n\nfn unasked() -> Linked { Linked::no_loss() }\n"),
            ("production seals a decided head only through the seat, which takes the evidence of the link",
             "    pub async fn seal_hot_decided(&self, decided: &Versioned<Head>) -> WriteResult<Sealed> {",
             "    pub async fn seal_unasked(&self, decided: &Versioned<Head>) -> WriteResult<Sealed> {\n"
             "        self.seal_hot_decided(decided).await\n    }\n\n"
             "    pub async fn seal_hot_decided(&self, decided: &Versioned<Head>) -> WriteResult<Sealed> {"),
            ("the pool heads seal a decided head only in their tests",
             "#[cfg(test)]\nmod tests {",
             "async fn seal_unasked(log: &DatabaseLog, head: &Versioned<Head>) { let _ = log.seal_hot_decided(head).await; }\n\n"
             "#[cfg(test)]\nmod tests {"),
            ("the seat has one place without a loss and one that seals",
             "            Linked::no_loss()\n", "            let _ = Linked::no_loss();\n            Linked::no_loss()\n"),
            ("the seat has one place without a loss and one that seals",
             "        log.seal_hot_decided(decided).await\n",
             "        let _ = log.seal_hot_decided(decided).await;\n        log.seal_hot_decided(decided).await\n"),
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
            ("rewind retirement is strictly below the observed floor", "self.open_restore_basis(&observed, floor, BasisRequest::Exact(target)).await?",
             "self.open_restore_basis(&observed, RestorableFloor::default(), BasisRequest::Exact(target)).await?"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "own: fork.child().0 == log.database().into_bytes(),", "own: true,"),
            ("the birth proof verifies the childs opening at its singleton batch", "self.frame.verify(&self.witness, self.witness.genesis.base)",
             "self.frame.verify(&self.witness, seal.last)"),
            ("a parked restore exposes its authenticated marker at the same physical LSN as the parked head",
             "if parked != opening.fields.marker_position {", "if parked.0 != opening.fields.marker_version.0 {"),
            ("a parked restore exposes its authenticated marker at the same physical LSN as the parked head",
             "let evidence = parked_restore_cut(head.value.recorded(), &last_restore.opening, recorded.marker.frame_digest)?;",
             "let evidence = RecordedCut::parked(scope.cut_time_micros, recorded.marker.frame_digest);"),
            ("restore replay checks cut proof and lineage before applying the fold",
             "crate::restore_proof::authenticates_restore(proof, scope.database, position, scope.cut_time_micros, self.frame_facts)", ""),
            ("the saved proof and exact marker are checked before exposure",
             "Told::Same(read.as_ref() == Some(recorded))", "Told::Same(true)"),
            ("the saved proof and exact marker are checked before exposure",
             "            erased,\n        };", "            erased: Default::default(),\n        };"),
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
            "row_addresses.rewind(rtdb_value::coord::Version(position));",
            ("",),
        )
        self.check_rejected_replacements(
            "inherited-restore", law,
            ".restore(restore)?;\n        definitions.restore(position, changed);\n        global_generations.rewind(rtdb_value::coord::Version(position));\n        owner_counters.rewind(rtdb_value::coord::Version(position));",
            (".restore(restore)?;\n        definitions.restore(position, changed);\n        global_generations.rewind(rtdb_value::coord::Version(position));\n        owner_counters.rewind(rtdb_value::coord::Version(at));",),
        )

    def test_r79_restore_proves_the_surviving_cut_and_committed_incarnation(self):
        for law, original, mutants in (
            ("cold rewind checks the source root and first batch in physical coordinates and the cap and marker on the version line",
             "exact_custody_seal(sealed, marker_lsn.0)", ("exact_custody_seal(sealed, marker_cut.position)",)),
            ("cold rewind checks the source root and first batch in physical coordinates and the cap and marker on the version line",
             "writer.genesis.base.0, batch.previous_last.0, batch.last.0", ("writer.genesis.base.0, source_through.0, batch.last.0",)),
            ("cold rewind checks the source root and first batch in physical coordinates and the cap and marker on the version line",
             "(restored.cap, restored.at, restored.cap_time)", ("(restored.cap, marker_lsn.0, restored.cap_time)",)),
        ):
            self.check_rejected_replacements("r79-restore-certificate", law, original, mutants)

    def test_split_children_require_their_reserved_fork_at_the_exact_cut(self):
        for law, original, replacement in (
            ("each split child has an eligible completed fork reservation",
             "rtdb_log::checked_head(&child_log, &head.value)?;", ""),
            ("each split child has an eligible completed fork reservation",
             "if matches!(&head.value, Head::End { .. }) {",
             "if false {"),
            ("a split without an explicit source requires at least two children",
             "distinct, self.split_source.is_some(),", "distinct, true,"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "rtdb_lineage::lineage::child_birth(buffers.object_store().as_ref(), source_db.0, child.0).await?,",
             "rtdb_lineage::lineage::child_birth(buffers.object_store().as_ref(), db.0, child.0).await?,"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "point.cut.basis.database.0 != source_db.0.into_bytes() || birth.child().0 != child.0.into_bytes()",
             "birth.child().0 != child.0.into_bytes()"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "point.cut.basis.version != source_version || point.time_micros() != source_time",
             "point.cut.basis.version != source_version"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "if point.filter.map(|digest| digest.0) != Some(*filter_digest) {", "if false {"),
            ("the filtered birth names both the parent and the child",
             "birth.owner.as_u128(), birth", "child.as_u128(), birth"),
            ("the filtered birth names both the parent and the child",
             "self.parent.as_u128(), parent.as_u128(), child.as_u128()", "parent.as_u128(), parent.as_u128(), child.as_u128()"),
        ):
            self.check_rejected_replacements("terminal-split", law, original, (replacement,))

    def test_terminal_retention_does_not_allow_disposal_or_folding_or_skip_an_erase(self):
        for law, original, changes in (
            ("held disposal defers before releasing or retiring roots",
             "return match collector.settle_issuer(&log, ended, &order).await {",
             ("let _ = match collector.settle_issuer(&log, ended, &order).await {",)),
            ("only a witnessed lower bound reaching the deadline releases disposal",
             "Some(lower) if lower >= until => None,", ("Some(lower) if lower + 1 >= until => None,",)),
            ("each floor CAS attempt refuses a raise against an ended head",
             "ended: matches!(head.value, Head::End { .. }),", ("ended: false,",)),
            ("an erase timer runs the erase pass regardless of lifecycle",
             "Ok(if self.work.erase(db).await? { FireOutcome::Done } else { FireOutcome::NotYet })",
             ("if !held { self.work.erase(db).await?; }\n                Ok(FireOutcome::Done)",
              "self.work.erase(db).await?;\n                Ok(FireOutcome::Done)")),
            ("a collect timer runs the collection pass regardless of lifecycle",
             "let collected = self.work.collect(db).await?;",
             ("let HeadFireState::Hot = self.classify_head(db).await? else { return Ok(FireOutcome::Superseded) };\n"
              "                let collected = self.work.collect(db).await?;",)),
            ("the predicate job completes from the exact retained terminal root",
             "decision.expected.position == through", ("decision.expected.position >= through",)),
            ("the serving tier caps a hold before ordering the end",
             "if evidence.retain_for > self.policy.max_window().as_secs() {",
             ("if false {", "if evidence.retain_for >= self.policy.max_window().as_secs() {")),
        ):
            self.check_rejected_replacements("terminal-disposal", law, original, changes)

    def test_shard_tenure_grants_carry_the_current_fold_gate(self):
        for law, original, mutant in (
            ("an unavailable fence register refuses a fresh custody claim with indeterminate prior use (R84 Appendix F L2)",
             "rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,", "rtdb_typed::errors::FENCE_LINEAGE_SUPERSEDED,"),
            ("an unavailable fence register refuses a fresh custody claim with indeterminate prior use (R84 Appendix F L2)",
             "Err(registers_unavailable().with_prior_use_unknown())", "Err(registers_unavailable())"),
        ):
            self.check_rejected_replacements("shard-tenure-fences", law, original, (mutant,))
        enrollment = "fence_enrollment: state.fences.grant(),"

    def test_fence_recovery_peer_rechecks_absence_and_ledger_marks(self):
        for law, original, mutant in (
            ("the pool seals only a positively absent observed writer epoch (R84 Appendix F R1)",
             "let NamedWriter::Absent(absence) =",
             "let (NamedWriter::Absent(absence) | NamedWriter::Unknown) ="),
            ("the pool seals only a positively absent observed writer epoch (R84 Appendix F R1)",
             "if observed.writer_epoch != epoch { return Err(registers_unavailable()); }",
             ""),
            ("the pool seals only a positively absent observed writer epoch (R84 Appendix F R1)",
             "let over = self.seal_over(db, &observed.head, Permit::from(&absence))?;",
             "let over = self.seal_over(db, &observed.head, Permit::Unborn { version: observed.head.version.0 })?;"),
            ("the pool opens a recovery ledger only after checking its namespace mark (R84 Appendix F R2)",
             "if !annex.lineage_stamps.contains(&namespace.0) { return Err(registers_unavailable()); }",
             ""),
            ("only cell control can relay recovery work to a pool (R84 Appendix F R1)",
             "Request::FenceRecovery(_) | Request::PartnerRecovery(_) => Asks::Recovery,",
             "Request::FenceRecovery(_) | Request::PartnerRecovery(_) => Asks::Read,"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_named_writer_absence_needs_its_bound_exact_key(self):
        for law, original, mutant in (
            ("a named writer's advertisement key comes only from its verified writer binding (PC-D37 N1)",
             "|| !genesis.verify_kept_writer_binding(log.verifier.as_ref())", ""),
            ("a named writer's absence settles only from its own advertisement key strictly before both deadlines (PC-D37 R1)",
             "if settle_by.expired() { return NamedWriter::Unknown; }", ""),
            ("a named writer's absence settles only from its own advertisement key strictly before both deadlines (PC-D37 R1)",
             "let settle_by = deadline.capped(rtdb_cell_records::records::MEMBER_READ_WITHIN);",
             "let settle_by = DispatchBudget::within(clock, rtdb_cell_records::records::MEMBER_READ_WITHIN);"),
            ("a matching lease live at read start defeats the negative and an unsettled read is unknown (PC-D37 R1)",
             "exact_negative(advertised, read_start)", "exact_negative(advertised, rtdb_cell_records::timing::wall_millis(wall))"),
            ("an exact member miss counts only under the provider's tagged-absence guarantee",
             "None if self.store.space().certifies_tagged_absence() => Ok(SettledMember::CertifiedMiss),",
             "None => Ok(SettledMember::CertifiedMiss),"),
            ("a wake seals over another node's writer only for the exact predecessor its absence names (PC-D37 slice 3)",
             "Self::UnpublishedChild { version } => Permit::Unborn { version: *version },",
             "Self::UnpublishedChild { version } => Permit::Absent { version: *version, writer: [0; 32] },"),
            ("every takeover seal reports a contradicted fence before it answers the refusal",
             "crate::lifecycle::report_contradicted_fence(db, &decided.value, &refusal);", ""),
            ("a settled absence permits a seal over exactly the version and writer it names",
             "Self::Absent { version: absence.subject().version(), writer: absence.subject().writer() }",
             "Self::Unborn { version: absence.subject().version() }"),
            ("the wake compares the absence against the head version it located",
             "decide::wake(&place, version, permit)", "decide::wake(&place, version, Permit::Unborn { version })"),
            ("a demand wake fences another node's writer only on its settled exact absence (PC-D37 slice 3)",
             "NamedWriter::Live | NamedWriter::Unknown => WakeBasis::Ordinary,",
             "NamedWriter::Live => WakeBasis::Ordinary,\n            NamedWriter::Unknown => WakeBasis::Reevaluate,"),
            ("the awake timer fences another node's writer only on its settled exact absence and retries an unresolved one (PC-D37 slice 3)",
             "NamedWriter::Unknown => AwakeStanding::ProveFence,",
             "NamedWriter::Unknown => AwakeStanding::Act(AwakeAct::Wake(WakeBasis::Reevaluate)),"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_awake_redirects_to_a_live_writer_before_any_quorum_fence_round(self):
        live = "the awake timer asks a writer live at read start to settle its hold lease before any quorum-fence round, and a redirect ends nothing (PC-D37 live redirect)"
        for original, mutant in (
            ("NamedWriter::Live => AwakeStanding::Act(AwakeAct::Ask),",
             "NamedWriter::Live => AwakeStanding::ProveFence,"),
            ("Outcome::Redirect { .. } => Some(FireOutcome::NotYet),", "Outcome::Redirect { .. } => Some(FireOutcome::Done),"),
            ("AwakeStanding::Act(act) => Some(act),", "AwakeStanding::Act(_) => None,"),
        ):
            self.check_rejected_replacements("tenure-fences", live, original, (mutant,))

    def test_awake_recovery_acts_only_on_a_certified_quorum_fence(self):
        recovered = "the awake timer recovers a writer neither live nor settled absent only over a certified quorum fence of its own segment and retries an unknown round (PC-D37 quorum fence)"
        evidence = "the evidence for an awake recovery is the certified fence of the segment that the head names (PC-D37 quorum fence)"
        exact = "a certified awake recovery seats only the exact Hot revision it confirmed (PC-D37 quorum fence)"
        verified = "a quorum fence is certified only when its certificate verifies again where it is read, and an unknown round stays unknown (PC-D37 quorum fence)"
        for law, original, mutant in (
            (evidence, "QuorumFenced::Unknown => Ok(None),",
             "QuorumFenced::Unknown => Ok(Some(ConfirmedSegmentFence { database: db, predecessor: Handed { version: subject.version(), last_writer: subject.writer() } })),"),
            (evidence, "QuorumFenced::Certified { segment, end, chain } if segment == subject.segment() => {",
             "QuorumFenced::Certified { segment, end, chain } => {"),
            (evidence, "QuorumFenced::Certified { .. } => Err(log_error(Refusal::Corrupted)),",
             "QuorumFenced::Certified { .. } => Ok(None),"),
            (recovered, "certified_predecessor(db, &subject, fenced)?.map(AwakeAct::Recover)",
             "Some(AwakeAct::Wake(WakeBasis::Reevaluate))"),
            (exact, "async move { acts.handoff(database, predecessor).await }",
             "async move { acts.wake(database, WakeBasis::Reevaluate, SeatKind::Serving).await }"),
            (verified, "let (end, chain) = fence.verify(segment, self.verifier.now())?;",
             "let (end, chain) = (segment.genesis.predecessor_end(), [0; 32]);"),
            (verified, "QuorumFenceOutcome::Unknown { .. } => Ok(None),",
             "QuorumFenceOutcome::Unknown { .. } => Err(Refusal::Corrupted),"),
            (verified, "None => QuorumFenced::Unknown,",
             "None => QuorumFenced::Certified { segment: segment.id, end: segment.genesis.predecessor_end(), chain: [0; 32] },"),
            (verified, "if !segment.db().same_database(&self.db) || !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()) {",
             "if !segment.genesis.verify_kept_writer_binding(self.verifier.as_ref()) {"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_fence_lineage_swap_cannot_escalate_or_reinstall_after_loss(self):
        for law, original, mutant in (
            ("the public lineage swap refuses force and explicit namespace (R84 Section 3.1)",
             "reserved 4, 5;", "bool force = 4;"),
            ("a pending installation passes to the next ledger only while no lineage exists",
             "Installation::Pending { own: *held == first }", "Installation::Pending { own: true }"),
            ("first installation cannot recreate a lost lineage object (R84 Appendix F TH10)",
             "Some(InstallationState::Installed) => Installation::Installed,",
             "Some(InstallationState::Installed) => Installation::Unrecorded,"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_fence_enrollment_listing_is_bound_to_the_authenticated_namespace(self):
        derive = "FenceNamespace::of_lineage(self.heads.fence_actor(&self.principal)?, lineage)"
        for law, original, mutant in (
            ("the enrollment directory lists only the authenticated namespace (R84 Section 3.1)", derive,
             "FenceNamespace::of_lineage(rtdb_typed::fence::FenceActor::new([0; 32]), lineage)"),
            ("the enrollment directory lists only the authenticated namespace (R84 Section 3.1)",
             "self.heads.access.fence_enrollments(self.fence_namespace(lineage)?, after, limit)",
             "self.heads.access.fence_enrollments(rtdb_typed::fence::FenceNamespace([0; 32]), after, limit)"),
            ("an ordinary lineage swap acts only in the authenticated actor's named lineage (R84 Section 3.1)", derive,
             "FenceNamespace::of_lineage(rtdb_typed::fence::FenceActor::new(crate::protocol::principal::submit_principal(&self.principal)), lineage)"),
            ("an ordinary lineage swap acts only in the authenticated actor's named lineage (R84 Section 3.1)",
             "self.0.heads.access.swap_fence_lineage(self.0.fence_namespace(lineage)?, proposal, database)",
             "self.0.heads.access.swap_fence_lineage(rtdb_typed::fence::FenceNamespace([0; 32]), proposal, database)"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_fence_lineages_are_independent_per_authenticated_actor_and_name(self):
        for law, original, mutant in (
            ("home admits fence writes only in the authenticated principal's named lineage (R84 Section 3.1)",
             "let namespace = request.fence_namespace().ok_or_else(unbound_lineage)?;",
             "let namespace = FenceNamespace(*principal);"),
            ("a lineage namespace binds both the actor and the lineage name",
             "        hash.update(actor.digest());\n", ""),
            ("a lineage namespace binds both the actor and the lineage name",
             "        hash.update(name.0.as_bytes());\n", ""),
            ("a lineage name is bounded canonical bytes",
             "name.len() <= Self::MAX_BYTES", "name.len() <= usize::MAX"),
            ("a lineage name is bounded canonical bytes",
             "byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')", "byte != 0"),
            ("a native submit names a fence lineage exactly when it carries a fence write",
             "WriteLineage::Mismatch => Err(invalid_request_status(\"A submit names a fence lineage exactly when it carries a fence write\")),",
             "WriteLineage::Mismatch => Ok(None),"),
            ("a native submit names a fence lineage exactly when it carries a fence write",
             "alternative.is_some_and(|arm| writes(&arm.on_false))", "false"),
            ("a native submit names a fence lineage exactly when it carries a fence write",
             "write_lineage(fence_lineage, writes(ops),", "write_lineage(fence_lineage, false,"),
            ("a native submit names a fence lineage exactly when it carries a fence write",
             "WriteLineage::Fenced(name) => Ok(Some(name)),", "WriteLineage::Fenced(_) => Ok(None),"),
            ("a canonical request carries a fence submit's lineage name with its fence writes",
             "if !submission.submit.fence_lineage_matches_writes() {", "if false {"),
            ("an operator override names one actor's one lineage (R84 Section 3.1)",
             "Ok(FenceNamespace::of_lineage(operator_actor(request)?, &lineage_name(&request.lineage)?))",
             "Ok(FenceNamespace(operator_actor(request)?.digest()))"),
            ("an operator override names one actor's one lineage (R84 Section 3.1)",
             "exact_bytes::<32>(&request.fence_actor)", "forged_actor()"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_a_fence_read_captures_the_committed_head_and_current_incarnation(self):
        for law, original, mutant in (
            ("the fence page captures one committed home head (R84 Section 3.1)",
             "let head = self.linearizable_head().await?;\n        let cut = head.cut();",
             "let head = self.applied_head().await?;\n        let cut = head.cut();"),
            ("the fence page ignores confirmations from earlier incarnations (R84 Section 3.1)",
             "u128::from_be_bytes(incarnation.database.0), incarnation.marker.0",
             "u128::from_be_bytes(incarnation.database.0), confirmation.incarnation.marker.0"),
            ("the fence page ignores confirmations from earlier incarnations (R84 Section 3.1)",
             "fences_step::same_namespace(&confirmation.range.namespace.0, &namespace.0)",
             "true"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_tenure_fences_keep_floors_and_reset_admission_at_birth(self):
        law = "a new incarnation joins source floors and resets confirmations (R84 F1, F2)"
        for line in ('floors\n                .join(listing)\n                .map_err(|_| invalid("Fence floor listings disagree on namespace authority"))?;',
                     "floors.reset_confirmations();", "floors.clear_claim_enrollments();"):
            self.check_rejected_replacements("tenure-fences", law, line, ("",))
        self.check_rejected_replacements(
            "tenure-fences", "RC7 joins the newest durable enrollment tags (R84 Appendix F G2)",
            "joined.store_enrollment(namespace, ledger, issuer, false)?;", ("let _ = issuer;",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "each open replaces claim tags even if its enrollment is empty (R84 Appendix F T1)",
            "register.clear_claim_enrollments();", ("",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "the open and the folded tag both gate a claim (R84 Appendix F G1)",
            "tag.lineage == fence.key.lineage", ("true",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "the open and the folded tag both gate a claim (R84 Appendix F G1)",
            "enrolled: open_enrolled && ", ("enrolled: ",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "an untouched database writes no fence snapshot (R84 F4)",
            "if !fence_floors.0.is_empty() {", ("if true {",),
        )

    def test_tenure_fences_gate_both_arms_at_the_same_ordered_predecessor(self):
        for law, original, mutant in (
            ("a definite fence refusal writes only its receipt before either arm (R84 TH2)",
             "if let Err(cause) = fences() {", "if let Err(cause) = Ok(()) {"),
            ("the expected incarnation precedes the submit judge (R84 F2)",
             "fence_gate.require_incarnation(adapter.fences.expected_incarnation)",
             "fence_gate.require_incarnation(None)"),
            ("claims wait for the ordered enrollment of the current open (R84 F5)",
             "fence_gate.unready(view.meta(), &adapter.fences.claims)",
             "None"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_fence_writes_need_write_over_every_label(self):
        for law, original in (
            ("a fence write needs Write over every label before any fence is read", "!submit.admits_fence_writes(&adapter.visibility)"),
            ("a caller without the right to fence reaches no register", "!request.admits_fence_writes()"),
            ("a global and a counter settlement need every label before the submit judge", "!submit.admits_unlabelled_writes(visibility)"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, ("false",))
        self.check_rejected_replacements(
            "adapter-controls", "the permit of a fence swap reads the labels that the caller writes on the next ledger",
            "authority_step::lineage_swap(change, every_label)", ("authority_step::lineage_swap(change, true)",),
        )

    def test_retained_submit_precedes_fresh_fence_admission(self):
        self.check_rejected_replacements(
            "tenure-fences", "every retained keyed Submit reaches exact receipt comparison before fresh fence admission (F1)",
            "            Slot::Taken(stored) => {\n                return adapter_resolve::retry_adapter",
            ("            Slot::Taken(stored) if request.adapter_submit().is_some_and(|(_, submit)| submit.has_fence_writes()) => {\n                return adapter_resolve::retry_adapter",),
        )

    def test_tenure_fences_refuse_a_different_issuer_and_keep_the_stamp_floor(self):
        for law, original, mutants in (
            ("a lineage-carrying mutation must name the observed issuer exactly (R84 D1)",
             "issuer.acts_under(self.issuer)", ("Ok(())", "self.issuer.acts_under(issuer)")),
            ("a lineage-carrying mutation must name the observed issuer exactly (R84 D1)",
             "Some(Turned::Behind) => Err(FenceAuthorityRefusal::RegisterBehind),", ("Some(Turned::Behind) => Ok(()),",)),
            ("a lineage-carrying mutation must name the observed issuer exactly (R84 D1)",
             "self.admit_issuer(issuer)?;", ("let _ = issuer;",)),
            ("the issuer edition orders the store epoch before generation (R84 Appendix F)",
             "(self.store_epoch, self.generation)", ("(0, self.generation)",)),
            ("an ordered issuer is checked against its namespace stamp floor (R84 D2)",
             "authority.admit_floor(issuer)?;", ("let _ = (authority, issuer);",)),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, mutants)

    def test_tenure_fence_directory_and_swaps_use_conditional_writes(self):
        for law, original, mutant in (
            ("a database enrollment uses a create-only directory entry (R84 F5)",
             "ensure(&self.store, &key, &value).await.map_err(after_write)?;",
             "let _ = key;"),
            ("a later swap never reintroduces a sealed ledger id (R84 Appendix E)",
             "if current.sealed_ids().contains(&proposal.next.ledger) {", "if false {"),
            ("a fence write without an answer is told as unknown",
             "Exchanged::Unsettled => Err(unanswered(key)),", "Exchanged::Unsettled => Err(registers_unavailable()),"),
            ("a rebuild writes its lineage over the one that it judged and deletes none",
             "standing.as_ref().map(epoch), recovered.map(epoch)", "None, recovered.map(epoch)"),
            ("a dominant lineage swap replaces the observed tag and increments generation (R84 L1, D1)",
             "if !dominant {", "if false {"),
            ("a dominant lineage swap replaces the observed tag and increments generation (R84 L1, D1)",
             "Some(Ok(standing)) if standing == current =>", "Some(Ok(_)) =>"),
            ("a dominant lineage swap replaces the observed tag and increments generation (R84 L1, D1)",
             "generation.get().checked_add(1)", "generation.get().checked_add(0)"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_tenure_fence_noops_read_back_only_committed_states(self):
        self.check_rejected_replacements(
            "tenure-fences", "a fence-only no-op reads its values from the committed head (R84 Section 3.1)",
            "super::fences::committed_fence_noop(&edits, committed_fence_head, Version(position))?;",
            ("(view.cut, folded.states);",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "a fence-only no-op reads its values from the committed head (R84 Section 3.1)",
            "&& adapter.publication_manifest.is_none()", ("",),
        )

    def test_tenure_fence_ledger_marker_requires_the_observed_writer_and_head(self):
        law = "marking a ledger stamp compares the current writer epoch and the observed head version (R84 G3)"
        for original, mutant in (
            ("observed.writer_epoch != writer_epoch", "false"),
            (".lineage_stamps.insert(namespace)", ".lineage_stamps.contains(&namespace)"),
            ("self.open_annex(observed.head).await?;\n            if !annex", "self.open_annex(a_previous_head).await?;\n            if !annex"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_tenure_fence_home_authorization_precedes_ordered_append(self):
        law = "home enrolls before it reads the lineage and marks the ledger before returning append admission (R84 F5, F7, G3)"
        for operation in (
            "registers.enroll(&cell, namespace, ledger, database).await?;",
            "registers.current_lineage(&cell, namespace).await?;",
            "seat.log.mark_lineage_stamp(seat.epoch, namespace.0).await.map_err(rtdb_log::write_error)?;",
        ):
            self.check_rejected_replacements("tenure-fences", law, operation, ("",))

    def test_tenure_fence_approval_records_the_counter_before_the_read(self):
        law = "a fence approval records the drain counter before its register read and checks it after (R84 S1)"
        original = ("let drain_count = self.begin_fence_read(namespace)?;\n"
                    "        let current_lineage = registers.current_lineage(&cell, namespace).await?;")
        self.check_rejected_replacements(
            "tenure-fences", law, original, ("\n        ".join(reversed(original.splitlines())),),
        )
        self.check_rejected_replacements(
            "tenure-fences", law,
            "registers.current_lineage(&cell, namespace).await?;\n        self.require_fence_drain_count(namespace, drain_count)?;",
            ("registers.current_lineage(&cell, namespace).await?;",),
        )

    def test_tenure_fence_birth_and_move_keep_directory_custody(self):
        self.check_rejected_replacements(
            "tenure-fences", "a fence birth enrolls before the cold head is published (R84 F5)",
            ".enroll_birth(DatabaseId::from_uuid(db.0), folded.fence_floors()).await?;", (";",),
        )
        self.check_rejected_replacements(
            "tenure-fences", "a cross-cell move of a fence database is refused (R84 F6)",
            "if from != to && floors.ledgers().next().is_some() {", ("if false {",),
        )

    def test_tenure_fence_rebuild_waits_for_drain_and_uses_the_stamped_floor(self):
        self.check_rejected_replacements(
            "tenure-fences", "the admitted operator passes the same deadline into the rebuild", ("let permit = self.admit_fence_operator(operator, fence_operation(&identity, &request)).await?;\n"
                                                                                                 "        let budget = &DispatchBudget::within(self.dialer.monotonic(), FENCE_RECOVERY_BUDGET);\n"
                                                                                                 "        let answer = async {\n"
                                                                                                 "            let outcome = self.rebuild_fence_registers(&identity, budget).await?;"), (("let budget = &DispatchBudget::within(self.dialer.monotonic(), FENCE_RECOVERY_BUDGET);\n"
                                                                                                          "        let answer = async {\n"
                                                                                                          "            let outcome = self.rebuild_fence_registers(&identity, budget).await?;"), ("let permit = self.admit_fence_operator(operator, fence_operation(&identity, &request)).await?;\n"
                                                                                                          "        let budget = &DispatchBudget::within(self.dialer.monotonic(), FENCE_RECOVERY_BUDGET);\n"
                                                                                                          "        let answer = async {\n"
                                                                                                          "            let outcome = self.rebuild_fence_registers(&identity, &DispatchBudget::within(self.dialer.monotonic(), FENCE_RECOVERY_BUDGET)).await?;"),),
        )
        for law, original, mutant in (
            ("rebuild drains live writers and seals only absent ones before scanning (R84 Appendix F R1)",
             "FenceHomePresence::Unknown => return Err(registers_unavailable()),\n            };\n            drained.entry",
             "FenceHomePresence::Unknown => self.pools.fence_absent(home).await?,\n            };\n            drained.entry"),
            ("rebuild drains live writers and seals only absent ones before scanning (R84 Appendix F R1)",
             "self.pools.drain(home, namespace, rebuild).await?", "Lsn(0)"),
            ("each marked ledger scan reaches its drain prefix (R84 Appendix F R2)",
             "ledger.through < *through", "false"),
            ("rebuild advances the epoch of the highest complete stamp (R84 TH10)",
             "stamp.issuer() == authority.floor()", "true"),
            ("rebuild advances the epoch of the highest complete stamp (R84 TH10)",
             "issuer.store_epoch.checked_add(1)", "issuer.store_epoch.checked_add(0)"),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, (mutant,))

    def test_tenure_fence_census_is_frozen_complete_and_disposed_once(self):
        for law, original, mutants in (
            ("an ordinary enrollment rechecks the rebuild admission after writing its directory entries",
             "        if rebuild.is_none() {\n            self.require_unfrozen(namespace).await.map_err(after_write)?;\n        }\n", ("",)),
            ("a draining lineage refuses ordinary enrollment",
             "if usable(held.map(|held| held.value.mark())) { Ok(()) }", ("if true { Ok(()) }",)),
            ("the indexed census keeps every enrollment attempt of the lineage",
             "        self.complete_disposal_index().await?;\n        let wanted", ("        let wanted",)),
            ("a rebuild that has no lineage to end with is refused before it marks anything",
             "recover_lineage(namespace, &nothing_drained, &known)?.as_ref()).await?;", ("None).await.ok();",)),
            ("a rebuild that has no lineage to end with is refused before it marks anything",
             "if !self.lineages.rebuild_began(namespace, identity.rebuild).await? {", ("if false {",)),
            ("a rebuild identity binds its lineage before any rebuild effect",
             "let bound = self.census.bind(identity).await?;\n        self.rebuild_bound",
             ("let bound = CensusState::Taking;\n        self.rebuild_bound",)),
            ("the census freezes under the drain admission before the directory is restored and the lineage published",
             "let census = self.census.freeze(identity, taken.members, now_millis).await?;\n        drain.prepare_directory(self.directory).await?;",
             ("drain.prepare_directory(self.directory).await?;\n        let census = self.census.freeze(identity, taken.members, now_millis).await?;",)),
            ("the census is the union of the disposal index and the complete projection",
             "census_of(indexed.into_iter().chain(projected), &standings)",
             ("census_of(projected, &standings)", "census_of(indexed, &standings)")),
            ("a damaged head stops the lineage that may have its ledger there, and no other",
             "waits(member.mark, named.contains(&member.database))", ("false", "true")),
            ("only a head that was read and is damaged is set aside, and an unread one keeps the rebuild open",
             "Err(_) => Seen::Unread,", ("Err(_) => Seen::Empty,",)),
            ("only a head that was read and is damaged is set aside, and an unread one keeps the rebuild open",
             "Ok(CensusHead::Damaged(_)) => Seen::Damaged,", ("Ok(CensusHead::Damaged(_)) => Seen::Empty,",)),
            ("a member with a damaged head is never disposed of",
             "own, disposable(held.standing.place()), act)", ("own, true, act)",)),
            ("a rebuild identity bound to another lineage is refused",
             "            Some(held) if held.identity != *identity => Ruling::Refuse(another_lineage()),\n            Some(_) => Ruling::Keep,",
             ("            Some(_) => Ruling::Keep,",)),
            ("a frozen census never takes again and only the current take freezes",
             "Some(held) if held.take == claimed.take => {", ("Some(held) => {",)),
            ("each take writes its members under its own take number",
             "&[CENSUS, &rebuild.simple().to_string(), TAKE, &Self::take_segment(take), &database.hex()]",
             ("&[CENSUS, &rebuild.simple().to_string(), TAKE, &database.hex()]",)),
            ("a disposal keeps its first receipt and refuses another caller label",
             "held.disposal.caller_label().is_some_and(|bound| bound == caller_label);",
             ("true;",)),
            ("no member is disposed before its census freezes",
             "let CensusState::Frozen { .. } = held.state else { return Err(census_unsettled(",
             ("let (CensusState::Frozen { .. } | CensusState::Taking) = held.state else { return Err(census_unsettled(",)),
            ("an unreadable member directory refuses the census instead of omitting the member",
             "Err(_) => return Err(census_unsettled(\"A census member's directory is unreadable\")),",
             ("Err(_) => (Vec::new(), None),",)),
            ("no page of a member's directory is read below the head that named the member, nor below the page before it",
             "if read < through { return Err(census_unsettled(\"A census member's directory is older than its head\")); }", ("",)),
            ("no page of a member's directory is read below the head that named the member, nor below the page before it",
             "                through = read;\n", ("",)),
            ("the census reads every head that has not ended, wherever its route points",
             "let mut scans = stream::iter(candidates).map(|home| async move {\n            let mut found",
             ("let mut scans = stream::iter(candidates).map(|home| async move {\n            if home.pool != own { return Ok(Vec::new()); }\n            let mut found",)),
            ("a head in another pool than its route is a born member",
             "standing_of(&home.observed, home.pool, route.is_some())",
             ("standing_of(&home.observed, home.pool, route.is_some_and(|route| route.value.pool == home.pool))",)),
            ("every operator fence call is authorized for its exact lineage before any effect and re-advanced before release",
             "let answer = self.dispose_member(&census, rebuild, database, &caller_label, order.as_ref()).await;\n        self.release_fence_operator(&permit, answer.map",
             ("let answer = self.dispose_member(&census, rebuild, database, &caller_label, order.as_ref()).await;\n        Ok::<_, Anomaly>(permit).and(answer.map",)),
            ("an operator fence operation targets the named lineage and only a census read is a read",
             "OperatorFenceRequest::Rebuild { .. } | OperatorFenceRequest::Dispose { .. } => OperatorEffect::Write,\n        OperatorFenceRequest::Read { .. } => OperatorEffect::Read,",
             ("OperatorFenceRequest::Rebuild { .. } => OperatorEffect::Write,\n        OperatorFenceRequest::Read { .. } | OperatorFenceRequest::Dispose { .. } => OperatorEffect::Read,",)),
            ("a census member is frozen before a hold decision is taken and dropped only under an order over that freeze",
             "let issued = census.order_drop(rebuild, database, caller_label, order.writer_epoch.get(), now).await?;",
             ("let issued = now;",)),
            ("a census member is frozen before a hold decision is taken and dropped only under an order over that freeze",
             "match (member_work(ordered, order.is_some(), seen), order, settled) {",
             ("match (member_work(false, order.is_some(), seen), order, settled) {",)),
            ("a census disposal drops at the frozen writer epoch under a receipt key fixed by the rebuild and database",
             "key: format!(\"dispose-{}\", database.hex()) };", ("key: Uuid::new_v4().to_string() };",)),
            ("a census records already-ended after a refused Drop only from an ended head",
             "UnbornSettlement::Born { .. } => Err(census_unsettled(",
             ("UnbornSettlement::Born { .. } => Ok(MemberOutcome::AlreadyEnded(None)).or(Err(census_unsettled(",)),
            ("an unborn member settles only from its head: born drops, retired records, absent refuses",
             "Err(Refusal::NotFound) => Err(census_unsettled(", ("Err(Refusal::NotFound) => Ok(UnbornSettlement::Retired).or(Err(census_unsettled(",)),
            ("the operator listener hands each call the operator its handshake proved",
             'actor: OperatorActor::from_handshake(&certified)', ('unchecked',)),
        ):
            self.check_rejected_replacements("tenure-fences", law, original, mutants)

    def test_native_transact_keeps_prior_use_after_refusing_a_reply(self):
        self.check_rejected_replacements(
            "scoped-delivery", "native attachment refusal after an ordered receipt keeps prior use indeterminate",
            "check_attachment().map_err(WriteEnd::behind)?;", ("check_attachment().map_err(WriteEnd::answered)?;", ""),
        )

    def test_capability_root_observation_samples_one_validated_snapshot(self):
        law = "one fresh snapshot supplies both root register positions and validates the leaf root"
        for original, replacement in (
            ("versions: observed.versions(), position, root_version, fresh_until", "versions: self.roots.versions(), position, root_version, fresh_until"),
            ("let position = observed.position().transpose()", "let position = None::<Result<_>>.transpose()"),
            ("let current = observed.root_version(root);", "let current = Some(version);"),
            ("authorization::decision::root_live(root_version, version, upper.as_micros(), self.leaf.expires_at.0)",
             "authorization::decision::root_live(root_version, version, upper.as_micros(), i64::MAX)"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_private_handoff_fences_and_compares_the_same_predecessor(self):
        for law, original, replacement in (
            ("the source hands over its checked revision only after the keeper fence verifies",
             "let version = super::seat::seat_version(&seat).await?;\n            seat.writer.keep_votes().await;",
             "let version = seat.log.head().await.map_err(rtdb_log::log_error)?.version;\n            seat.writer.keep_votes().await;"),
            ("a move keeps its writer unless its fence was sent or seen",
             "is_some_and(|seat| seat.stand().fence_seen())", "is_some_and(|_| false)"),
            ("a move keeps its writer unless its fence was sent or seen",
             "if !kept { self.database.writes().withdraw_writer(); }", "self.database.writes().withdraw_writer();"),
            ("a move releases the seat only when its fence is confirmed or unknown",
             "Ok(rtdb_writer::FencedForMove::NotFenced(error)) => return Err(error),", ""),
            ("handoff requires the authenticated source writer in the same pool",
             "Asks::Handoff { by_writer: peer.key == *last_writer },",
             "Asks::Handoff { by_writer: true },"),
            ("a handed predecessor can only use the exact keeper seal",
             "log.seal_hot_at(expected).await",
             "log.seal(expected, next.clone()).await"),
            ("the keeper handoff seal compares the pinned revision without rebasing over annex edits",
             "Ok(self.seal_envelope(expected, Next::Hot { checkpoint: None, last_allowed: None }))",
             "Ok(self.seal_envelope(observed.head.version, Next::Hot { checkpoint: None, last_allowed: None }))"),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_a_seat_without_its_key_moves_only_on_a_proof(self):
        for law, original, replacement in (
            ("a database moves for want of a key only on the proof of the node it goes to",
             "(KeyAct::Move, Ok(proof)) => {", "(_, Ok(proof)) => {"),
            ("a database moves for want of a key only on the proof of the node it goes to",
             "let unread_us = match self.own_keys_work(db_id, seat, budget).await {\n            Ok(()) => None,",
             "let unread_us = match self.own_keys_work(db_id, seat, budget).await {\n            Ok(()) => Some(since(failing_since)),"),
            ("a database moves for want of a key only on the proof of the node it goes to",
             "MoveFenceTarget::UnreadTenure { writer_epoch, segment }", "MoveFenceTarget::AnyHeld"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "(KeyAct::Move, Ok(proof)) => self.hand_over_proved", "(_, Ok(proof)) => self.hand_over_proved"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "let unread_us = self.own_keys_work(db_id, seat, budget).await.err().map(|_| since_began());",
             "let unread_us = Some(since_began());"),
            ("a node that leaves moves a database without its key only on a proof between two failed tests of its own",
             "        if self.own_keys_work(db_id, seat, budget).await.is_ok() { return Ok(false); }\n", ""),
            ("a node tests its own keys as it asks its successor to",
             "OWN_KEYS_WITHIN, log.probe_keys(seat.segment));",
             "OWN_KEYS_WITHIN, async { log.head().await.map(drop).map_err(rtdb_log::log_error) });"),
            ("a key proof repeats the whole question that this node drew",
             "Answer::KeysProved(answered) if answered == question =>", "Answer::KeysProved(_) =>"),
            ("a node proves its keys only to the writer of the head that the question names",
             "Head::Hot { writer, .. } if *writer == asker);", "Head::Hot { .. });"),
            ("a node proves its keys only to the writer of the head that the question names",
             "self.log().database(asked.db.0).probe_keys(segment).await", "Ok(())"),
        ):
            self.check_rejected_replacements("membership", law, original, (replacement,))

    def test_prewarm_uses_the_observed_lag_and_configured_limit(self):
        law = "prewarm readiness compares the live head with the applied position at the configured batch limit"
        for original, replacement in (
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

    def test_declared_loss_waits_before_taking_either_turn_and_reuses_the_deadline(self):
        for law, original, replacement in (
            ("a declared loss derives its quiet window from the keepers' required limits and this host's clock rate",
             "QuietWindow::from_limits(self.own.limits, self.own.policy_floor().max_rate_ppm)", "Ok(QuietWindow::from_millis(0))"),
            ("a loss waits out its quiet window on the monotonic clock",
             "self.monotonic.sleep(quiet.duration()).await;", ""),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "self.heads.await_quiet(db).await?;", ""),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "succeeds_at: Some(over),", "succeeds_at: None,"),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "ordering: origin.ordering, custody: origin.custody,", "ordering: origin.ordering,"),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "birth_access: Some(self.inherited_tenant_access(db).await?),", "birth_access: None,"),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "audience_seed: Some(seed),", "audience_seed: None,"),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "self.execute_birth(successor, BirthPlan::LossSuccessor", "self.execute_birth(db, BirthPlan::LossSuccessor"),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "stated: stated.clone(), born: born.clone(),", "stated: stated.clone(), born: other.clone(),"),
            ("a declared loss checks confirmed operator evidence before sealing",
             "decide::check_loss_evidence(evidence)?;", ""),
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
             "match (told_end(end, kept, loss_read, name), loss, bound) {",
             "match (told_end(end, kept || name == NameRead::Freed, loss_read, name), loss, bound) {"),
            ("a head tells of a drop only where its End is one",
             "EndCause::Split { .. } => EndKind::Split,", "EndCause::Split { .. } => EndKind::Terminal { named: false },"),
            ("what is recorded of an end has the kind that the head states",
             "EndRead::Ended => Some(DatabaseEnd::Ended),", "EndRead::Ended => Some(DatabaseEnd::Dropped),"),
            ("a sealed read of a lost database tells of the loss",
             "return Err(SealedChangesError::Gone(gone));", "return Err(SealedChangesError::Gone(NameGone::Dropped));"),
            ("a sealed read of a database that ended elsewhere tells what its head says",
             "head_evidence::ended(&self.registers.control_records(), &self.cell, db, &head.value).await?\n                        }",
             "NameGone::Dropped\n                        }"),
            ("the timer of an accepted loss successor finishes that loss",
             "if ended == UnboundEnd::Settled { self.finish_loss_into(db).await?; }", ""),
            ("the timer of an accepted loss successor finishes that loss",
             "Err(unread) if unread.code == rtdb_cell_records::errors::TERMINAL_EVIDENCE_DAMAGED =>", "Err(_) =>"),
            ("a loss whose record is damaged passes the name that the birth record states to the successor that the head names",
             "self.finish_standing_seal(lost, version, end_position, &after, records).await?;", ""),
            ("whether a loss can still land is judged from the lost head and the recorded version",
             "head.version.0, seals_at)", "head.version.0, Some(0))"),
            ("a declared loss checks confirmed operator evidence before sealing",
             "self.admit_loss(db, version, successor, &order.evidence).await?;", "self.observe(db).await?;"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_a_log_tier_refuses_a_writer_silence_other_than_the_keepers_non_zero_q(self):
        law = "a log tier takes only the keepers' non-zero q as its writer silence"
        for original, replacement in (
            # Drop the equality: a writer silence other than the keepers' q is accepted.
            ("if config.quiet != Duration::from_millis(quiet_ms) || quiet_ms == 0 {", "if quiet_ms == 0 {"),
            # Drop the non-zero check: a zero q (and so a zero writer silence) is accepted.
            ("if config.quiet != Duration::from_millis(quiet_ms) || quiet_ms == 0 {",
             "if config.quiet != Duration::from_millis(quiet_ms) {"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_due_coordinates_come_from_the_read_source(self):
        pending = "pending dues retain the Home ordinal and the captured lineage"
        for law, original, mutants in (
            (pending, "let lineage = head.state().meta.lineage_id().0;", ("let lineage = *database.as_bytes();",)),
            (pending, "row.slot.armed.event_id), writer_epoch, owner: HOME_OWNER, row,", ("row.slot.armed.event_id), writer_epoch, owner: 1, row,",)),
            ("the shared due event encoder emits the owner and lineage",
             "owner: Some(owner), lineage_id: Some(Bytes::copy_from_slice(&lineage))",
             ("owner: Some(0), lineage_id: Some(Bytes::copy_from_slice(&lineage))",
              "owner: Some(owner), lineage_id: None")),
            ("fired discovery returns the owner of the verified slot (R82)",
             "db: due.db, id: due.timer.id, writer_epoch, owner: HOME_OWNER, row,", ("db: due.db, id: due.timer.id, writer_epoch, owner: 0, row,",)),
        ):
            self.check_rejected_replacements("due-coordinates", law, original, mutants)

    def test_family_subjects(self):
        shell = "family-subjects"
        for law, original, mutants in (
            ('FS1 serves hits only to clients that require the hit reply',
             'require_hit_support(&metadata)?;', ('',)),
            ('MR checks the returned hits and echoed member before selecting a peer page',
             "let delivery = self.member_delivery(&session, response.metadata(), &anchor)?;", ("let delivery = unchecked();",)),
            ('MR checks the returned hits and echoed member before selecting a peer page',
             'let reply = response.into_inner();\n                selection.check_member_reply(&reply, member, ceiling, rows_scanned, position.as_ref())?;',
             ('let reply = response.into_inner();',)),
            ('MR rejects a label or place outside the delegated selection',
             'hit.label == hit.place,', ('true,',)),
            ('MR rejects a label or place outside the delegated selection',
             'self.routes.admits_place(&hit.place), BoundUnit::from_bytes(&hit.unit),',
             ('true, BoundUnit::from_bytes(&hit.unit),', 'self.routes.admits_place(&hit.place), Some(()),')),
            ('MR distinguishes an absent continuation from a repeated or unreadable one',
             'position == Some(next), member_position(next.clone()).is_ok(),',
             ('false, member_position(next.clone()).is_ok(),', 'position == Some(next), true,')),
            ('MR dispatch binds the requested work and peer hop to the selected member',
             'work(request.ceiling, rows_scanned, position.is_some(), selection.grant.rows())',
             ('work(request.ceiling, rows_scanned, false, u32::MAX)',)),
            ('MR dispatch binds the requested work and peer hop to the selected member',
             'if !reads_at(seat(&target), routed) {', ('if false {',)),
            ('MR dispatch binds the requested work and peer hop to the selected member',
             'if !step::member_served(&database.database_id(), &member.0) {', ('if false {',)),
            ('MR projects the hit from the admitted row and the logical member cut',
             'SubjectPart::from_candidates(page, place, DatabaseId(cut.basis.database_id()), cut.system_time, custody_edep)',
             ('SubjectPart::from_candidates(page, place, DatabaseId(owner.cut().basis.database_id()), cut.system_time, custody_edep)',)),
            ("FS1 embedded projects the admitted member's masked binding row",
             'SubjectPart::from_candidates(page, place, member, cut.system_time, cover)',
             ('SubjectPart::from_candidates(page, place, DatabaseId([0; 16]), cut.system_time, cover)',)),
            ("FS1 embedded projects the admitted member's masked binding row",
             'erasure_fingerprint(&erased), self.state.incarnation, after, rows,',
             ('[0; 32], self.state.incarnation, after, rows,',)),
            ("FS1 embedded projects the admitted member's masked binding row",
             'self.require_member_routes(&names, held, routes, scope)?;',
             ('',)),
            ("FS1 embedded projects the admitted member's masked binding row",
             'memory_step::scan_mask(epoch, family.erase_epoch())',
             ('memory_step::scan_mask(epoch, epoch)',)),
            ("FS1 checks route authority in the current and held states",
             'for state in [self.state.as_ref(), held]',
             ('for state in [held]', 'for state in [self.state.as_ref()]')),
            ("FS1 checks route authority in the current and held states",
             'name == &routes.table, table.is_some(),',
             ('true, table.is_some(),',)),
            ('FS1 captures every fixed member and propagates its refusal',
             'member_step::visit(cursor.members.len(), cursor.intaken, cursor.current, visits, rows)',
             ('member_step::visit(cursor.members.len(), cursor.intaken, cursor.current, 1, rows)',
              'member_step::visit(cursor.members.len(), cursor.members.len(), cursor.current, visits, rows)')),
            ('FS1 captures every fixed member and propagates its refusal',
             'Visit::Intake { slot, next, left } => {\n                            visits = left;',
             ('Visit::Intake { slot, next, left } => {',)),
            ('FS1 captures every fixed member and propagates its refusal',
             'let page = run_member(*member, None, 0, None).await?;',
             ('let Ok(page) = run_member(*member, None, 0, None).await else { continue; };',)),
            ('FS1 resumption reads the cursor member at its original ceiling',
             'rows = rows_left(rows, page.reply.rows_scanned).ok_or_else(incomplete)?;',
             ('rows = rows_left(rows, 0).ok_or_else(incomplete)?;',)),
            ('FS1 resumption reads the cursor member at its original ceiling',
             'let page = run_member(member, Some(ceiling), rows, position.clone()).await?;',
             ('let page = run_member(member, None, rows, position.clone()).await?;',)),
            ('FS1 keeps a continuation when either budget is exhausted',
             'completes(cursor.current == cursor.members.len(), visits, rows)',
             ('completes(cursor.current == cursor.members.len(), 1, 1)', 'completes(true, visits, rows)')),
            ('FS1 keeps a continuation when either budget is exhausted',
             'cursor.advance(page.reply.next.clone())?;', ('cursor.advance(None)?;',)),
            ('MR reads dormant members without a writer',
             '&database,\n'
             '                        MemberRead::Dormant,\n'
             '                        &authority,\n'
             '                        selection,',
             ('&database, MemberRead::Writer, &authority, selection,',)),
            ('MR derives the reader scope from the verified member authority',
             'self.authority.capability().reader_scope()',
             ('ScopeFilter::Unrestricted',)),
            ('MR rechecks the delegated grant and member audience at owner admission',
             'delegation.require_live(now.as_micros(), self.skew_ceil_micros)?;',
             ('',)),
            ('MR checks the member audience before reading',
             'if !audience {\n'
             '            return Err(ProtectedRowUnreadable.into());\n'
             '        }',
             ('if false { return Err(ProtectedRowUnreadable.into()); }',)),
            ('MR refuses a member moved across pools',
             'if head.pool != log.db.pool {',
             ('if false {',)),
            ('MR verifies the pool scope in the signed statement',
             'statement.pool == pool',
             ('true',)),
            ('MR verifies the canonical request digest',
             'delegation.request_digest.as_ref() == request_digest.as_slice()',
             ('true',)),
            ('MR verifies the canonical request digest',
             'delegation.member.as_ref() == member.as_slice()',
             ('true',)),
            ('MR allows the skew ceiling at expiry',
             'super::pool_step::live(now, self.not_after, skew_ceil_micros)',
             ('super::pool_step::live(now, self.not_after, 0)',)),
            ('FS1 resumes inside the current place or selects the first remaining exact or family place',
             'memory_step::subject_resume(start, index, position.after)',
             ('position.after',)),
            ('FS1 resumes inside the current place or selects the first remaining exact or family place',
             'Some(at) if !at.suffix.is_empty() => (Some(at.place.clone()), Some(at)),',
             ('Some(at) if !at.suffix.is_empty() => (Some(at.place.clone()), None),',)),
            ('FS1 resumes inside the current place or selects the first remaining exact or family place',
             'next.as_ref().is_none_or(|previous| place < previous)',
             ('next.as_ref().is_none_or(|previous| place > previous)',)),
            ('Each binding hit uses the admitted member and time and retains the candidate position',
             'SubjectHit::from_row(member, row, time)',
             ('SubjectHit::from_row(member, row, Timestamp(0))',)),
            ('Each binding hit uses the admitted member and time and retains the candidate position',
             'page.next.or_else(|| Some(SubjectCandidatePosition { suffix: Vec::new(), place }))',
             ('page.next', 'Some(SubjectCandidatePosition { suffix: Vec::new(), place })')),
            ('A binding continuation wins over advancing to the attachment relation',
             'Some(after) => Some(MemberSubjectPosition { table, part, after: Some(after) })',
             ('Some(after) => None',)),
            ('Named and family routes both start strictly after the completed place',
             'place.as_slice() > after', ('place.as_slice() >= after',)),
            ('Named and family routes both start strictly after the completed place',
             'successor(&ordered_place(after))', ('ordered_place(after)',)),
            ('The subject scan resumes its strict bounded ordered plan at the last candidate',
             'plan.after_candidate(after.suffix, after.place);', ('',)),
            ('The subject scan resumes its strict bounded ordered plan at the last candidate',
             'read_step::bounded_subject_work(limit.get(), SECTION_PAGE_WORK), examined: 0, strict: true',
             ('read_step::bounded_subject_work(limit.get(), SECTION_PAGE_WORK), examined: 0, strict: false',)),
            ('An ordered candidate cursor excludes the completed row in its place',
             'OrderedCursor { suffix, place: Some(place), within_row: false }',
             ('OrderedCursor { suffix, place: Some(place), within_row: true }',)),
            ('The ordered range includes equal place ties only within an unfinished row',
             'clip(range, position_key(prefix, cursor.0), !reverse, ties)',
             ('clip(range, position_key(prefix, cursor.0), !reverse, true)',)),
            ('MR clips ordered section entries to the certified cell window',
             'sections.retaining(|entry| window.contains(Cell::At(Iid(entry.version.iid).cell())))',
             ('sections',)),
            ('The retirement authority requires readiness and both declared producers',
             'if !producers.contains("typed.family-subject-scan") || !producers.contains("typed.unit-binding-adoption")',
             ('if !producers.contains("typed.unit-binding-adoption")', 'if !producers.contains("typed.family-subject-scan")', 'if false')),
            ('The domain collector setter requires checked retirement authority',
             'pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>) -> Self {',
             ('pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::Windows>) -> Self {',)),
            ('The erasure storage setter requires checked retirement authority',
             'pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>) -> Self {',
             ('pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::Windows>) -> Self {',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_erase_retirement_refused_until_safe(self):
        shell = "erase-retirement-refused-until-safe"
        law = "retirement authority refuses unless both producers are declared"
        original = 'if !producers.contains("typed.family-subject-scan") || !producers.contains("typed.unit-binding-adoption") {'
        self.check_rejected_replacements(shell, law, original, (
            'if !producers.contains("typed.family-subject-scan") {',
            'if !producers.contains("typed.unit-binding-adoption") {',
            'if false {',
        ))

    def test_single_log_owner_archive_mutants(self):
        for shell, law, original, mutant in (
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "head_access_step::archive_owner(owner, HOME_OWNER).then", "head_access_step::archive_owner(owner, owner).then"),
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "if !head_access_step::archive_owner(owner, HOME_OWNER) {", "if false {"),
            ("owner-archive-passive", "only Home discloses the certified database and opens the retained head",
             "owner_certificate_required(Version(cut.version))", "owner_certificate_required(Version(0))"),
            ("owner-archive-passive", "a counter is admitted only for the checked Home database and ordinal",
             "owner_certificate_required(self.home.cut().basis.version())", "owner_certificate_required(Version(0))"),
            ("owner-archive-passive", "a counter is admitted only for the checked Home database and ordinal",
             "database.as_u128(), self.archive.log().database().as_u128()", "database.as_u128(), database.as_u128()"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "installed_owner_head(matches!(head.value, Head::Hot { .. }), head.version.0)", "installed_owner_head(true, head.version.0)"),
            ("owner-archive-passive", "the live owner names the checked log and the installed revision of that very observation",
             "rtdb_log::checked_head(log, &head.value)?;", ""),
            ("owner-archive-passive", "S3-R9 a single-log archive certifies through the base Home stream",
             "version: version.0, frame: Box::new(frame), witness", "version: through.0, frame: Box::new(frame), witness"),
            ("owner-archive-passive", "S3-R9 a single-log archive certifies through the base Home stream",
             "self.archive.certify(self.home.state(), self.applied, after, through, selection, hint, partial).await?;",
             "self.archive.certify(self.home.state(), self.applied, after, through, selection, hint, false).await?;"),
            ("owner-archive-passive", "SHARD-v2 §9 a single-log page cursor reads the recorded Home time",
             "rtdb_fold_persisted::persisted::surviving_data_time(self.home.state(), &self.opener.buffers(), through).await",
             "Ok(Some(self.home.cut().system_time))"),
            ("owner-archive-passive", "SHARD-v2 §9 the archive verifies the opening under the checked Home log keeper verifier",
             "&mut client, Some(self.log.verifier.as_ref()),", "&mut client, None,"),
            ("owner-archive-passive", "SHARD-v2 §9 the archive verifies the opening under the checked Home log keeper verifier",
             "home.check_not_undone(version.0)?;", ""),
            ("owner-archive-passive", "SHARD-v2 §9 only an Exact authenticated aligned continuing frame supplies Home evidence",
             "let version = AlignedFacts.home_version(&opened)?;",
             "let Ok(version) = AlignedFacts.home_version(&opened) else { return Ok(None); };"),
            ("owner-archive-passive", "S3-R9 routed logs inherit the verifier of the bound log client",
             "log.shared_evidence_verifier(), limits, scope, claims,", "unbound_verifier(), limits, scope, claims,"),
            ("owner-archive-passive", "S3-R9 both the configured and requested pool logs clone the same domain keeper verifier",
             "PoolLog::for_node(\n            &self.tier, self.limits, Scope { cell: self.cell_id.clone(), pool }, self.claims.clone()",
             "PoolLog::for_node(\n            &other_tier, self.limits, Scope { cell: self.cell_id.clone(), pool }, self.claims.clone()"),
            ("owner-page-time-three-valued", "R79 the Home evidence floor comes from the logical collection receipt",
             "Ok((Version(retained.collected_before), end))", "Ok((Version(end.0), end))"),
            ("owner-page-time-three-valued", "R79 the aligned Exact search starts at the logical collection floor",
             "let from = cut.max(floor);", "let from = cut;"),
            ("owner-page-time-three-valued", "R79 the aligned timed search honors the logical collection floor",
             "home_step::picks(record, floor.0,", "home_step::picks(record, 0,"),
            ("sealed-changes", "SHARD-v2 §9 a retained owner page is certified through the checked archive before its wire proof is emitted",
             "let certificate = archive.certify(after, target, &selection, owner.hint, false).await.map_err(archive_refusal)?;",
             "let certificate = unverified_page();"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_owner_archive_uses_only_sealed_sources_and_a_certified_cell_window(self):
        for shell, law, original, mutants in (
            ("owner-archive-passive", "OP2 a placed archive opens only the retained terminal or passive confirmed head",
             "(views.open_cut_view(db_id, HeadSelector::Observed(observed.clone())).await?, floor)",
             ("(views.open_cut_view(db_id, HeadSelector::Latest).await?, floor)",)),
            ("owner-archive-passive", "OP2 clipped erase markers require a signed routing cell",
             "|| cells.is_some_and(|cells| !cells.contains(row.cell))", ("|| false",)),
            ("owner-archive-passive", "OP2 the archive rechecks custody and lineage before emitting a page",
             "let response = archive.clear_family(report, SealedChangeResponse::Rows(response)).await.map_err(|error| refusal(&error))?;", ("",)),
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
        for shell in ("answer-guard", "view-cache"):
            self.check_rejected_replacements(
                shell, "Hosted custody returns the authenticated whole answer and refuses a placed manifest",
                "        if !RecordedAnswer::is_recorded_body(&body) {\n"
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

    def test_idle_owner_time_floor_mutants(self):
        self.check_rejected_replacements("owner-idle-time-floor", "R96 a unary owner page uses the passive opening",
            "let (port, _) = Self::open_archive(heads, OwnerFeedOpen {",
            ("let port = Self::open(heads, OwnerFeedOpen {",))

    def test_policy_codes_mutants(self):
        """One access-policy input reaches Control and every node; drift and a missing stable actor keep their own identities."""
        for law, original, mutant in (
            ("a drifted configured policy is refused with its own definite identity, never unavailable grant roots",
             "Some(_) => Err(Anomaly::from_code(crate::errors::CONFIGURATION_DRIFT,",
             "Some(_) => Err(Anomaly::from_code(crate::errors::GRANT_ROOTS,"),
            ("configuration drift is a definite forbidden leaf",
             "Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift),",
             "Kind::Unavailable(UnavailableKind::Unavailable),"),
            ("the stable-actor refusal is its own forbidden leaf",
             "Kind::Forbidden(ForbiddenKind::NoStableActor),",
             "Kind::Forbidden(ForbiddenKind::PermissionDenied),"),
            ("each refusal leaf's code name is its native code",
             'Self::Forbidden(ForbiddenKind::NoStableActor) => "rtdb.auth/no-stable-actor",',
             'Self::Forbidden(ForbiddenKind::NoStableActor) => "rtdb.error/forbidden-no-stable-actor",'),
            ("the encoder carries each refusal leaf as its own error kind",
             "ForbiddenKind::ConfigurationDrift => 189,",
             "ForbiddenKind::ConfigurationDrift => 18,"),
            ("the decoder restores each refusal leaf from its error kind",
             "188 => Row::Plain(Kind::Forbidden(ForbiddenKind::NoStableActor)),",
             "188 => Row::Plain(Kind::Forbidden(ForbiddenKind::PermissionDenied)),"),
            ("each refusal leaf maps to its own Data refusal arm",
             "Kind::Forbidden(ForbiddenKind::NoStableActor) => Reason::NoStableActor(Empty {}),",
             "Kind::Forbidden(ForbiddenKind::NoStableActor) => Reason::Unauthorized(Default::default()),"),
            ("Control records the cell's one configured access policy",
             "configuredAccess: ${indent(6, local.configured_access)}",
             "configuredAccess: ${indent(6, var.configured_access)}"),
            ("the pool contract carries the same configured access policy",
             "    configured_access         = local.configured_access\n",
             "    configured_access         = \"!UserList {users: {}, rules: [], grants: {}}\"\n"),
            ("every pool node takes its authn from the pool contract's configured access policy",
             'RTDB_AUTHN     = "authn: ${indent(2, var.cell.configured_access)}"',
             'RTDB_AUTHN     = "authn: !UserList {users: {}, rules: [], grants: {}}"'),
            ("the launcher appends the node's authn after any engine settings",
             """printf '%s\\n' "$RTDB_AUTHN" | sed 's/^/      /'""",
             """true"""),
        ):
            self.check_rejected_replacements("policy-codes", law, original, (mutant,))

    def test_fence_actor_mutants(self):
        """Fence lineages belong to the authenticated stable actor, never to a grant-scoped receipt principal."""
        for law, original, mutant in (
            ("the fence actor is the fence-purpose digest of the proved stable selector in the realm",
             "Ok(rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::FenceActor, &actor))",
             "Ok(rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::ReceiptOwner, &actor))"),
            ("a principal's fence actor is the shared digest of its own stable actor",
             "fence_actor_digest(self.stable_actor(realm))",
             "Ok(self.receipt_namespace().into_bytes())"),
            ("capability provenance and fence lineages share one stable-actor derivation",
             "        self.stable_actor(self.capability()?.cell())\n",
             "        rtdb_domain::tenant::TenantSelector::from_member(self.capability()?.cell(), self.tenant_member()?)\n"),
            ("capability provenance and fence lineages share one stable-actor derivation",
             "rtdb_domain::tenant::TenantSelector::from_member(realm, self.tenant_member()?)",
             "rtdb_domain::tenant::TenantSelector::from_member(realm, self.tenant_member()?).filter(|_| self.is_keyed_only())"),
            ("the fence actor digest has its own domain",
             'Purpose::FenceActor => FENCE_ACTOR,', 'Purpose::FenceActor => RECEIPT_OWNER,'),
            ("node heads derive the fence actor from the principal in the node's own cell",
             "principal.fence_actor(&realm).map(rtdb_typed::fence::FenceActor::new)",
             "Ok(rtdb_typed::fence::FenceActor::new(principal.receipt_namespace().into_bytes()))"),
            ("every bound lineage swap and enrollment listing keys its lineage by the stable fence actor",
             "FenceNamespace::of_lineage(self.heads.fence_actor(&self.principal)?, lineage)",
             "FenceNamespace::of_lineage(rtdb_typed::fence::FenceActor::new(crate::protocol::principal::submit_principal(&self.principal)), lineage)"),
            ("a submit session takes its fence actor from the node's heads, never from the request",
             "DataRoutes::Pool(pool) => pool.heads.fence_actor(admitted.principal()).ok(),",
             "DataRoutes::Pool(_) => None,"),
            ("each submit of the session carries the session's authenticated fence actor",
             "call.submit(writer, order, decided, fence_actor)",
             "call.submit(writer, order, decided, None)"),
            ("a fence-writing submit without a stable actor is refused before ordering",
             "authority_step::submit_actor(submit.needs_actor(), fence_actor)",
             "authority_step::submit_actor(false, fence_actor)"),
            ("a fence-writing submit without a stable actor is refused before ordering",
             ".map_err(|_| Reason::NoStableActor(proto::Empty {}))?;",
             ".map_err(|_| Reason::Unauthorized(Default::default()))?;"),
            ("the ordered submit binds the authenticated fence actor to its request",
             "\n            .with_fence_actor(options.fence_actor.take())", ""),
            ("fence authorization reads the bound actor's lineage",
             "request.fence_namespace().ok_or_else(unbound_lineage)?",
             "submit.fence_namespace(rtdb_typed::fence::FenceActor::new(*principal)).ok_or_else(unbound_lineage)?"),
            ("a request's fence lineage is its bound actor's lineage of the submitted name",
             "adapter.submit.fence_namespace(adapter.fence_actor?)",
             "adapter.submit.fence_namespace(rtdb_typed::fence::FenceActor::new(adapter.principal))"),
            ("a named lineage never orders without its authenticated actor",
             'Some((None, _)) => return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A fence lineage and an owner counter need their authenticated actor")),',
             "Some((None, _)) => payload,"),
            ("a decoded request restores the actor that travelled beside its lineage name",
             "submission.fence_actor = actor;", "submission.fence_actor = None;"),
            ("the canonical request carries the whole actor beside the lineage name",
             "[FENCE_LINEAGE_CANONICAL, &actor.digest(), &[name.len() as u8], name, &payload].concat()",
             "[FENCE_LINEAGE_CANONICAL, &[name.len() as u8], name, &payload].concat()"),
            ("the ordered judgment edits the bound actor's lineage",
             "match request.fence_namespace() {",
             "match submit.fence_namespace(rtdb_typed::fence::FenceActor::new(*principal)) {"),
            ("replay compares recorded fence edits with the bound actor's lineage",
             "let namespace = adapter.fence_namespace();",
             "let namespace = submit.fence_namespace(rtdb_typed::fence::FenceActor::new(*principal));"),
        ):
            with self.subTest(law=law):
                self.check_rejected_replacements("fence-actor", law, original, (mutant,))
        for original, mutant in (
            ("self.heads.fence_actor(&self.principal)?",
             "rtdb_typed::fence::FenceActor::new(crate::protocol::principal::submit_principal(&self.principal))"),
            ("request.fence_namespace().ok_or_else(unbound_lineage)?", "submit.fence_namespace(*principal).ok_or_else(unbound_lineage)?"),
            ("Ok(FenceNamespace::of_lineage(operator_actor(request)?, &lineage_name(&request.lineage)?))",
             "Ok(FenceNamespace::of_lineage(FenceActor::new(principal.receipt_namespace().into_bytes()), &lineage_name(&request.lineage)?))"),
        ):
            with self.subTest(forbidden=mutant):
                self.check_forbidden_replacements(
                    "fence-actor", "no fence lineage is keyed by a receipt principal or grant-scoped namespace", original, (mutant,))
        self.check_forbidden_replacements(
            "fence-actor", "only the shared derivation computes a fence actor digest",
            "principal.fence_actor(&realm).map(rtdb_typed::fence::FenceActor::new)",
            ("principal.stable_actor(&realm).map(|actor| rtdb_typed::fence::FenceActor::new("
             "rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::FenceActor, &actor))).ok_or_else(no_actor)",))

    def test_fence_actor_read_mutants(self):
        """The fence actor reads report the shared derivation's digest and never take one from a request."""
        for law, original, mutant in (
            ("an operator-named actor is a valid member of the operator's own realm",
             "rtdb_domain::tenant::TenantSelector::from_member(realm, selector.member_in(realm)?)",
             "Some(selector.clone())"),
            ("a bound principal's reported fence actor is the node's derivation for that principal",
             "    pub fn fence_actor(&self) -> Result<rtdb_typed::fence::FenceActor> {\n        self.heads.fence_actor(&self.principal)\n",
             "    pub fn fence_actor(&self) -> Result<rtdb_typed::fence::FenceActor> {\n        Ok(rtdb_typed::fence::FenceActor::new([0; 32]))\n"),
            ("the operator fence actor read resolves a named identity in the control plane's own cell through the shared derivation",
             "rtdb_auth::fence_actor_digest(rtdb_auth::named_stable_actor(realm, &selector))",
             "rtdb_auth::fence_actor_digest(Some(selector))"),
            ("the operator fence actor read resolves a named identity in the control plane's own cell through the shared derivation",
             "CellName::try_from(self.cell().to_owned())",
             "CellName::try_from(\"cell\".to_owned())"),
            ("swap and enrollment replies report the authenticated actor that keys their lineage",
             "fences::reply(actor, namespace, swap)",
             "fences::reply(FenceActor::new(namespace.0), namespace, swap)"),
            ("swap and enrollment replies report the authenticated actor that keys their lineage",
             "Ok(UnaryAnswer::cleared(Cleared::unerasable(enrollment_page(entries, limit, actor), NoErasable::FenceEnrollments), release))",
             "Ok(UnaryAnswer::cleared(Cleared::unerasable(enrollment_page(entries, limit, FenceActor::new([0; 32])), NoErasable::FenceEnrollments), release))"),
            ("the enrollment cursor resumes at the last returned ledger and database",
             "ledger: DatabaseId(ledger), database: DatabaseId(database)",
             "ledger: DatabaseId(database), database: DatabaseId(ledger)"),
            ("the enrollment cursor resumes at the last returned ledger and database",
             "fences_step::enrollment_key(&last.enrollment.ledger.0, &last.enrollment.database.0)",
             "fences_step::enrollment_key(&last.enrollment.database.0, &last.enrollment.ledger.0)"),
            ("the caller's fence actor read reports its own authenticated actor",
             "let actor = self.heads(&admitted, None)?.fence_actor()",
             "let actor = rtdb_auth::fence_actor_digest(None).map(FenceActor::new)"),
            ("the caller's fence actor read names nothing",
             "message ReadFenceActorRequest {}",
             "message ReadFenceActorRequest {\n  bytes fence_actor = 1;\n}"),
        ):
            with self.subTest(law=law, mutant=mutant):
                self.check_rejected_replacements("fence-actor", law, original, (mutant,))
        self.check_forbidden_replacements(
            "fence-actor", "the data listener never builds a fence actor from request bytes",
            "let actor = heads.fence_actor().map_err(|error| before(pre(error)))?;",
            ("let actor = FenceActor::new(body.lineage.as_bytes().try_into().unwrap_or_default());",))
