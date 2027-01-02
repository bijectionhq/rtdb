"""Mutation controls for the history shells (spec/history.allium): folds, persisted state and formats."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import REPOSITORY, RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class HistoryShellTests(ShellCase):
    def test_publication_bounds_keep_their_own_fields(self):
        for law, original, mutant in (
            ("the record returns the receipt floor from its own publication",
             "fields::bounds(&self.wire).retry_floor", "None"),
            ("the record returns the drop bound from its own publication",
             "fields::bounds(&self.wire).dropped_below", "None"),
            ("the record keeps the pruning horizon distinct from the rewrite horizon",
             "fields::bounds(&self.wire).pruning_horizon", "fields::bounds(&self.wire).horizon"),
        ):
            self.check_rejected_replacements("fold-subfolds", law, original, (mutant,))

    def test_counter_tenure_cannot_borrow_a_default_owner_or_epoch(self):
        for before, after in (
            ("tenure.database.0, tenure.owner, tenure.epoch", "tenure.database.0, 0, tenure.epoch"),
            ("wire.database, wire.owner, wire.epoch", "wire.database, wire.owner, 1"),
            ("SNAPSHOT.required(owner,", "SNAPSHOT.required(owner.or(Some(0)),"),
        ):
            self.check_rejected_replacements(
                "fold-subfolds", "counter tenures bind their database owner and epoch on both paths", before, (after,),
            )

    def test_owner_counter_settlement_has_no_default_decision(self):
        for before, after in (
            ("Wire::Retire(mark) => Action::Retire(mark)", "Wire::Retire(_) => Action::Retire(true)"),
            ("attempt: retry.attempt", "attempt: 1"),
            ("if !settlement.valid()", "if false"),
        ):
            self.check_rejected_replacements(
                "fold-subfolds", "the settlement must pass action decoding and typed validation", before, (after,),
            )
        for before, after in (
            ("Some(settlement.serving_owner)", "Some(settlement.address.tenure.owner)"),
            ("revision: settlement.revision.0", "revision: 0"),
            ("=> Wire::Park(cause)", "=> Wire::Park(String::new())"),
        ):
            self.check_rejected_replacements(
                "fold-subfolds", "the stored settlement names its exact owner revision and action", before, (after,),
            )

    def test_new_roots_cannot_publish_an_unreadable_page(self):
        for before, after in (
            ("if matches!(writing, Writing::New) { require_whole_reads", "if matches!(writing, Writing::Again) { require_whole_reads"),
            ("require_whole_reads(pages.iter().map", "require_whole_reads(pages.iter().skip(1).map"),
            ("bytes.len()), ROOT_PAGE_BYTES)?;", "bytes.len()), ROOT_PAGE_BYTES).ok();"),
        ):
            self.check_rejected_replacements(
                "fold-subfolds", "new roots check the entire delta before the first page write", before, (after,),
            )
        for law, before, after in (
            ("the provider leaves a sixteenth for root pages",
             "rtdb_blob::WHOLE_OBJECT_BYTES / 16 * 15", "rtdb_blob::WHOLE_OBJECT_BYTES"),
            ("the provider leaves a sixteenth and the largest excess refuses the root",
             "match page_limit::beyond(&pages.into_iter().collect::<Vec<_>>(), limit)",
             "match page_limit::beyond(&pages.into_iter().collect::<Vec<_>>(), usize::MAX)"),
        ):
            self.check_rejected_replacements("fold-subfolds", law, before, (after,))

    def test_collection_and_certification_use_the_same_two_floors(self):
        law = "collection wakes and certifies at the same bounded position"
        for original, mutant in (
            ("let Some(at) = history_floor_step::collection_target(raised.position, seen.floor().position, seen.standing.collected_before.0)",
             "let Some(at) = Some(raised.position)"),
            ("let Some(required) = history_floor_step::collection_target(raised.position, seen.floor().position, seen.standing.collected_before.0)",
             "let Some(required) = Some(seen.floor().position)"),
            ("let root = RaisedRoot { newest, catalog, meta, raised, required };",
             "let root = RaisedRoot { newest, catalog, meta, raised, required: u64::MAX };"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_closed_pin_replay_cannot_choose_a_victim(self):
        self.check_rejected_replacements(
            "pin-floor", "closed pins prune before replay and only new names displace",
            "self.prune(lo);", ("", "self.0.clear();"),
        )
        self.check_rejected_replacements(
            "pin-floor", "both folded placements absorb closed names before admission",
            "self.closed.rejects(&name, pin.expires, witnessed_lo)", ("false",), occurrences=2,
        )

    def test_a_top_page_hides_behind_its_own_salt(self):
        for law, before, after in (
            ("a salt is drawn whole, and a page without one is refused", "entropy.fill_bytes(&mut salt.0)", "entropy.fill_bytes(&mut salt.0[..1])"),
            ("a top page opens only with its salt", "page.salt.require()?;", ""),
            ("every written root draws the salt of its top page from the source of the record salts",
             "write_salted(&catalog.with_drawn_salt(store.keys().entropy().as_ref())?, since", "write_salted(catalog, since"),
            ("a root is adopted only from the page that holds its salt",
             "let Some(candidate) = self.with_publication_pages(base, root).await? else { return Ok(None) };", "let candidate = self;"),
            ("a root is adopted only from the page that holds its salt",
             "root_step::publication_bounds_step(base, self.next_page(), readback::representable(publish.through.0))",
             "root_step::publication_bounds_step(0, self.next_page(), true)"),
            ("a root is adopted only from the page that holds its salt",
             "error.code == crate::errors::SKETCH_UNSEALED", "true"),
            ("a root is adopted only from the page that holds its salt",
             "root_step::publication_candidate_step(comparison, candidate)?", "Some(candidate)"),
            ("a top page is made only with a salt", "salt: self.root.salt.require()?", "salt: self.root.salt"),
            ("an adopted root takes the salt of its page", "next.root.salt = top.salt;", ""),
        ):
            self.check_rejected_replacements("top-page-salt", law, before, (after,))

    def test_the_writes_that_recovery_reads_are_the_listed_ones(self):
        shell = "durable-writes"
        checkpoint = "a root is prepared at a cut of a settled writer"
        placed = "a root is put by a settled writer, on a checkpoint of the records that it consumed"
        loss = "a loss successor registers its fork over the installed parent before storing its birth root"
        restore = "a restore persists the masked census and settles the applied opening before publishing"
        marker = "the restore marker lands as one reserved control with its opening"
        opening = "the writer returns the opening only after applying the verified packet"
        for law, original, mutant in (
            ("one place moves the applied head, to what the state was shown",
             "self.head = Lsn(shown.head());", "self.head = Lsn(shown.head() + 1);"),
            ("a settled writer has applied exactly what the log acknowledged",
             "in_flight == 0 && acknowledged.0 == head.0 && head.0.checked_add(1) == Some(next.0)",
             "in_flight == 0 && head.0.checked_add(1) == Some(next.0)"),
            (checkpoint, "self.open_for_checkpoint(writer_epoch).await?;", ""),
            (checkpoint, "head.coverage(through)?.root", "head.coverage(Version(0))?.root"),
            (placed, "self.read.require_settled_root(self.epoch)?;\n                let Unplaced", "let Unplaced"),
            (placed, "self.read.register_pending(self.epoch, &root.root().root_publish, pages.retirement)",
             "self.read.register_pending(self.epoch, &root.root().root_publish, None)"),
            (placed, "history: self.root_checkpoint(through)?", "history: self.root_checkpoint(state.head)?"),
            (placed, "CertifiedRoot::of(root, &end)", "CertifiedRoot::of(root, &other)"),
            (placed, "writer.pipeline.in_flight()).then_some(epoch)", "0).then_some(epoch)"),
            ("a park settles and archives through the applied head before cutting its root",
             "if needs_masks {\n            self.database.apply_lineage_masks().await?;\n        }", ""),
            ("a park settles and archives through the applied head before cutting its root",
             "self.database.flush_writer().log_punctures(writer_epoch).await?;", ""),
            ("a park settles and archives through the applied head before cutting its root",
             "if !self.database.flush_read().settled_for_flush(writer_epoch)? {", "if false {"),
            ("a park settles and archives through the applied head before cutting its root",
             "self.archive_through(writer_epoch, end).await?;", ""),
            ("a park settles and archives through the applied head before cutting its root",
             "self.park_root(writer_epoch, opened, end)", "self.park_root(writer_epoch, opened, opened)"),
            ("a park stores the prepared root and propagates the seat result before returning the cut",
             "root.store(store.as_ref(), self.database.options.database, writer_epoch).await?", "prior"),
            ("a park stores the prepared root and propagates the seat result before returning the cut",
             "seat.park(end.through, stored.image.digest())", "seat.park(opened, stored.image.digest())"),
            ("a park stores the prepared root and propagates the seat result before returning the cut",
             "stored.image.digest()", "[0; 32]"),
            ("a park stores the prepared root and propagates the seat result before returning the cut",
             "parked.map_err(MutationError::anomaly)?;", ""),
            ("the parked position comes from the same head as the root and its chain",
             "through: end, version, time_micros:", "through: opened, version, time_micros:"),
            ("the parked position comes from the same head as the root and its chain",
             "cut_root(writer_epoch, end, chain,", "cut_root(writer_epoch, opened, chain,"),
            (restore, "at: at_version.0, through, root, scope_change,", "at: at_version.0, through: at_lsn.0, root, scope_change,"),
            (restore, "self.database.erasure().masked(&point.head)?", "point.head"),
            (restore, "self.database.persist_census_snapshot(writer_epoch, at_lsn, &census)",
             "self.database.persist_census_snapshot(writer_epoch, Lsn(0), &census)"),
            (restore, "self.settle_awake_restore(writer_epoch, opening).await?;", ""),
            (restore, "self.database.writes().recover_unsettled();", ""),
            (marker, "self.land(writer_epoch, vec![write])", "self.land(writer_epoch, vec![])"),
            (marker, "map(|(_, restore_opening)| restore_opening)", "map(|_| None)"),
            (opening, "seat.admits_answer(&verified).await", "true"),
            (opening, "let head = verified.cursor().through();", "let head = cut.through;"),
            (opening, "state.stand_on_acknowledged(std::slice::from_ref(&self.verified))?;", ""),
            (opening, "self.database.install_committed(state);", ""),
            (opening, "let published = self.publish_staged(writer_epoch, accepted)",
             "let published = self.publish_staged(writer_epoch, other)"),
            (opening, "Ok((published, restore_opening))", "Ok((published, None))"),
            (loss, "parent.through, root.root_publish.root,", "Lsn(0), root.root_publish.root,"),
            (loss, "self.fork_over(registered, &image, child, ForkFrom::Head)", "self.fork_over(other, &image, child, ForkFrom::Head)"),
            (loss, "basis.registered(self.database.store.as_ref(), child).await?;", ""),
            (loss, "child, &cold, Some(witnessed)", "child, &cold, None"),
            ("a derived record is folded as every reader folds it before it is appended",
             "            resident.step_opening(at, &prepared_publication(sections)?)?;\n", ""),
            ("a derived record is folded as every reader folds it before it is appended",
             "resident.step_opening(at, &prepared", "resident.step(at, &prepared"),
            ("the records of a flush are folded as every reader folds them before they are appended",
             "                preview_tables(state, prepared.files.named().entries()).await?;\n", ""),
            ("no publication takes the position of a file that stays live",
             "if let Some(name) = self.taken_position(record) { return Decision::PositionTaken(name); }", ""),
            ("no publication takes the position of a file that stays live",
             "positions.contains_key(file.position()) && !inputs", "false && !inputs"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for law, original, mutant in (
            ("one write puts the object of a published root", "    root.write(store, bytes).await?;\n",
             "    root.write(store, bytes.clone()).await?;\n    root.write(store, bytes).await?;\n"),
            ("nothing else moves the applied head", "        self.head = Lsn(shown.head());\n",
             "        self.head = Lsn(shown.head());\n        self.head = Lsn(0);\n"),
        ):
            self.check_forbidden_replacements(shell, law, original, (mutant,))

    def test_blob_deletions_keep_the_observed_tag(self):
        for law, original, mutant in (
            ("consultation forwards only the requested key and tag",
             "self.inner.delete_tagged(key, tag)", "self.inner.delete_tagged(key, other)"),
            ("provider deletion requires the supplied tag to be unchanged",
             "match store.delete(name, Some(tag)).await", "match store.delete(name, None).await"),
            ("provider retirement deletes the version it read and checks absence",
             "store.delete(name, Some(tag)).await.map_err", "store.delete(name, None).await.map_err"),
            ("tagged retirement goes through the conditional provider delete",
             "BlobStore::delete_tagged(self, key, tag)", "BlobStore::delete_tagged(self, key, other)"),
        ):
            self.check_rejected_replacements("deletion-sites", law, original, (mutant,))
        self.check_forbidden_replacements(
            "deletion-sites", "consultation issues another delete", "self.inner.delete_tagged(key, tag)",
            ("{ self.inner.delete_tagged(key, tag).await?; self.inner.delete_tagged(key, tag) }",),
        )
        self.check_forbidden_replacements(
            "deletion-sites", "provider issues another delete", "match store.delete(name, Some(tag)).await",
            ("store.delete(name, None).await?; match store.delete(name, Some(tag)).await",),
        )

    def test_only_the_retire_action_deletes_the_ended_nodes_log(self):
        shell = "deletion-sites"
        law = "only the retire action deletes the log reserved for the named node, and it reports a release only once that succeeded"
        for original, mutant in (
            ("Act::Retire => {", "Act::Look => {"),
            ("DatabaseId(claims.database().into_bytes())", "DatabaseId([0; 16])"),
            ("retire_log(db).await.map_err(MutationError::anomaly)?;", "retire_log(db).await.ok();"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(
            shell, "the ended node worker makes another log deletion", "Act::Forget => self.forget(node).await?,",
            ("Act::Forget => { self.logs.admin().retire_log(db).await.ok(); self.forget(node).await? }",),
        )

    def test_family_retirement_deletes_only_the_reviewed_records(self):
        for law, original, mutant in (
            ("forgetting a birth releases its member lease before deleting its own record",
             "delete_birth_record(store, database)", "delete_birth_record(store, founder)"),
            ("deleting a birth record removes only that database's birth key",
             "delete_missing_ok(store, &record_key(database)?)", "delete_missing_ok(store, &record_key(founder)?)"),
            ("only the condemned family supplies the destruction under its founder slot",
             "retire_slot(store, founder, secrets.destroy(condemned))", "retire_slot(store, database, secrets.destroy(condemned))"),
            ("the key home deletes only the condemned founder lineage",
             "let founder = condemned.founder().uuid();", "let founder = condemned.last().uuid();"),
            ("a spent stream loses only its observed lease and the slot retires by tag after destruction",
             "if !lineage(store, stream).await?.is_spent() { return Ok(false); }", ""),
            ("a spent stream loses only its observed lease and the slot retires by tag after destruction",
             "destroy.await?;", ""),
        ):
            self.check_rejected_replacements("deletion-sites", law, original, (mutant,))
        for law, original, mutant in (
            ("birth records issue another key destruction",
             "secrets.destroy(condemned)", "{ secrets.destroy(condemned).await?; secrets.destroy(condemned) }"),
            ("birth records issue another record deletion",
             "pub async fn forget_birth(", "async fn extra() { store.delete(key).await; }\npub async fn forget_birth("),
            ("birth records issue another record deletion",
             "self.keys.delete(LineageId(founder.into_bytes())).await",
             "self.keys.delete(LineageId([0; 16])).await?; self.keys.delete(LineageId(founder.into_bytes())).await"),
            ("birth origin issues another record deletion",
             "pub(crate) async fn delete_birth_record(",
             "async fn extra() { store.delete(key).await; }\npub(crate) async fn delete_birth_record("),
            ("the fence issues another record deletion",
             "destroy.await?;", "store.delete(key).await?; destroy.await?;"),
        ):
            self.check_forbidden_replacements("deletion-sites", law, original, (mutant,))

    def test_no_deletion_takes_what_a_reader_still_asks_for(self):
        shell = "deletion-sites"
        for law, original, mutant in (
            ("only the two membership families supply keys to the retirement delete",
             "checkpoint.removable_key(&key)", "delta.removable_key(&key)"),
            ("the seven register deletions retain their family, key or observed tag",
             "self.name_bindings().delete_tagged(&stands.tag)", "self.name_bindings().delete_tagged(read)"),
            ("the register store deletes only by a key that its family declared removable",
             "pub async fn delete(&self, key: &RemovableKey) -> Result<()> { self.remove(&key.0).await }",
             "pub async fn delete(&self, key: &str) -> Result<()> { self.remove(key).await }"),
            ("a removable key lies in the family that it was made for",
             "if self.0.names(key) { Ok(RemovableKey(key.to_owned())) }", "if key.starts_with(\"rtdb/\") { Ok(RemovableKey(key.to_owned())) }"),
            ("the family of a removable key validates the scope between its own path parts",
             "key_step::lies_in_family(key.as_bytes(), before_scope.as_bytes(), after_scope.as_bytes())",
             "key.starts_with(&before_scope)"),
            ("the unit store asks the declaration of a record at both register deletions",
             "        rtdb_unit_contract::collection_kind::require_removable(family, key)?;\n        self.inner", "        self.inner"),
            ("the unit store asks the declaration of a record at both register deletions",
             "        rtdb_unit_contract::collection_kind::require_removable(family, key)?;\n        let ctx", "        let ctx"),
            ("a kept record and one of no declared kind are not deleted",
             'None => Err(Error::Unsupported(format!("The record {key} is of no declared kind, so it is kept"))),', "None => Ok(()),"),
            ("every late root object leaves with the birth root",
             "            .into_iter().map(|object| object.key).collect();\n        let listed = !late",
             "            .into_iter().map(|object| object.key).filter(|object| object == birth.key()).collect();\n        let listed = !late"),
            ("a late birth root is deleted through the retirement, on a completion read after its probe, and its name is closed though none is listed",
             "retirement.retire(self.store, object).await?;", "delete_missing_ok(self.store, object).await?;"),
            ("a birth is taken back only once completion is prepared and no tombstone is left",
             "Ok(!self.is_disposed(database).await?\n            && self.read_disposal_completion", "Ok(self.read_disposal_completion"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        head = "pub(super) async fn evaluate_rows(\n"
        for law, call in (
            ("an object is deleted by the listed modules", "store.retire_ungated(name)"),
            ("a key is destroyed or punctured by the listed modules", "keys.destroy_generation(name)"),
            ("a record is deleted by the listed modules", "self.store.delete(key)"),
            ("a log segment is dropped by the listed modules", "log.trim_through(&basis, &accounted, through)"),
            ("a log segment is dropped by the listed modules", "log.dispose(&given_up, &children)"),
            ("a store tag is made of plain text only where a peer told it", "Tag::told_by_peer(key, text)"),
        ):
            self.check_forbidden_replacements(shell, law, head, (f"fn unlisted() {{ {call}; }}\n" + head,))

    def test_copy_opening_mutants(self):
        for law, original, mutant in (
            ("COPY output checks every body and emits the prefix for its own metadata",
             "copy_aligned(data.arrow_data.len())", "copy_aligned(data.ipc_message.len())"),
            ("COPY schema and pages share the V5 dictionary tracker",
             "&mut self.tracker, &self.options", "&mut DictionaryTracker::new(false), &self.options"),
            ("COPY retains the capacities of every dictionary and the final record before settling",
             "message.data.ipc_message.capacity()", "message.data.ipc_message.len()"),
            ("COPY retains the capacities of every dictionary and the final record before settling",
             "messages.iter().try_fold(descriptor_bytes", "messages.iter().skip(1).try_fold(descriptor_bytes"),
            ("COPY retains the capacities of every dictionary and the final record before settling",
             "settle_to(retained)", "settle_to(descriptor_bytes)"),
            ("COPY file reserves before refusing footer disagreement",
             'sole_grant(&mut decoder)?.cover(summed(bound.total())?)?;\n    layout?;',
             'layout?;\n    sole_grant(&mut decoder)?.cover(summed(bound.total())?)?;'),
            ("COPY file reserves before refusing footer disagreement",
             "retained_range_step(range.start, range.end, input.len())?", "retained_range_step(0, range.end, input.len())?"),
            ("COPY file layout consumes the same parsed message as preflight",
             "checked.add_block(file, extent, header_end, dictionary, message)",
             "checked.add_block(file, extent, header_end, !dictionary, message)"),
            ("COPY completion opens the whole Arrow input before submitting any batch",
             "self.arrow_reader(host.memory(), autocommit)?",
             "self.page_local_reader(host.memory(), autocommit)?"),
            ("serving refuses further writes in a failed COPY transaction",
             "self.session.state_mut().fail_transaction();\n                if copying {",
             "if copying {"),
        ):
            self.check_rejected_replacements("copy-opening", law, original, (mutant,))

    def test_s3e_refuses_retired_artifacts_before_interpreting_them(self):
        for law, original, mutant in (
            ("a top page refuses the retired anchor-table reference",
             "let _anchor: PageRef = read(&mut rest)?;\n            return Err(match codec_w50_step::anchor_fault(rest.len()) {\n                codec_w50_step::AnchorFault::TrailingBytes => corrupt(\"Bytes follow a top page's anchor table\"),\n                codec_w50_step::AnchorFault::Retired => super::extension::retired_layout(),\n            });",
             "let _anchor: PageRef = read(&mut rest)?;"),
            ("a top page refuses the retired anchor-table reference",
             "if codec_step::has_tail(rest.len()) {\n            let _anchor: PageRef = read(&mut rest)?;",
             "if false {\n            let _anchor: PageRef = read(&mut rest)?;"),
            ("a single trailing byte already counts as a page tail",
             "    remaining != 0\n}", "    remaining > 1\n}"),
            ("a protobuf field outside its table is refused before decode",
             "Err(Outside::NoField) => return Err(Fault::NoField { message: &schema.name, number: tag }),",
             "Err(Outside::NoField) => return Ok(Walked::default()),"),
            ("ChangesOpen reserves the retired certificate reuse flag",
             'reserved 13;\n  reserved "reuse_certificates";',
             'bool reuse_certificates = 13;'),
            ("An admitted retired catalog has no base runtime",
             "if self.admits_placed_family() {\n            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,",
             "if false {\n            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,"),
            ("Either retired purge schema in the authenticated admissions selects the unsupported catalog",
             '|| same_name(family, "rtdb.fold.PurgeLogged")', ""),
            ("Either retired purge schema in the authenticated admissions selects the unsupported catalog",
             '|| same_name(family, "rtdb.fold.PurgeFrontiers")', ""),
            ("The head checks every admitted family through the placed selector",
             "placed(self.admitted_schemas().schemas())", "false"),
            ("An unreadable tail admission refuses before the entry advances the replay",
             "inventory.require_reads(admission)?;",
             "let _ = inventory.require_reads(admission);"),
            ("Retired erase jobs refuse during queue selection",
             "self.kind == DueKind::ScopeJob && marker_token::scope_job_id(self.id.as_bytes())",
             "self.kind == DueKind::ScopeJob"),
            ("Retired erase jobs refuse during queue selection",
             "marker_token::erase_token(token.as_bytes()).is_some()", "!token.is_empty()"),
            ("Retired erase jobs refuse during queue selection",
             "&& !marker.is_after_erase()", "&& false"),
            ("A retired critical wire field refuses before Prost can discard it",
             "let field = match field_at(&schema.numbers, schema.extensions, tag) {",
             "let field = match field_at(&schema.numbers, &[], tag) {"),
        ):
            self.check_rejected_replacements("s3e-typed-refusals", law, original, (mutant,))

        self.check_rejected_replacements(
            "registered-retained-roots", "declared loss verifies the registered checkpoint before inheriting the durable root",
            ('let registered = RegisteredRetainedRoot::require_published(\n'
             '                self.database.store.as_ref(), self.database.options.database, parent.through, root.root_publish.root,\n'
             '            ).await?;'),
            ('let registered = RegisteredRetainedRoot::newest_published(self.database.store.as_ref(), self.database.options.database).await?.ok_or_else(unrooted)?;',),
        )
        self.check_rejected_replacements(
            "registered-retained-roots", "declared loss verifies the registered checkpoint before inheriting the durable root",
            'if !durable.matches(&image.root) { return Err(unrooted()); }', ('',),
        )
        self.check_rejected_replacements(
            "registered-retained-roots", "declared loss verifies the registered checkpoint before inheriting the durable root",
            'if parent != RootCut::installed(durable) { return Err(unrooted()); }', ('',),
        )
        law = "a retry takes the root on which the birth was admitted before the newest one"
        self.check_rejected_replacements("registered-retained-roots", law, "(Some(admitted), _) => admitted,", ("(Some(admitted), None) => admitted,",))
        self.check_rejected_replacements(
            "registered-retained-roots", law,
            "let registered = match RegisteredRetainedRoot::of_unfinished_birth(store, database, child).await? {", ("let registered = match None {",),
        )

    def test_exact_unit_closure(self):
        for shell, law, original, mutant in (
            ('ledger-partition-follows-place', 'each owner of the Home mask register writes only what its step answered over the register it was shown',
             'advancing(held, to, after, number)', 'advancing(held, to, None, number)'),
            ('ledger-partition-follows-place', 'each owner of the Home mask register writes only what its step answered over the register it was shown',
             'Exchanged::Unsettled => Err(unsettled(key.as_str())),', 'Exchanged::Unsettled => Ok(Ok(None)),'),
            ('ledger-partition-follows-place', 'each owner of the Home mask register writes only what its step answered over the register it was shown',
             'masking_mark_key(domain, db)?, closing)', 'masking_mark_key(domain, db)?, opening)'),
            ('lazy-mask-per-unit', 'a moved ancestor mask fences every written unit',
             'if mask.closes_any(units) {', 'if false {'),
            ('lazy-mask-per-unit', 'retirement commits the exact unit set before eligibility',
             'digest.update(unit);', 'digest.update([0; 32]);'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_r105_scan_and_reuse_mutants(self):
        for shell, law, original, mutant in (
            ('scan-page-window-proof', 'R105 a scan turns at the verified window end with the supplied and returned tokens',
             'page_step::page_turn(window.end, requested.end, after, next)',
             'page_step::page_turn(window.end, requested.end, None, next)'),
            ('scan-page-window-proof', 'R105 every scan proof starts at the covered boundary and stays within the requested cells',
             '!page_step::page_continues(selection.tables.len(), &selection.windows, window, covered_from) {',
             '!page_step::page_continues(selection.tables.len(), &selection.windows, window, window.start) {'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_r97_shard_anchor_routes_and_recovers_the_bound_cell(self):
        for law, original, mutants in (
            ("the stored transaction record and its own ordered names reach the batch reader",
             "tx.record, tx.objects",
             ("None, tx.objects", "tx.record, Vec::new()")),
            ("the decoded batch must reproduce the input bytes before its record is opened",
             "batch.encode_to_vec() != bytes", ("false", "batch.encode_to_vec() == bytes")),
            ("every transaction batch is framed under the current descriptor",
             "entry.push(Framed::encode(&batch)?);",
             ("entry.push(Framed::from_parts(TxBatch::NAME.into(), SchemaId([0; 32]), batch.encode()?));",)),
            ("the current transaction batch descriptor is admitted on open",
             'inventory.add::<crate::sections::TxBatch>().expect("unique schema family");',
             ('inventory.add_lazy::<crate::sections::TxBatch>().expect("unique schema family");', "")),
            ("framed sections refuse a noncurrent descriptor before decoding",
             "match self.open_as(T::NAME, T::ID) {",
             ("match self.open_as(T::NAME, self.schema()) {", "match self.open_as(self.family(), T::ID) {")),
        ):
            self.check_rejected_replacements("r97-shard-anchor", law, original, mutants)

    def test_home_unit_prefix(self):
        shell = "home-unit-prefix"
        for law, original, mutants in (
            ("a stored key contains only the opaque unit digest",
             "pub struct KeyId(pub [u8; 32]);", ("pub struct KeyId(pub u64, pub [u8; 32]);",)),
            ("cell routing uses the checked place and the whole iid coordinate",
             "cell_step::cell_of(place, iid.cell())", ("cell_step::cell_of(place, 0)",)),
            ("key construction accepts the whole unit without a routing prefix",
             "digest.update(unit);", ("digest.update(&unit[8..]);",)),
            ("Home has no numeric cell and a placed row uses its derived iid",
             "return Some(Self::Home);", ("return Some(Self::At(0));",)),
            ("Home has no numeric cell and a placed row uses its derived iid",
             "rows.of(id, locality).map(|iid| Self::At(iid.cell()))", ("rows.of(id, None).map(|iid| Self::At(iid.cell()))",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(shell, "routing cannot reconstruct a numeric cell from a durable anchor prefix (HP-3)",
            "pub struct BirthRoot {\n",
            ("fn routed(unit: &Unit) -> Cell { Cell::At(unit.anchor().cell_number()) }\npub struct BirthRoot {\n",))
        self.check_forbidden_replacements(shell, "unit identity carries no retired Home or numeric cell routing",
            "digest.update(unit);",
            ("digest.update(unit_prefix_number(unit));", "digest.update(HOME_UNIT_PREFIX);"))

    def test_no_row_is_answered_without_a_reading_of_the_erase_ledgers(self):
        for law, original, mutant in (
            ("a held read refuses a continuation sealed under another erasure fingerprint",
             "if !same_masks(&self.erasure_fingerprint(), &sealed)", "if !same_masks(&sealed, &sealed)"),
            ("a reader that read no ledger refuses instead of answering that nothing is erased",
             "self.reading().ok_or_else(|| Anomaly::from_code(\n            crate::errors::ERASES_UNREAD,",
             "self.reading().or(Some(Reading { erasures: LineageErasures::none(), mark: LedgerMark::empty() })).ok_or_else(|| Anomaly::from_code(\n            crate::errors::ERASES_UNREAD,"),
            ("only a finished refresh forms a reading, and another debt at birth ends it",
             "            cache.birth_masks = masks;\n            cache.current = None;\n", "            cache.birth_masks = masks;\n"),
            ("an applied head gets its masks from a reading or is refused",
             "let read = reader.require_reading()?;", "let Some(read) = reader.reading() else { return Ok(head.clone()) };"),
            ("a due report counts ledgers that were not read as an unfinished erase",
             "is_none_or(|read| read.erasures().has_unresolved()),\n            ..", "is_some_and(|read| read.erasures().has_unresolved()),\n            .."),
            ("an applied head is given out after its erase ledgers were read",
             "db.read_erases_once().await?;\n                    db.require_prefix()", "db.require_prefix()"),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, (mutant,))
        self.check_rejected_replacements(
            "captured-erasure", "SQL reserves stored attachments after normalization and before binding a declaration",
            "rtdb_storage_encoding::key_id::require_application_column(&name)?;", ("",))
        declarations = "typed declarations exclude the engine prefix and share the stored attachment name"
        for check in (
            "self.columns.iter().any(|column| !declared_column(&column.name))",
            "rtdb_storage_encoding::id::reserved_column(name)",
        ):
            self.check_rejected_replacements("captured-erasure", declarations, check, ("false",))
        self.check_forbidden_replacements(
            "captured-erasure", "no erase ledger is taken as empty without a reading",
            "Ok(erasures)", ("Ok(LineageErasures::none())",))

    def test_captured_family_mask_only_advances_across_committed_ledger_entries(self):
        shell = "captured-erasure"
        for law, original, mutant in (
            ("masking reads reject both a prepared suffix and a missing marked entry",
             "positions.truncate(count);", ""),
            ("masking reads reject both a prepared suffix and a missing marked entry",
             "Counted::Missing => Err(short_of(issuer, through)),", "Counted::Missing => Ok(positions),"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "(Some(marks), Some(read)) => marks.committed(store, *db, read, before, positions).await?,",
             "(Some(_), Some(_)) => positions,"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "&positions, mark.erase, mark.entries, retired);", "&[], None, 0, None);"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "_ => unmarked(*db, before, positions)?,", "_ => positions,"),
            ("masking reads reject both a prepared suffix and a missing marked entry",
             "counted(&positions, through, mark.entries, retirement::through(retired), retirement::entries(retired))",
             "counted(&positions, through, positions.len() as u64, retirement::through(retired), 0)"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "let Some(marks) = &self.marks else { return Err(unconfigured(Db(self.database))) };", "let Some(marks) = &self.marks else { return Ok(Some(1)) };"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "let prefix = committed_prefix(positions, db, mark, retired)?;",
             "let prefix = positions;"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "None => marks.open(&self.store, self.database, position, after).await,", "None => Ok(Some(1)),"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "if !may_enter(mark.erase, after, others, retired) {", "if false {"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "let told = retired.is_some() || self.had_a_mark(store, db, &positions).await?;", "let told = retired.is_some();"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "read.over(before).entries < settled {", "false {"),
            ("a ledger whose mark was lost is refused, and an entry follows the mark of the erase before it",
             "if !is_whole(register.as_ref().map(|mark| mark.value.erase), entries, told) { return Err(missing(Db(db))); }", ""),
            ("an entry that cannot be read is not told as one that never had a mark",
             "FailedRead::Absent => Ok(false),\n            // Its number", "FailedRead::Absent => Ok(false),\n            Err(_) => Ok(false),\n            // Its number"),
            ("an entry that cannot be read is not told as one that never had a mark",
             "Err(error) if FailedRead::of(&error) == FailedRead::Absent => Ok(false),\n            // Its number", "Err(error) if FailedRead::of(&error).is_final() => Ok(false),\n            // Its number"),
            ("an older refresh cannot replace a newer cached ledger prefix",
             "&& !ledger.is_later(held) {", "&& false {"),
            ("an older refresh cannot replace a newer cached ledger prefix",
             "if turn > self.turn {", "if true {"),
            ("a refresh answers from the ledgers of its own chain",
             "} else {\n            Reading::of(own, &judged, &self.birth_masks).erasures", "} else {\n            Arc::clone(&shared.erasures)"),
            ("inherited correction subjects come only from the bounded captured ancestor suffix",
             "let end = ledger.positions.binary_search(&through)",
             "let end = ledger.positions.binary_search(&ledger.newest().unwrap())"),
            ("inherited correction subjects come only from the bounded captured ancestor suffix",
             "ledger.positions[..end].partition_point(|position| Some(*position) <= after)",
             "ledger.positions[..end].partition_point(|position| Some(*position) < after)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_a_ledger_that_lost_an_entry_frees_nothing_that_its_erase_jobs_claimed(self):
        sweep = "a missing entry is excused only once the sweep of a disposal may have begun"
        sweep_begun = "a disposal sweep begins only once disposal is admitted and the database is closed and free"
        for law, original, mutant in (
            ("a deletion judges a ledger against its mark, which it reads before the listing",
             "marks.committed(store, issuer, mark, before, listed.to_vec()).await,", "Ok(listed.to_vec()),"),
            ("a deletion judges a ledger against its mark, which it reads before the listing",
             "None => unmarked(issuer, before, listed.to_vec()),", "None => Ok(listed.to_vec()),"),
            ("a deletion judges a ledger against its mark, which it reads before the listing",
             "|| FailedRead::of(&error) == FailedRead::Lost => Ok(Some(error)),", "=> Ok(Some(error)),"),
            ("the erases that name a table come only from a ledger without a gap",
             "if entry.number != number { return Err(gap(issuer, position)); }", ""),
            ("the erases that name a table come only from a ledger without a gap",
             "Ok((newest >= Some(through)).then_some(naming))", "Ok(Some(naming))"),
            (sweep, "active.short.is_some() && crate::storage::ledger_sweep_begun(self.store().as_ref(), issuer).await?;", "active.short.is_some();"),
            (sweep_begun, "Ok(crate::overlooked::sweep_begun(lineage.is_spent(), admitted, lineage.is_closed_and_free()))",
             "Ok(lineage.is_spent() || lineage.is_closed_and_free())"),
            (sweep_begun, "Ok(crate::overlooked::sweep_begun(lineage.is_spent(), admitted, lineage.is_closed_and_free()))", "Ok(lineage.is_spent() || admitted)"),
            ("a ledger is swept only when its database is closed and nothing is linked to it",
             "found.closes() && !found.opens()", "!found.opens()"),
            ("a ledger with a gap keeps what each erase job above its frontier claimed", "if active.short.is_some() {", "if false {"),
            ("each pass over a database checks its ledger", "self.tend_ledger(seen, collected).await?;", ""),
            ("each pass over a database checks its ledger", "self.storage.active_erases(seen.database).await?;", ""),
            ("each pass over a database checks its ledger", "if self.storage.raise_silent_ledger(seen.database).await? {", "if false {"),
            ("each pass over a database checks its ledger",
             "if !seen.ended() {\n            collected.deleted +=", "if true {\n            collected.deleted +="),
            ("a successor beside a loss keeps a ledger that lost an entry or its mark", " || active.short.is_some())", ")"),
            ("a successor beside a loss keeps a ledger that lost an entry or its mark", "Ok(!active.listed.is_empty() || ", "Ok("),
            ("no disposal is admitted before its end closed the masking mark",
             "super::owed_erase::require_ended_mark(self.storage, db_id, ending).await?;", ""),
            ("no disposal is admitted before its end closed the masking mark",
             "super::owed_erase::settle_lost_issuer(self.storage, lost).await?;", ""),
            ("a cold settlement waits on each erase that its ledger names", "return Ok(vec![(through.0, None)]);", "return Ok(Vec::new());"),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, (mutant,))

    def test_retirement_keeps_the_strict_floor_and_refuses_a_retired_entry(self):
        for law, original, mutant in (
            ("only the retired prefix is removed and a settlement alone skips no retirement",
             "passed_entries(&stored, Some(record.through))", "passed_entries(&stored, Some(u64::MAX))"),
            ("only the retired prefix is removed and a settlement alone skips no retirement",
             "stored.into_iter().take(passed)", "stored.into_iter()"),
            ("only the retired prefix is removed and a settlement alone skips no retirement",
             "enabled.is_none() && let Some(standing) = settled::frontier", "let Some(standing) = settled::frontier"),
            ("late members are judged by their own disposal and the first pass that proves their birth",
             "review_step::is_late(counted.map(|counted| counted.members.contains_key(&DatabaseId::from_uuid(*database))))", "false"),
            ("late members are judged by their own disposal and the first pass that proves their birth",
             "ended: disposals.disposal_settled(database).await?.is_some()", "ended: true"),
            ("late members are judged by their own disposal and the first pass that proves their birth",
             "review_step::read_beside(at, position)", "position"),
            ("birth evidence is read for each issuer position and matched to the same late database",
             "evidence.walks.contains_key(database)", "!evidence.walks.is_empty()"),
            ("birth evidence is read for each issuer position and matched to the same late database",
             "proven.entry(*database).or_insert(at);", "proven.insert(*database, at);"),
            ("retirement metrics preserve the first wait and an unsuccessful review",
             "review_step::telling(held, retired.is_ok())", "review_step::telling(held, true)"),
            ("the gauge replaces only the reviewed issuer and evicts the youngest wait at capacity",
             "observe(before, position, due.0, now)", "observe(None, position, due.0, now)"),
            ("the gauge replaces only the reviewed issuer and evicts the youngest wait at capacity",
             "if held.len() > TRACKED", "if held.len() >= TRACKED"),
            ("the gauge replaces only the reviewed issuer and evicts the youngest wait at capacity",
             "held.remove(&excluded);", "held.remove(&issuer);"),
            ("settling one issuer leaves other waits intact",
             "self.held().remove(&issuer);", "self.held().clear();"),
            ("retirement advances strictly monotonically with checked floor above through",
             "previous.map(|record| (record.through, record.entries))", "None"),
            ("retirement advances strictly monotonically with checked floor above through",
             "if !elapsed(windows, entry, lower) { return None; }", ""),
            ("retirement advances strictly monotonically with checked floor above through",
             "position, entry.number)?;", "position, previous.map_or(1, |record| record.entries + 1))?;"),
            ("exact retirement evidence is checked before a missing entry can be returned",
             "if at(store, domain, issuer, position).await?.is_some() {", "if false {"),
            ("entry lookup checks retirement on both sides of the physical read",
             ".await;\n    retirement::require_entry(store, domain, issuer, position).await?;\n    match read",
             ".await;\n    match read"),
            ("physical retirement requires a published exact record",
             "let Some(record) = at(store, domain, issuer, position).await? else { return Err(invalid()) };",
             "let record = Retirement { through: position, floor: 0, digest: [0; 32], entries: 0 };"),
            ("retirement needs both elapsed windows against the witnessed lower bound",
             "windows.decision.as_micros() + windows.skew.as_micros(), inflight", "windows.decision.as_micros(), inflight"),
            ("retirement needs both elapsed windows against the witnessed lower bound",
             "window::elapsed(entry.t_e.0, lower.0, windows.witness.as_micros(),", "window::elapsed(entry.t_e.0, lower.0, 0,"),
            ("retirement needs both elapsed windows against the witnessed lower bound",
             "inflight.deadline(entry.t_e).0))\n}\n\n/// From when", "entry.t_e.0))\n}\n\n/// From when"),
            ("retirement needs both elapsed windows against the witnessed lower bound",
             "enabled.windows(), now.as_timestamp(), previous", "enabled.windows(), Timestamp::MAX, previous"),
            ("retirement needs both elapsed windows against the witnessed lower bound",
             "let mask = settled_mask(issuer, position, entry, subjects, archive?)?;\n    ordinary_retirement(issuer, position, entry, mask, enabled.windows(), now.as_timestamp(), previous)\n}\n\nfn settled_mask(\n    issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archive: &ArchivedPurge,\n) -> Option<[u8;", "let mask = settled_mask(issuer, position, entry, subjects, archive?)?;\n    ordinary_retirement(issuer, position, entry, mask, enabled.windows(), Timestamp::MAX, previous)\n}\n\nfn settled_mask(\n    issuer: Uuid, position: u64, entry: &Entry, subjects: &ErasedSubjects, archive: &ArchivedPurge,\n) -> Option<[u8;"),
            ("time-only retirement checks resolved ancestors before advancing the frontier",
             "if retirement::at(store, domain, Uuid::from_bytes(ancestor), erase).await?.is_none() {", "if false {"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "let archived = archive.read(issuer, position).await?;", "let archived = None;"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "!collector.settle_archived(receipt, 0).await?", "false"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "settled::all_answered(&joined)", "true"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "family.push(ReadRoots::unread(member));", ""),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "erase_retirement_w50_step::reviews_named_departure(retiring.is_some(), named)", "false"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "standing.filter(|standing| standing.through >= position)", "standing"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "erase_retirement_w50_step::check_unit_survival(closed.is_ok(), retiring.is_some())", "false"),
            ("runs that end before an entry that a caller relies on give no answer",
             "if !reaches(standing.entries(), through) {", "if false {"),
            ("runs that end before an entry that a caller relies on give no answer",
             "let retired = retirement::entries(retirement::frontier(store, domain, issuer).await?);", "let retired = 0;"),
            ("runs are opened only for a count of retired entries that they hold",
             "if !relied.is_held(DatabaseId(*issuer.as_bytes()), standing.entries()) {", "if false {"),
            ("each question about a unit brings the count of its own reading",
             "if !relied.is_held(DatabaseId(*self.issuer.as_bytes()), self.standing.entries()) {", "if false {"),
            ("masks and the count of the retired entries come from one reading of the ledger",
             "let (Some(marks), Some(relied)) = (&self.marks, ledger.relied.filter(|_| ledger.lacks_runs())) else { return ledger };",
             "let (Some(marks), Some(relied)) = (&self.marks, known.and_then(|known| known.relied)) else { return ledger };"),
            ("masks and the count of the retired entries come from one reading of the ledger",
             "include_answer(found.is_none(), answer);", "include_answer(false, answer);"),
            ("masks and the count of the retired entries come from one reading of the ledger",
             "include_answer(found.is_none(), answer);\n        if found == Some(true) { break; }\n    }\n    found\n", "include_answer(found.is_none(), answer);\n        if found == Some(true) { break; }\n    }\n    found.or(Some(false))\n"),
            ("each question about a unit brings the count of its own reading",
             "        for unit in called { self.fetch(unit); }\n        said\n",
             "        said.or_else(|| self.runtime.block_on(self.closed.is_closed(self.relied, unit)).ok())\n"),
            ("the last reader of a page leaves no entry behind",
             "        drop(std::mem::take(&mut self.page));\n", ""),
            ("a fetch reports also where its task is dropped before it ran",
             "impl Drop for Fetch {", "impl Fetch {"),
            ("a write keeps its own answers and reads what it lacks, and too many of them are refused by name",
             "Next::Divide => Err(too_many()),", "Next::Divide => Ok(None),"),
            ("a write keeps its own answers and reads what it lacks, and too many of them are refused by name",
             "        Ok(goes_on(learnt))\n", "        Ok(true)\n"),
            ("each round of a write is decided with the answers that it keeps",
             "    let head = decide_step::dispatch_head(asking.as_ref(), head);\n", ""),
            ("a submission that lacks units looks them up outside the turn and is ordered again",
             "            () = self.monotonic.sleep_until(end) => Err(refusal),\n            read =", "            read ="),
            ("whoever waits for a page is called in the order of the line, and each place beyond the least is paid for",
             "        stand(&mut place.line, unit, now);\n", "        place.line.insert(0, Waiting { unit: *unit, asked: now });\n"),
            ("whoever waits for a page is called in the order of the line, and each place beyond the least is paid for",
             "        room(self.slots.len(), self.most, paid)\n", "        self.most - self.slots.len()\n"),
            ("no run is written while the recovery region does not answer",
             "    store.publish_erase_closure([entry_key(domain, issuer, settled.through)?]).await?;\n", ""),
            ("only a marker whose key is lost is replaced",
             "Err(error) => return Err(error.into()),", "Err(_) => {}"),
            ("the marker of a run is written after its pages, their keys and their copies",
             "    marks.publish().await?;\n    store.publish_erase_closure(names).await?;\n", ""),
            ("a joined run takes every page of the runs it stands for",
             "for page in 0..pages_for(run.units) { gather(", "for page in 1..pages_for(run.units) { gather("),
            ("a page of closed units that is not read is no answer",
             "Err(error) => (Said::Unread, Some(error)),", "Err(error) => (Said::Read(false), Some(error)),"),
            ("an entry leaves only once each of its units is found in the runs",
             "if !closed.holds(unit).await? {", "if false {"),
            ("no settled entry is left out of the runs",
             "if last != Some((settled.through, settled.entries)) {", "if false {"),
            ("a published receipt is reviewed only after the search by unit",
             "if evidence.owes_search(issuer, position, &entry) { return Ok(false); }", ""),
            ("a pass records its search only after an audit that passed, and keeps the erase owed without one",
             "searched_step::search_credit(audited, content.searched())", "content.searched()"),
            ("a pass records its search only after an audit that passed, and keeps the erase owed without one",
             "&content, audited.is_some(), &mut outcome", "&content, true, &mut outcome"),
            ("a pass records its search only after an audit that passed, and keeps the erase owed without one",
             "position, prior.searched.max(searched),", "position, Some(position),"),
            ("a dropped issuer pays the search it owes with its settled disposal",
             "if erasure_step::owes_discharge(evidence.database_owes_a_root(issuer), unsearched) {", "if evidence.database_owes_a_root(issuer) {"),
            ("a pass asks what is left to search before it refuses an issuer without a root",
             "self.end_searches(issuer, inventory.keys().copied()).await", "Ok::<(), Anomaly>(())"),
            ("the living relatives of an ended issuer are taken over by its erases, and what the issuer owes is asked after that",
             "self.erase_among_relatives(issuer, inventory.keys().copied(), scope, members).await", "Ok::<(), Anomaly>(())"),
            ("the living relatives of an ended issuer are taken over by its erases, and what the issuer owes is asked after that",
             "            relatives?;\n", ""),
            ("no claim waits for the disposal of an ended issuer", "if issuer_ended { earlier.remove(issuer.as_bytes()); }", ""),
            ("an ended issuer is not judged clean by its birth", ".filter(|database| !issuer_ended || *database != issuer)", ""),
            ("an issuer without a root is read before the relatives that can read its files",
             "if !issuer_is_over(true, claims_closed, open_upload, roots) { return Ok(None); }", ""),
            ("an issuer without a root is read before the relatives that can read its files",
             "is_closed(self.storage.store().as_ref(), issuer, EndMark::Writers).await?", "true"),
            ("an issuer without a root is read before the relatives that can read its files",
             "Ok(_) | Err(crate::ImagesHeld::KeyLease)", "Ok(_)"),
            ("an issuer without a root is read before the relatives that can read its files",
             "Ok(_) | Err(crate::ImagesHeld::KeyLease)", "Ok(_) | Err(_)"),
            ("an issuer without a root is read before the relatives that can read its files",
             "self.images_through(issuer, issuer, position, now, &entry.units).await?",
             "self.images_through(issuer, issuer, 0, now, &entry.units).await?"),
            ("the relatives are read again after the last of them was judged",
             "ErasePlan::over(&self.storage).scope(issuer).await?.iter().map(Uuid::as_u128).collect()", "judged.iter().map(|judged| judged.database).collect()"),
            ("an issuer without a root is read before the relatives that can read its files",
             "if !self.ended(issuer).await? { return Ok(()); }", ""),
            ("the search result binds the progress write to the same issuer and position",
             "!evidence.covered.contains_key(&issuer) || !evidence.owes_search(issuer, position, &entry)", "!evidence.covered.contains_key(&issuer)"),
            ("the search result binds the progress write to the same issuer and position",
             "self.nothing_left_of(issuer, position, &entry, evidence).await?", "Some(BTreeSet::new())"),
            ("the relatives are read again after the last of them was judged",
             "judged.relative == Relative::Searched", "true"),
            ("a relative that resolved the erase counts by its own search",
             "Some(self.roots_left(database).await?)", "Some(false)"),
            ("a relative that resolved the erase counts by its own search",
             "if !settled && self.ended(database).await?", "if !settled"),
            ("a relative that resolved the erase counts by its own search",
             "by_own_entry(closes, records.evidence(database, at).await?.owes_search(database, at, &own))", "Relative::Searched"),
            ("a row that a relative still reads and no entry names ends no search",
             "by_shared_search(found).map_err(|count| self.found_unnamed(erased, count))?", "Relative::Searched"),
            ("a row that a relative still reads and no entry names ends no search",
             "None => None,\n                };\n                by_shared_search(found)", "None => Some(0),\n                };\n                by_shared_search(found)"),
            ("a root counts as left while a register or a listing names it",
             "retained.birth.is_some(), listed))", "false, listed))"),
            ("a root counts as left while a register or a listing names it",
             "retained.pending.len(), retained.birth.is_some(), listed))", "retained.pending.len(), retained.birth.is_some(), 0))"),
            ("archived retries resume closure and review without another rebuild",
             "if !self.settle_archived(&receipt, 0).await? {", "if false {"),
            ("archived retries resume closure and review without another rebuild",
             "if !evidence.reader_leases_expired(lower) {", "if false {"),
            ("archived retries resume closure and review without another rebuild",
             "current.reader_leases_expired(lower),", "true,"),
            ("archived retries resume closure and review without another rebuild",
             "self.review_images(member, issuer, position).await?;", ""),
            ("terminal admission reads the archive after complete registration",
             "archive.read(issuer, erased.position).await?.is_some()", "false"),
            ("a failed audit is recorded under its pass before the proposal is withdrawn",
             "ErasureIncident::AuditFailed { issuer, position, audit: audit.clone() }.raise(self.storage.incidents());", ""),
            ("archived retries resume closure and review without another rebuild",
             "current.audits.failures() == evidence.audits.failures()", "true"),
            ("the collector reads an archived receipt and publishes the retirement before deleting its entry",
             "let record = retirement::publish(store, domain, eligible).await?;\n        retirement::remove(store, objects, domain, issuer, position).await?;",
             "retirement::remove(store, objects, domain, issuer, position).await?;\n        let record = retirement::publish(store, domain, eligible).await?;"),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "dues.arm_after_erase(issuer, review, site.database)", "dues.arm_erase_collection(site.database)"),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "dues.arm_erase_collection(site.database).await?;", ""),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "adapter_step::audit_reporter(dues, pending)", "adapter_step::audit_reporter(dues, true)"),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "dues.arm_erase(issuer, site.database).await?;", ""),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "Some(purged) => purged,", "Some(_) => records.state(erased, &committed, held, |time| head.pins_before(time)).await?,"),
            ("a published receipt answers for the erase its ledger entry records",
             "if let Some(receipt) = &receipt { Self::check_entry(receipt, entry)?; }", ""),
            ("an audit that reaches a row after the receipt was published raises an incident",
             "&& archive.withdraw(issuer, position, entry).await?.is_some()", "&& false"),
            ("only a settled receipt is archived after durable review registration",
             "let pending = ErasureState::Pending {", "let pending = ErasureState::Purged {"),
            ("only a settled receipt is archived after durable review registration",
             "settlement_step::prepared_action(self.audit_owed(position).await)?", "settlement_step::Prepared::Publish"),
            ("only a settled receipt is archived after durable review registration",
             "settlement_step::Prepared::Withdraw => archive.withdraw", "settlement_step::Prepared::Withdraw => archive.publish"),
            ("only a settled receipt is archived after durable review registration",
             "if !receipt.is_settled() {", "if false {"),
            ("hosted status answers with the published receipt and arms its exact review before publication",
             "                let judged = records.debts(&committed).await?;\n                let live = records.state(erased, &committed, backups).await?;",
             "                let live = records.state(erased, &committed, backups).await?;\n                let judged = records.debts(&committed).await?;"),
            ("only a settled receipt is archived after durable review registration",
             "arm.await?;", ""),
            ("only a settled receipt is archived after durable review registration",
             "Ok(published.map_or(pending, purged))", "Ok(live)"),
            ("an early invitation completes publication before review",
             "if progress.evidence(issuer, position).await?.waits_for_audit() {", "if false {"),
            ("only a new archive claim advances the turn in the generation replacement",
             "*turn = turn.wrapping_add(1);", ""),
            ("a moved claim payload or stalled review keeps the item pending",
             "DueKind::AfterErase => {\n                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::NotYet) };",
             "DueKind::AfterErase => {\n                let Some(body) = timers.marker_body(claimed).await? else { return Ok(FireOutcome::Superseded) };"),
            ("a moved claim payload or stalled review keeps the item pending",
             ("() = self.monotonic.sleep(self.config.escalation_ceiling) => return Ok(FireOutcome::NotYet),\n"
              "                        result = self.fire_purpose(db()?, &review) => return result,"),
             ("() = self.monotonic.sleep(self.config.escalation_ceiling) => return Ok(FireOutcome::Done),\n"
              "                        result = self.fire_purpose(db()?, &review) => return result,")),
            ("archived retries resume closure and review without another rebuild",
             "crate::progress::prioritize_review(&mut missing, turn);", ""),
            ("archived retries resume closure and review without another rebuild",
             "if !followed? {", "if false {"),
            ("archived retries resume closure and review without another rebuild",
             "current.recovery_in_step.get(&digest) == evidence.recovery_in_step.get(&digest)", "true"),
            ("successful live archive review retains the exact timer through later losses",
             "FireOutcome::Later { at: now.saturating_add(ARCHIVE_REVIEW_MS) }", "FireOutcome::Done"),
            ("archived retries resume closure and review without another rebuild",
             "missing.into_iter().take(2)", "missing.into_iter().take(1)"),
            ("archived retries resume closure and review without another rebuild",
             "bijection_effects::join_all(arms).await", "bijection_effects::try_join_all(arms).await?"),
            ("archived retries resume closure and review without another rebuild",
             "current.frames_destroyed(*member)", "true"),
            ("archived retries resume closure and review without another rebuild",
             "lost == current_lost", "true"),
            ("disposal keeps its retirement membership from unlink through the settled receipt",
             "lineage::hold_disposing_child(store, parent, db_id).await?;", ""),
            ("disposal keeps its retirement membership from unlink through the settled receipt",
             "if let Some(parent) = parent && collection.release_disposed_child(parent, db_id, self.storage.object_retirement()).await? {",
             "if let Some(parent) = parent {"),
        ):
            self.check_rejected_replacements("erase-retirement", law, original, (mutant,))
        for law, original, mutant in (
            ("an unbounded member key lease blocks frame settlement",
             ".retired_key_leases(member).await?.holds_unbounded(now)",
             ".retired_key_leases(erase.0).await?.holds_unbounded(now)"),
            ("an unbounded member key lease blocks frame settlement",
             "let seen = SeenLog::read(log, member).await?;", "let seen = SeenLog::read(log, issuer).await?;"),
            ("an unbounded member key lease blocks frame settlement",
             "self.frames_through(member, seen,", "self.frames_through(issuer, seen,"),
            ("an unbounded member key lease blocks frame settlement",
             "return Ok(Err(FramesHeld::KeyLease));", "return Ok(through);"),
            ("frame retirement requires a covered bound and its destruction evidence",
             "bound(self.bounding_root(member, erase).await?, closed, covered)", "bound(None, closed, covered)"),
            ("the head of the retirement journal only moves up, and every erase up to it is retired",
             "    if !head_step::advances(observed.as_ref().map(|(head, _)| head.retirement), record) { return Err(invalid()); }\n", ""),
            ("the head of the retirement journal only moves up, and every erase up to it is retired",
             "Ok(head_step::reached(frontier(store, domain, issuer).await?, position))",
             "Ok(at(store, domain, issuer, position).await?.is_some())"),
            ("only the head can supply its own retirement and earlier positions require their own journal read",
             "head_step::Lookup::Earlier(at) => stored_record(store, domain, issuer, at).await,",
             "head_step::Lookup::Earlier(_) => Ok(None),"),
            ("only the head can supply its own retirement and earlier positions require their own journal read",
             "|| record.through != position {", "|| record.through < position {"),
            ("the historical basis is checked against the entire retired prefix",
             "if head_step::reached(frontier(store, domain, issuer).await?, basis)",
             "if at(store, domain, issuer, basis).await?.is_some()"),
            ("frame retirement requires a covered bound and its destruction evidence",
             "frames_destroyed(through, now, row)", "frames_destroyed(0, now, row)"),
            ("frame retirement requires a covered bound and its destruction evidence",
             "seen.through.is_some_and(|through| through > 0)", "false"),
            ("frame retirement requires a covered bound and its destruction evidence",
             "extent::closed_end(seen.state, through, lower, erased)", "extent::closed_end(seen.state, erased, lower, erased)"),
            ("a fork without a publication relies on its birth root for writer review",
             ".or_else(|| cut.live.last().copied())", ""),
            ("retirement rechecks family membership and the survival of the closed units",
             "erase_retirement_w50_step::check_unit_survival(closed.is_ok(), retiring.is_some())", "false"),
        ):
            self.check_rejected_replacements("erase-retirement", law, original, (mutant,))

    def test_physical_removal_by_unit_fingerprint_is_throttled_only_for_its_own_database_and_only_after_reprioritizing(self):
        shell = "erasure-removal"
        for law, original, mutants in (
            ('every observed unit enters the exact fingerprint set a Bloom hit is checked against (K11)',
             'if self.fingerprints.insert(fingerprint(&digest.0)) {',
             ('if self.fingerprints.len() > usize::MAX {',)),
            ('every observed unit enters the Bloom filter in front of the exact set (K11)',
             '        self.insert_filter(digest, memory)\n    }',
             ('        Ok(())\n    }',)),
            ('the evidence a segment finishes holds the set of units it observed (K11)',
             'set: UnitSet::of(self.fingerprints)',
             ('set: UnitSet::default()',)),
            ("a row's units are read from its put document only (K11)",
             'event.put_column(column) else {',
             ('event.put_column("other") else {',)),
            ('a unit set has one canonical encoding: it decodes only from its own encoding (K11)',
             'if !is_encoding(bytes, &set.encode()) { return Err(corrupt("it is not the encoding of the set it decodes to")); }',
             ('',)),
            ('unit set membership is exact (K11)',
             'pub fn contains(&self, fingerprint: u64) -> bool { self.0.binary_search(&fingerprint).is_ok() }',
             ('pub fn contains(&self, fingerprint: u64) -> bool { self.0.binary_search(&fingerprint).is_err() }', 'pub fn contains(&self, fingerprint: u64) -> bool { true }')),
            ('an empty set writes no object, since the Bloom filter beside it is then exact (K11)',
             "if !needs_sidecar(set.len()) { return Ok(None); }",
             ("",)),
            ('a fingerprint is the first eight bytes of the unit digest (K11)',
             'spec_u64_from_le_bytes(digest@.take(8))',
             ('spec_u64_from_le_bytes(digest@.skip(24))',)),
            ('a unit set is written with its file, never added to a live file by a derived publication (K11)',
             'if record.kind() != crate::artefact_kind::ENTITY_HISTORY.as_str()',
             ('if false', 'if record.kind() == crate::artefact_kind::ENTITY_HISTORY.as_str()')),
            ('an entry read records the legal deadline of each unit it closes (K11)',
             'erased.due_units(self.units.iter().copied(), self.removal_due());',
             ('',)),
            ('a closed unit keeps the earliest legal deadline of the erases that closed it (K11)',
             'note(&mut self.due, unit, erase_by, sooner);',
             ('note(&mut self.due, unit, erase_by, later);',)),
            ('a flushed file writes its exact unit set beside it (K11)',
             "objects.put_unit_set(store, reserved.unit_set, &evidence.set).await?;",
             ("None;",)),
            ('a flushed descriptor names its unit set (K11)',
             'unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64),\n        unit_set,',
             ('unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64),\n        unit_set: None,',
              'unit_count: None,\n        unit_set,')),
            ('a compaction output writes its exact unit set beside it (K11)',
             "rtdb_catalog::put_unit_set(&self.store, reserved.unit_set, &unit_set).await?;",
             ("None;",)),
            ('a compaction descriptor names its unit set (K11)',
             '                unit_set,\n                unit_count,',
             ('                unit_set: None,\n                unit_count,',)),
            ('a closed attachment loses its payload even without an exact report (X20)',
             'units.iter().any(|unit| masks.closes_in_memory(&unit.0))',
             ('units.iter().all(|unit| masks.closes_in_memory(&unit.0))',)),
            ('a closed attachment loses its payload even without an exact report (X20)',
             'Ok(read_op::operation(captured_mask(masks, table, header, read_event_units)?, header.op))',
             ('Ok(Some(EventOp::Put))',)),
            ('a committed closure examines the same attachment column used by storage evidence (X20)',
             "event_step::needs_columns(is_receipts_table(table), masks.has_closed_units())",
             ("event_step::needs_columns(is_receipts_table(table), false)", "event_step::needs_columns(false, masks.has_closed_units())")),
            ('either a receipt or a closed unit requires attachment columns',
             "    receipt || closures\n}", ("    receipt\n}", "    closures\n}")),
            ('the closed-unit predicate runs in every merge under a mask that closes a unit (X20)',
             'if let Some(mask) = &job.mask {',
             ('if let None = &job.mask {',)),
            ("a file's Bloom filter is read first, and a miss reads no exact set (K11)",
             'if !held_step::has_hit(held_by(file, None, due)) { return Ok(None); }',
             ('',)),
            ('a Bloom hit the exact set does not confirm triggers no rewrite (K11)',
             'set.map(|set| set.contains(unit_fingerprint(unit)))',
             ('None', 'set.map(|_| true)')),
            ('a file with no set is a candidate for every unit the filter hit (K11)',
             '|| set.map(|set| set.contains(unit_fingerprint(unit)))',
             ('|| Some(set.is_some_and(|set| set.contains(unit_fingerprint(unit))))',)),
            ('a file whose Bloom filter is absent rules out no unit (K11)',
             'file.may_contain_units([KeyId(*unit)])',
             ('Ok::<_, ()>(false)', 'file.may_contain_units([KeyId(*unit)]).or(Ok::<_, ()>(false))')),
            ('a purge receipt counts even a zero deadline as a hit (K11)',
             'held_step::has_hit(file_hit(file, &due, store, memory).await?)',
             ('file_hit(file, &due, store, memory).await?.is_some_and(|by| by > 0)',)),
            ('only the erases whose rewrite deadline falls in the window are collected (K11)',
             '.filter(|due| now.is_none_or(|now| self.policy.collected_in_window(Timestamp(due.erase_by), now))).collect();',
             ('.filter(|due| now.is_none_or(|now| { let _ = (due, now); true })).collect();',)),
            ('the projection runs rewrites earliest deadline first (K11)',
             'order.sort_by_key(|hit| (hit.rewrite_deadline, hit.erase_by));',
             ('order.sort_by_key(|hit| hit.bytes);',)),
            ("the projection judges each rewrite against its file's legal deadline (K11)",
             'erase_by: hit.erase_by.0 })',
             ('erase_by: i64::MAX })', 'erase_by: hit.rewrite_deadline.0 })')),
            ('a job that removes closed units ranks as an erasure, ahead of compaction (K11)',
             'if self.absorbs_erase.is_some() || self.purge.is_some() { JobRank::Erasure }',
             ('if self.absorbs_erase.is_some() { JobRank::Erasure }',)),
            ('removal jobs are offered earliest rewrite deadline first (K11)',
             'jobs.sort_by_key(|job| (job.rank(first.contains(&job.table)), job.purge.is_none(), job.purge));',
             ('jobs.sort_by_key(|job| job.rank(first.contains(&job.table)));',
              'jobs.sort_by_key(|job| (job.rank(first.contains(&job.table)), job.purge));',
              'jobs.sort_by_key(|job| (job.rank(first.contains(&job.table)), job.purge.is_none(), std::cmp::Reverse(job.purge)));')),
            ('a reprioritized removal offers only its own jobs (K11)',
             'if exclusive && jobs.iter().any(|job| job.purge.is_some()) {',
             ('if false && jobs.iter().any(|job| job.purge.is_some()) {', 'if jobs.iter().any(|job| job.purge.is_some()) {')),
            ('a tainted file is rewritten for its closed units only under the erase witness (K11)',
             ".filter(|file| may_be_rewritten(file.meta.level, taken.contains(&file.meta.object.name), file.tainted, witness.is_some()))",
             (".filter(|file| may_be_rewritten(file.meta.level, taken.contains(&file.meta.object.name), file.tainted, true))",)),
            ("a file in a compaction job inherits that job's removal deadline instead of a rewrite of its own (K11)",
             ("let taken = taken(&planned, &idle);\n"
              "            planned.extend(plan_purge_jobs("),
             (("let taken = BTreeSet::new();\n"
               "            planned.extend(plan_purge_jobs("),)),
            ('an evaluation takes its stage and its refused tables from the proved steps (K11)',
             'let after = stage_after(before, in_time, unread.is_empty());',
             ('let after = stage_after(before, in_time, true);', 'let after = stage_after(before, true, unread.is_empty());')),
            ('an evaluation takes its stage and its refused tables from the proved steps (K11)',
             'refused_alone(before, after, standing.refused.contains(*table), true)',
             ('refused_alone(before, after, false, true)',)),
            ("a database's standing is its own, never a sibling's (K11)",
             'Arc::clone(self.databases.lock().entry(database).or_default())',
             ('Arc::clone(self.databases.lock().entry(Uuid::nil()).or_default())',)),
            ('only the throttled stage refuses writes (K11)',
             'pub fn throttled(&self) -> bool { self.stage() == ErasureStage::Throttled }',
             ('pub fn throttled(&self) -> bool { self.stage() != ErasureStage::OnTrack }',)),
            ("a write is refused while the database's removal is throttled (K11)",
             'self.refuse_while_throttled()?;\n        let live = self.live.lock();',
             ('let live = self.live.lock();',)),
            ('a write to a table that the removal cannot read is refused before it is admitted (K11)',
             'if let Some(table) = self.behind.refuses(tables) {',
             ('if let Some(table) = self.behind.refuses(&[]) {',)),
            ("an erase is admitted whatever the removal's standing and however much it reads (K11)",
             'self.grow(&mut written, batch)?;\n        Ok(Admission { scope: Scope::Erasing { budget: Arc::clone(self), written }, ..Admission::read(&memory.overdraft())? })',
             ('self.grow(&mut written, batch)?;\n        self.refuse_while_throttled()?;\n        Ok(Admission { scope: Scope::Erasing { budget: Arc::clone(self), written }, ..Admission::read(&memory.overdraft())? })',
              'self.grow(&mut written, batch)?;\n        Ok(Admission { scope: Scope::Erasing { budget: Arc::clone(self), written }, ..Admission::read(memory)? })')),
            ('one overdraft at a time holds bytes beyond the memory of the node',
             'lent.upgrade().or_else(|| level.reserve_turn())',
             ('level.reserve_turn()', 'lent.upgrade()')),
            ('the reads of one erase have the same limit on every node',
             'self.overdraft_within(ERASE_READ_BYTES, Beyond::default())',
             ('self.overdraft_within(self.limit_bytes, Beyond::default())',)),
            ('the large pages of an erase have one limit on every node and use its turn',
             'node.overdraft_within(ERASE_PAGE_BYTES, Beyond { keeps_turn: true,',
             ('node.overdraft_within(usize::MAX, Beyond { keeps_turn: true,', 'node.overdraft_within(ERASE_PAGE_BYTES, Beyond { keeps_turn: false,')),
            ('a node has one turn beyond its memory',
             'Arc::clone(self.state.reserve.get_or_init(Arc::default))',
             ('Arc::default()',)),
            ('a replay that waited for its turn is refused nothing',
             'self.overdraft_within(usize::MAX, Beyond { keeps_turn: true, turn: Some(turn), ..Beyond::default() })',
             ('self.overdraft_within(ERASE_READ_BYTES, Beyond { keeps_turn: true, turn: Some(turn), ..Beyond::default() })',
              'self.overdraft_within(usize::MAX, Beyond { keeps_turn: false, turn: Some(turn), ..Beyond::default() })')),
            ('an overdraft gives its turn back with its excess',
             'overdraft::repay(balance, bytes, turn, *keeps_turn)',
             ('overdraft::repay(balance, bytes, turn, true)',)),
            ('an erase without unpublished room flushes in its own turn and is decided again',
             'if Box::pin(async { database.flush_writer().flush().await }).await.is_ok() {\n                        resolved = Box::pin(database.apply_serial_transaction(',
             ('if false {\n                        resolved = Box::pin(database.apply_serial_transaction(',)),
            ('an erase that reads too much is answered as a fault of the server, with an incident',
             'if let Some(refused) = self.erase_over_memory(&error) { return Err(refused); }',
             ('',)),
            ('an overdraft pays its excess before it gives room back',
             'overdraft::repay(balance, bytes, turn, *keeps_turn)',
             ('0', 'overdraft::repay(balance, 0, turn, *keeps_turn)')),
            ("the throttle's refusal is Busy erasure-behind (K11)",
             'pub const ERASURE_BEHIND: Code = public::ERASURE_BEHIND.named("rtdb/erasure-behind");',
             ('pub const ERASURE_BEHIND: Code = Code::new("rtdb/erasure-behind", Kind::Fault(FaultKind::Internal));',
              'pub const ERASURE_BEHIND: Code = public::ERASURE_BEHIND.named("rtdb/renamed");',
              'pub const ERASURE_BEHIND: Code = Code::new("rtdb/erasure-behind", Kind::Busy(BusyKind::Busy));')),
            ('a request that erases is never throttled, whether or not it also writes (K11)',
             'if request.uses_erasure() { Self::Never } else { Self::Always }',
             ('if request.uses_erasure() { Self::Always } else { Self::Never }', 'Self::Always',
              'if request.adapter_submit().is_some_and(|(_, typed)| typed.erases()) { Self::Never } else { Self::Always }')),
            ('a write is admitted against the tables that it names (K11)',
             'self.database.write_state.unpublished.admit_into(&tables, bytes, max_l0)',
             ('self.database.write_state.unpublished.admit(bytes, max_l0)', 'self.database.write_state.unpublished.admit_into(&[], bytes, max_l0)')),
            ('a never-throttled admission reaches the erasing gate (K11)',
             'Throttle::Never => self.database.write_state.unpublished.admit_erasing(bytes, &self.database.options.memory),',
             ('Throttle::Never => self.database.write_state.unpublished.admit(bytes, 0),',)),
            ('a family erase resolution waits neither for the removal throttle nor for room under the unpublished limit nor for memory (K11)',
             'Admission::read(&self.database.options.memory.overdraft())\n    }',
             ('Admission::read(&self.database.options.memory.scope())\n    }',
              'self.reserve_unpublished(std::iter::empty(), 0, Throttle::Never)\n    }',
              'self.reserve_unpublished(std::iter::empty(), 0, Throttle::Always)\n    }')),
            ("a database's budget is throttled by its own standing alone (K11)",
             'UnpublishedBudget::behind(options.limits, options.reclaim.erasure_behind(options.database))?',
             ('UnpublishedBudget::behind(options.limits, options.reclaim.erasure_behind(uuid::Uuid::nil()))?', 'UnpublishedBudget::new(options.limits)?')),
            ('the throttle is judged by the earliest-deadline-first projection of the rewrites owed (K11)',
             'let in_time = hits.finish_within(witnessed?, policy);',
             ('let in_time = true;',)),
            ("only a reprioritized removal withholds the database's other jobs (K11)",
             '(scan.hits, behind.reprioritized())',
             ('(scan.hits, true)', '(scan.hits, behind.throttled())')),
            ('a planning round evaluates the removal once, and a pruning round never does (K11)',
             'self.plan_compactions(db_id, root, |job| job.certifies_pruning, false).await',
             ('self.plan_compactions(db_id, root, |job| job.certifies_pruning, true).await',)),
            ('the legal deadline of an erase is its stamp armed by the one rule under the stated legal bound, refused past the range (K11, G3)',
             'crate::lapse::arm(system_time, bound)',
             ('crate::lapse::arm(system_time, LEGAL_ERASURE_BOUND)',
              'Some(Timestamp(system_time.0.saturating_add(i64::try_from(bound.as_micros()).unwrap_or(i64::MAX))))')),
            ("a regime's bounds must fit inside its legal bound (K11)",
             'window.as_nanos(), legal_bound.as_nanos(), rewrite_throughput,',
             ('window.as_nanos(), Duration::MAX.as_nanos(), rewrite_throughput,',)),
            ("the removal job runs under the deployment's stated legal bound (K11)",
             '.with_bounds(settings.legal_erasure_bound, settings.erase_rewrite_bound, settings.erase_window, settings.erase_rewrite_throughput)',
             ('.with_bounds(rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, settings.erase_rewrite_bound, settings.erase_window, settings.erase_rewrite_throughput)',)),
            ("the node's jobs share the registry its writers' admission reads (K11)",
             'Arc::clone(collection.erasure_behind_registry())',
             ('Arc::default()',)),
            ('the legal erasure bound is read from the domain storage settings (K11)',
             'let legal_erasure_bound = duration(&mut fields, "legalErasureBound", LEGAL_ERASURE_BOUND_SECS)?;',
             ('let legal_erasure_bound = Duration::from_secs(LEGAL_ERASURE_BOUND_SECS);',)),
            ("a domain's writers read the standing its removal job writes, by database (K11)",
             'self.reach.behind().of(database)',
             ('self.reach.behind().of(Uuid::nil())', 'Arc::default()')),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_legacy_redaction_uses_the_authenticated_input_row_address(self):
        shell = "erasure-removal"
        origin_law = "redaction and mixed compaction use the same origin derivation"
        for law, original, mutants in (
            (origin_law, 'if self.position.is_none() && self.origin.is_none() {',
             ('if self.position.is_none() {', 'if false {')),
            (origin_law, '.chain_update(data_digest)', ('.chain_update([0; 32])',)),
            (origin_law, '.chain_update((page as u64).to_be_bytes())', ('',)),
            (origin_law, '.chain_update((self.row as u64).to_be_bytes())', ('',)),
            ('a redaction origin uses the authenticated input digest and the original page',
             'data_digest: input.data_digest()', ('data_digest: metadata_object.sha256',)),
            ('compaction opens sealed inputs or authenticated page views as recorded by the catalog',
             "PrimaryData::cached(&self.store, &data_key, data_object.as_ref(), spill,",
             ("PrimaryData::cached(&self.store, &data_key, Some(&ExpectedObject { sha256: input.data_digest(), length: Some(data_size) }), spill,",)),
            ('compaction opens sealed inputs or authenticated page views as recorded by the catalog',
             'PrimaryData::cached(&self.store, &data_key, data_object.as_ref(), spill,',
             ('PrimaryData::cached(&self.store, &data_key, Some(&ExpectedObject { sha256: input.data_digest(), length: Some(data_size) }), spill,',)),
            ('a redaction origin uses the authenticated input digest and the original page',
             'event, input.data_digest, page, |event|', ('event, input.data_digest, row, |event|',)),
            ('mixed output admits origins and encodes every page with the chosen position layout',
             'self.include_origins |= self.positions == EventPositionLayout::Mixed\n            || (masks_closed_units && self.positions == EventPositionLayout::Unpositioned);', ('',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_compaction_carries_index_survivors_to_the_requested_page(self):
        law = 'a redaction origin uses the authenticated input digest and the original page'
        for original, mutant in (
            ('let survivors = self.index_survivors(job, basis, cancellation).await?;', 'let survivors = None;'),
            ('rebuild.as_ref(), survivors.as_ref(), cancellation', 'rebuild.as_ref(), None, cancellation'),
            ('survivors: survivors.cloned(),', 'survivors: None,'),
            ('let survivors = run.survivors.clone();', 'let survivors = None;'),
            ('let input = readers.get_mut(page.segment)', 'let input = readers.get_mut(0)'),
            ('indexed, survivors.as_deref(), &mut charges', 'indexed, None, &mut charges'),
            ('self.unmasked_rows(job, input, page, events, survivors, tally)',
             'self.unmasked_rows(job, input, page, events, None, tally)'),
        ):
            self.check_rejected_replacements('erasure-removal', law, original, (mutant,))

    def test_mixed_position_compaction_retains_both_layouts(self):
        shell = "erasure-removal"
        self.check_forbidden_replacements(shell, 'a mixed-position merge must not refuse on layout alone',
            'let tasks = planner::plan(&metadata, &job.part)?;', (
                'if positions == EventPositionLayout::Mixed {\n'
                '    return Err(crate::invalid("Positioned history cannot mix with unpositioned primary pages"));\n'
                '}\n'
                'let tasks = planner::plan(&metadata, &job.part)?;',
            ))
        for law, original, mutant in (
            ('mixed compaction selects a mixed position layout when input layouts differ',
             'Some(_) => EventPositionLayout::Mixed,', 'Some(_) => EventPositionLayout::Positioned,'),
            ('mixed compaction derives an origin for each retained identity-less event',
             'event.identify_legacy(input.data_digest, page);', 'event.identify_legacy(input.data_digest, 0);'),
            ('mixed output admits origins and encodes every page with the chosen position layout',
             'self.redacted_leg, Some(self.positions), memory)?;', 'self.redacted_leg, None, memory)?;'),
            ('the mixed layout uses nullable positions and survives later compaction',
             'Ok(field) if field.is_nullable() => Self::Mixed,', ''),
            ('mixed pages store original positions and encode absent positions as nulls',
             'None if layout == EventPositionLayout::Mixed => column.append_null(),', ''),
            ('both event readers decode null positions as absent',
             '.filter(|positions| positions.is_valid(row))', ''),
            ('both event readers decode null positions as absent',
             "column.filter(|positions| positions.is_valid(row)).map(|positions| {", "column.map(|positions| {"),
            ('a mixed row with an absent position requires an origin on read and write',
             '!page_rules::is_identified(positions.is_valid(row), origins.is_valid(row))', 'false'),
            ('a mixed row with an absent position requires an origin on read and write',
             'if positions == Some(EventPositionLayout::Mixed) && !page_rules::is_identified(header.position.is_some(), event.origin().is_some()) {', 'if false {'),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_erasure_deadlines_state_the_configured_bound_and_are_judged_on_witnessed_time(self):
        shell = "erasure-removal"
        for law, original, mutants in (
            ("the removal job's windows and projection are judged on keeper-witnessed time through the effects port (K11, X20)",
             'let witnessed = time.witnessed_lower(database).await;',
             ('let witnessed = Some(rtdb_value::timestamp::Timestamp::MAX);',)),
            ("a merge carries no unmaintained section past a closed unit (K11)",
             'routers.contains(&key.identity), closes, rtdb_index::occupancy::is_occupancy(key),',
             ('routers.contains(&key.identity), false, rtdb_index::occupancy::is_occupancy(key),',)),
            ("a carried section names no erased version",
             'Some(mask) => unerased(&section, key, mask)?,', ('Some(_) => section,',)),
            ("with no keeper witness every closed unit is due, and the window is judged on the same witness (K11, X20)",
             '.scan(catalog, erased, &self.store, &self.memory, witnessed).await;',
             ('.scan(catalog, erased, &self.store, &self.memory, Some(rtdb_value::timestamp::Timestamp::MIN)).await;',)),
            ("an erase's receipt states the deadline of the bound its decision ran under, refused past the range (K11, G3)",
             '.then(|| crate::time_window::erase_by(cut.system_time, legal_erasure_bound)).transpose()?,',
             ('.then(|| crate::time_window::erase_by(cut.system_time, rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND)).transpose()?,',)),
            ("a family resolution's receipt states the deadline of the bound its decision ran under, refused past the range (K11, G3)",
             'let erase_by = crate::time_window::erase_by(cut.system_time, legal_erasure_bound)?;',
             ('let erase_by = crate::time_window::erase_by(cut.system_time, std::time::Duration::ZERO)?;',)),
            ("a family resolution's receipt states the deadline of the bound its decision ran under, refused past the range (K11, G3)",
             'cut.system_time.0, erase_by.0, masks.family_due(issuer, erased_at).map(|due| due.0), first,',
             ('cut.system_time.0, erase_by.0, None, first,',
              'cut.system_time.0, erase_by.0, masks.family_due(issuer, erased_at).map(|due| due.0), None,',
              'cut.system_time.0, erase_by.0, None, None,',
              'now.0, erase_by.0, masks.family_due(issuer, erased_at).map(|due| due.0), first,')),
            ("a family resolution's receipt states the deadline of the bound its decision ran under, refused past the range (K11, G3)",
             'masks.resolution_parts(issuer, erased_at).map(|first| first.erase_by.0)',
             ('masks.resolution_parts(issuer, position).map(|first| first.erase_by.0)',)),
            ("a follower holds no configuration: it checks that an erase's stated deadline lies at or after its commit, and never recomputes it (K11)",
             'receipt.erasure.map(|deadline| deadline.0), records_erasure, receipt.system_time.0,',
             ('None, records_erasure, receipt.system_time.0,',)),
            ("a follower holds no configuration: it checks that an erase's stated deadline lies at or after its commit, and never recomputes it (K11)",
             'receipt.erasure.map(|deadline| deadline.0), records_erasure, receipt.system_time.0,',
             ('receipt.erasure.map(|deadline| deadline.0), true, receipt.system_time.0,',)),
            ("a marker-only unit closure also records an erase deadline (K11)",
             'self.is_erase() || self.marks_a_closure()',
             ('self.is_erase()',)),
            ('a decision stamps the bound of the state it decides over, which the writer sets from its configuration (K11)',
             'context.write.legal_erasure_bound = state.legal_erasure_bound();',
             ('',)),
            ('a speculative decision stamps the bound of the durable state it speculates over (K11)',
             'context.write.legal_erasure_bound = self.durable.legal_erasure_bound();',
             ('',)),
            ("a database's decisions stamp its configured legal erasure bound (K11)",
             'TransactState::captured(state)?.with_legal_erasure_bound(self.database.options.legal_erasure_bound);',
             ('TransactState::captured(state)?;',)),
            ("an erase's ledger entry holds the deadline its receipt stated, with its admission time, whatever bound a later erase runs under (K11)",
             'self.open.after(head.basis.position(), head.system_time.0, erase_by.0, INFLIGHT)',
             ('self.open.after(head.basis.position(), head.system_time.0, rtdb_domain::erasure_time::legal_erase_by(head.system_time).0, INFLIGHT)',)),
            ("a staged erase records the deadline its record's receipt stated (K11)",
             'Effect::FamilyErase { .. } | Effect::RowsOwed { .. } => meta = meta.record_erase(erase_by()?)?,',
             ('Effect::FamilyErase { .. } | Effect::RowsOwed { .. } => meta = meta.record_erase(rtdb_domain::erasure_time::legal_erase_by(cut.system_time))?,',)),
            ("the node's databases decide under the deployment's stated legal erasure bound (K11)",
             'EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?, settings.legal_erasure_bound,',
             ('EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?, rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND,',)),
            ("the removal job is judged on the keepers' witness of its pool, never this node's clock (K11, X20)",
             'Arc::new(rtdb_writer::erasure_time::ErasureTime(own_log.log.clone())),',
             ('Arc::clone(&settings.wall),',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for original, mutant in (
            ('let witnessed = time.witnessed_lower(database).await;',
             'let wall = rtdb_effects::system::wall(); let clock = wall; let _ = clock.now();\n        let witnessed = time.witnessed_lower(database).await;'),
            ('let witnessed = time.witnessed_lower(database).await;',
             'let witnessed = Some(self.stage_clock.read());'),
            ("pub fn finish_within(&self, now: Timestamp, policy: &ErasurePolicy) -> bool {",
             ("pub fn finish_within(&self, now: Timestamp, policy: &ErasurePolicy) -> bool {\n"
              "        let _ = std::time::SystemTime::now();")),
            ('pub fn evaluate(&self, in_time: bool, unread: &BTreeSet<TableRef>) -> ErasureStep {',
             'pub fn evaluate(&self, in_time: bool, unread: &BTreeSet<TableRef>) -> ErasureStep {\n        let _ = std::time::Instant::now();'),
            ('pub fn throttled(&self) -> bool { self.behind.throttled() }',
             'pub fn throttled(&self) -> bool { let _ = std::time::SystemTime::now(); self.behind.throttled() }'),
        ):
            self.check_forbidden_replacements(shell, 'erasure deadlines and the throttle read no wall clock (K11, X20)', original, (mutant,))
        for path_original, mutant in (
            ('let erase_by = crate::time_window::erase_by(cut.system_time, legal_erasure_bound)?;',
             'let erase_by = rtdb_domain::erasure_time::legal_erase_by(cut.system_time).unwrap();'),
        ):
            self.check_forbidden_replacements(shell, "an erase's receipt and ledger entry never carry the default bound where a configured one is in force (K11)", path_original, (mutant,))

    def test_a_read_opens_its_masks_from_marks_that_it_reads_afresh(self):
        for law, original, mutants in (
            ("a refresh reads every mark of the chain and keeps only a held ledger that reaches it",
             "MarkSource::Register => marks.fresh(*db).await?,", ("MarkSource::Register => marks.leased(*db).await?,",)),
            ("a refresh reads every mark of the chain and keeps only a held ledger that reaches it",
             "MarkSource::Own => marks.read(*db).await?,", ("MarkSource::Own => continue,",)),
            ("a refresh reads every mark of the chain and keeps only a held ledger that reaches it",
             "&& is_held(ledger.newest(), mark.erase, retired)", ("",)),
            ("a fresh mark is read from the register and never from the lease",
             "        let started = self.clock.now();\n        let mark = self.read(db).await?;",
             ("        let started = self.clock.now();\n        let mark = self.leased(db).await?;",)),
            ("a live snapshot reads the mark of its whole chain afresh for each read",
             "snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh)",
             ("snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased)",
              "snapshot.erasures.refresh(async { Ok(chain.await?[..1].to_vec()) }, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh)",)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, mutants)

    def test_an_erase_is_acknowledged_only_before_its_deadline_less_the_delivery_margin(self):
        shell = "captured-erasure"
        for law, original, mutants in (
            ("an erase is acknowledged only strictly before its deadline less the delivery margin",
             "if lapse::before_reserve(t_e, self.recorded_micros(), Self::MARGIN_MICROS, witnessed_upper) { return Ok(()); }",
             ("if lapse::before_reserve(t_e, self.recorded_micros(), 0, witnessed_upper) { return Ok(()); }",
              "if lapse::before(self.deadline(t_e), witnessed_upper) { return Ok(()); }",)),
            ("the acknowledgement keeps the whole delivery margin of the recorded bound",
             "const MARGIN_MICROS: u64 = Self::DELIVERY_MARGIN.as_micros() as u64;",
             ("const MARGIN_MICROS: u64 = 0;",)),
            ("the acknowledgement keeps the whole delivery margin of the recorded bound",
             "bound_step::recorded_budget(self.0.as_micros())", ("bound_step::bounded_micros(self.0.as_micros())",)),
            ("an unrepresentable recorded budget leaves no delivery time",
             "if duration <= u64::MAX as u128 { duration as u64 } else { 0 }",
             ("if duration <= u64::MAX as u128 { duration as u64 } else { u64::MAX }",)),
            ("the acknowledgement check judges the recorded entry on a fresh keeper round",
             'inflight.require_acknowledged(entry.t_e, rtdb_domain::lapse::WitnessedUpper::from_widened(now.upper())',
             ('inflight.require_acknowledged(entry.t_e, rtdb_domain::lapse::WitnessedUpper::from_widened(now.lower())',)),
            ("a check behind an applied erase fails only with an unknown outcome",
             "async fn require_told(&self, position: u64) -> AfterApply<()> {",
             ("async fn require_told(&self, position: u64) -> Result<()> {",)),
            ("a fresh erase that stands fails only with an unknown outcome",
             "acknowledge_serial_erase(&mut self, receipt: &Answer) -> AfterApply<()> {", ("acknowledge_serial_erase(&mut self, receipt: &Answer) -> Result<()> {",)),
            ("a replayed erase receipt is checked again",
             "async fn finish_transaction_replay(&mut self, receipt: Answer) -> AfterApply<SerialReceipt> {",
             ("async fn finish_transaction_replay(&mut self, receipt: Answer) -> Result<SerialReceipt> {",
              "async fn finish_transaction_replay(&mut self, receipt: Answer) -> AfterApply<SerialReceipt> {\n        return Ok(SerialReceipt { receipt, new_position: None });")),
            ("a router erase that stands is finished behind its apply",
             "if erases { Box::pin(self.finish_applied_erase()).await?; }",
             ("if erases { Box::pin(self.database.erasure_work().finish_owed_erasure()).await?; }", "")),
            ("a failure behind an applied write is marked before it leaves",
             "Self(failed.with_prior_use_unknown())", ("Self(failed)",)),
            ("a fresh erase is checked after its ledger refresh and before its receipt",
             "        self.erasure().require_acknowledgeable(receipt.position()).await?;\n        Ok(())",
             ("        \n        Ok(())",)),
            ("the time a held read may stay unjudged fits inside the acknowledgement's delivery margin",
             "HeldJudgement::UNJUDGED.as_micros() * 3 <= EraseInflight::DELIVERY_MARGIN.as_micros() * 2",
             ("HeldJudgement::UNJUDGED.as_micros() < EraseInflight::MIN.as_micros()",)),
            ("the relay rounds both parts of the measured duration",
             "step::counted_us(counted.as_secs(), counted.subsec_nanos())",
             ("step::counted_us(counted.as_secs(), 0)", "step::counted_us(0, counted.subsec_nanos())")),
            ("the hop reserves a millisecond before rate conversion",
             "step::deliverable_us(true_us, HOST_SLOWEST_RATE_PPM)", ("Some(true_us)", "step::deliverable_us(true_us, 0)")),
            ("the public count preserves the converted duration including zero",
             "available_us(true_us).map(Duration::from_micros)",
             ("available_us(true_us).map(Duration::from_nanos)", "step::positive(available_us(true_us)?).map(Duration::from_micros)")),
            ("the relay release counts only a positive joint margin",
             "witness.release_margin_us(elapsed_bound_us(counted)?, fence_us)?",
             ("witness.left_us(elapsed_bound_us(counted)?)?", "witness.release_margin_us(0, fence_us)?")),
            ("the relay release counts only a positive joint margin",
             "step::positive(available_us(joint)?)", ("available_us(joint)", "step::positive(joint)")),
            ("a relay hop judges the carried keeper witness and counts only the time left within it at the slowest clock rate",
             "let remaining = witness.left_us(elapsed_bound_us(counted)?)?;",
             ("let remaining = witness.left_us(0)?;", "let remaining = elapsed_bound_us(counted)?;")),
            ("a relay hop judges the carried keeper witness and counts only the time left within it at the slowest clock rate",
             "step::positive(available_us(remaining)?)", ("available_us(remaining)", "step::positive(remaining)")),
            ("a relay hop carries the witness forward by the most true time its count can stand for",
             "crate::lapse::elapsed_ceiling_us(micros_up(counted), HOST_SLOWEST_RATE_PPM)",
             ("Some(micros_up(counted))",)),
            ("the relay uses the shared host rate",
             "pub use crate::lapse::HOST_SLOWEST_RATE_PPM;", ("pub const HOST_SLOWEST_RATE_PPM: u32 = 0;",)),
            ("the slowest clock rate X-5 admits is just under two thirds of true time",
             "pub const HOST_SLOWEST_RATE_PPM: u32 = 333_334;",
             ("pub const HOST_SLOWEST_RATE_PPM: u32 = 0;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_hosted_purge_stays_behind_the_family_masking_mark(self):
        shell = "captured-erasure"
        mark = "let mark = self.read(issuer).await?;"
        listing = "let (retired, positions) = retained_positions(store, &self.domain, issuer).await?;"
        for law, original, mutations in (
            ("physical purge captures a masking mark before selecting the committed prefix",
             f"{mark}\n        {listing}", (f"{listing}\n        {mark}",)),
            ("physical purge captures a masking mark before selecting the committed prefix",
             "let positions = committed_prefix(positions, issuer, mark, retired)?;", ("",)),
            ("the cell's purge takes the same masking register as hosted admission",
             ".with_masking_marks(floor.masking_marks().cloned())", ("",)),
            ("the purge keeps a due while a prepared suffix awaits publication",
             "Ok(_) if prepared => Err", ("Ok(_) if false => Err",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutations)

    def test_a_signed_read_applies_the_original_versions_committed_unit_mask(self):
        shell = "captured-erasure"
        for law, original, mutants in (
            ("a signed read carries the attachment mask into the returned sections",
             "let mask = section_mask(snapshot, storage, &key.table, &files, &sections, cut, repair.memory, &mut memory).await?;",
             ("let mask = EraseMask::for_sections(&sections, |version| hidden(erased, &key.table, &files, version));",)),
            ("both signs nominate their exact version and both are hidden by one unit match",
             "entry.at <= cut && !mask.hides(&entry.version) && versions.insert(entry.version)",
             ("entry.sign == Sign::Plus && entry.at <= cut && versions.insert(entry.version)",)),
            ("both signs nominate their exact version and both are hidden by one unit match",
             "stored_event_slot(erased, table, &event).is_some()",
             ("erased.table(table).is_some()",)),
            ("the signed mask checks live rows and matching original file versions under the fork cap",
             "if trie.hides(&event.header()) { Ok(()) } else { observe(event) }",
             ("observe(event)",)),
            ("the signed mask checks live rows and matching original file versions under the fork cap",
             "if !trie.may_contain_units(table, erased.closed_units().map(rtdb_storage_encoding::key_id::KeyId))? { continue; }",
             ("if trie.may_contain_units(table, erased.closed_units().map(rtdb_storage_encoding::key_id::KeyId))? { continue; }",)),
            ("published epochs cannot substitute for sections when they lack the unit or historical mask",
             "step::inherited_mask_blocks(erasures.has_inherited_unit_masks(), crate::erasure::unit_mask_columns(erasures, &key.table).len())",
             ("false",)),
            ("published epochs cannot substitute for sections when they lack the unit or historical mask",
             "table.exact().any(|(_, _, (time, version))| step::erase_after(time.0, version, system_time.0, at.0))",
             ("false",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_frozen_flush_masks_attached_unit_rows_and_their_entries(self):
        shell = "captured-erasure"
        for law, original, mutation in (
            ("a flush examines stored attachments even when its table has no coordinate mask",
             "unit_mask_columns(erased, table).iter().any(|&column| live.column_types.contains_key(column))", "false"),
            ("a flush examines stored attachments even when its table has no coordinate mask",
             "TableMask::CheckDeletes if !live.carries_delete_units() => continue,", "TableMask::CheckDeletes => continue,"),
            ("a frozen row uses the shared mask to redact an attachment match and remove its entries",
             "masked_row(page_event_mask(erased, &self.table, &event, memory)?, deletes, carries)", "masked_row(EventMask::Retain, deletes, carries)"),
            ("a frozen row's index entries are removed where the shared mask hides the version",
             "index_step::section_version_hidden(hidden, tombstoned)", "hidden"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutation,))

    def test_decoded_row_masks_keep_the_closed_units_temporal_overlay(self):
        shell = "captured-erasure"
        for law, original, mutation in (
            ("decoded and encoded row masks match any attached unit by digest",
             "units.iter().any(|unit| masks.closes_in_memory(&unit.0))", "units.iter().all(|unit| masks.closes_in_memory(&unit.0))"),
            ("decoded and encoded row masks match any attached unit by digest",
             "units.iter().any(|unit| masks.closes_dependency(&unit.0, recorded))",
             "units.iter().all(|unit| masks.closes_dependency(&unit.0, recorded))"),
            ("an attachment-only match redacts after checking the exact event coordinate",
             "read_op::Attachments::Columns => attached_unit_closed(columns)?,", "read_op::Attachments::Columns => false,"),
            ("decoded and encoded row masks match any attached unit by digest",
             "Ok(read_op::attachment_closed(read))", "Ok(read.unwrap_or(false))"),
            ("decoded and encoded row masks match any attached unit by digest",
             "rtdb_catalog::attachment_digests(columns, cells.get(*column))",
             "rtdb_catalog::attachment_digests(columns, None)"),
            ("an attachment-only match redacts after checking the exact event coordinate",
             "Ok(EventMask::of(header.op, slot, closed))", "Ok(EventMask::of(header.op, None, closed))"),
            ("an exact tombstone keeps the original valid slice and discards the payload",
             "read_op::stored_operation(mask, event.operation, StoredOperation::DELETE, StoredOperation::Redacted)?",
             "event.operation"),
            ("an exact tombstone keeps the original valid slice and discards the payload",
             "read_op::feed_name(named, masked.entity_key)", "masked.entity_key"),
            ("the retained batch feed keeps a masked delete as a payload-free delete",
             "rtdb_fold_persisted::erasure::masked_stored_event(erased, &table, event)", "Some(event)"),
            ("projected histories read needed unit attachments and return the requested projection",
             ("let source_columns = with_units.as_deref().or(put_columns);\n"
              "        let materialized"), ("let source_columns = put_columns;\n"
                                                                             "        let materialized")),
            ("projected histories read needed unit attachments and return the requested projection",
             ("for column in &extra { let _ = cells.remove(*column); }\n"
              "                }\n"
              "                event\n"), ("for column in &extra {  }\n"
                                          "                }\n"
                                          "                event\n")),
            ("a row that a read or a rebuild judges is masked by its erasures first",
             "masked_stored_event(erased, table, event).ok_or(RebuildReason::Masked)?;", "event;"),
            ("SQL fetches masked attachments and uses the shared operation before temporal resolution",
             "columns.push(column.to_owned());", ""),
            ("SQL fetches masked attachments and uses the shared operation before temporal resolution",
             "                erasure_units_of(table, &event, self.read.evaluator.memory())", "                Ok(Vec::new())"),
            ("a tombstone stops older images without returning a value",
             "gone: slot == Some(Slot::Erased) || self.covers(event)", "gone: slot.is_some() || self.covers(event)"),
            ("a tombstone stops older images without returning a value",
             "shown.then_some(edit.image)", "Some(edit.image)"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutation,))

    def test_compaction_persists_the_same_closed_unit_redaction_as_reads(self):
        for shell, law, original, mutation in (
            ("captured-erasure", "the shared encoded mask emits redacted for attachment matches",
             "Ok(read_op::operation(captured_mask(masks, table, header, read_event_units)?, header.op))", "Ok(Some(EventOp::Delete))"),
            ("held-image-erasure", "the shared mask redacts the original page coordinate with the captured attachment selection",
             "EventMask::Redact => event.redact(data_digest, page),",
             "EventMask::Redact => event.mask_as(EventOp::Delete),"),
            ("captured-erasure", "redactions require their original position or origin and a nonempty slice",
             "!page_rules::may_stand(op_leg(op), position.is_some(), origin.is_some(), valid.is_empty())",
             "valid.is_empty()"),
            ("captured-erasure", "redactions require their original position or origin and a nonempty slice",
             "!page_rules::may_stand(op_leg(op), position.is_some(), origin.is_some(), valid.is_empty())",
             "(origin.is_none() && position.is_none())"),
            ("captured-erasure", "a redacted row can be disclosed only with table-wide row authority",
             "read_op::told(op, access == RowAccess::All)", "read_op::told(op, true)"),
            ("captured-erasure", "a redacted row can be disclosed only with table-wide row authority",
             "read_op::told(op, access == RowAccess::All)", "op"),
            ("captured-erasure", "a restricted stored projection discloses a redaction as a payload-free delete",
             "access == RowAccess::All, &mut event.operation", "true, &mut event.operation"),
            ("captured-erasure", "a stored delete checks its own units in memory",
             "units.iter().any(|unit| masks.closes_in_memory(&KeyId::of(unit).0))", "false"),
            ("captured-erasure", "header visibility uses the captured event slot",
             "debug_assert_eq!(header.op, EventOp::Put);\n    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));\n    read_op::slot(mask).is_some()",
             "debug_assert_eq!(header.op, EventOp::Put);\n    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));\n    read_op::slot(mask).is_none()"),
            ("captured-erasure", "unmasked live put visibility uses the captured event slot",
             "debug_assert!(unit_mask_columns(masks, table).is_empty());\n    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));\n    read_op::slot(mask).is_some()",
             "debug_assert!(unit_mask_columns(masks, table).is_empty());\n    let Ok(mask) = event_mask::<std::convert::Infallible>(masks, table, header, |_| Ok(false));\n    read_op::slot(mask).is_none()"),
            ("captured-erasure", "a version lookup uses the complete stored coordinate",
             "Timestamp(version.system_from), version.version, version.ordinal", "Timestamp(version.system_from), version.version, 0"),
            ("captured-erasure", "SQL preserves redaction coverage under a restricted row scope",
             'project_read_op(op, self.visibility.row_access())', "op"),
            ("captured-erasure", "point projection preserves all events and changes their disclosure in place",
             "crate::erasure::project_read_event(event, access);", ""),
            ("captured-erasure", "ordered history projects after applying the mask and before returning the slice",
             "rtdb_fold_persisted::erasure::project_read_event(&mut event, access);", ""),
            ("captured-erasure", "typed row versions resolve the ordered projection under their admitted access",
             "Result<Option<TypedPut>> + Send + Sync + 'a {\n    move |event| {\n        if !access.is_allowed() {",
             "Result<Option<TypedPut>> + Send + Sync + 'a {\n    move |event| {\n        if false {"),
            ("captured-erasure", "columnar row versions resolve the ordered projection under their admitted access",
             "Result<Option<ColumnarPut>> + Send + Sync + 'a {\n"
             '    move |event| {\n'
             '        if !access.is_allowed() {',
             "Result<Option<ColumnarPut>> + Send + Sync + 'a {\n    move |event| {\n        if false {"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "commit: RowCommit { at, newest_erase: erases.newest, discloses: disclose_redaction },",
             "commit: RowCommit { at, newest_erase: erases.newest, discloses: true },"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "version.commit.replaced_hidden(matches!(previous.operation, StoredOperation::Redacted))", "version.commit.replaced_hidden(false)"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "if telling.shows_ended {", "if true {"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "StoredOperation::Put(cells) => reads_prior(previous).then_some(PriorImage::Readable(cells)),",
             "StoredOperation::Put(cells) => Some(PriorImage::Readable(cells)),"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "for (valid, cells) in images.readable {", "for (valid, cells) in images.readable {\n                visible = true;"),
            ("captured-erasure", "typed feed projects both the receipt and predecessor under the receipt visibility",
             "for (valid, cells) in images.readable {", "for (valid, cells) in images.readable.into_iter().take(0) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutation,))

    def test_history_pin_stops_holding_at_the_witnessed_expiry(self):
        for shell, law in (
            ("fold-meta", "pins hold strictly before their expiry"),
            ("fold-subfolds", "a pin holds strictly before the witnessed lower bound reaches expiry"),
        ):
            self.check_rejected_replacements(
                shell, law, "!rtdb_domain::lapse::lapsed(self.expires, witnessed_lo)",
                ("rtdb_domain::lapse::lapsed(self.expires, witnessed_lo)", "witnessed_lo.is_none_or(|lo| lo <= self.expires)"))

    def test_history_erasure_bound_cannot_be_extended(self):
        self.check_rejected_replacements(
            "predicate-erasure", "the legal bound is thirty days",
            "Duration::from_secs(30 * 24 * 60 * 60)", ("Duration::from_secs(31 * 24 * 60 * 60)",),
        )
        self.check_rejected_replacements(
            "drop-deadline", "the drop records a checked keeper lower bound, stamped under the desk's configured legal erasure bound (K11)",
            "self.desk.drop_record(lo_micros, ", ("self.desk.drop_record(0, ",),
        )
        self.check_rejected_replacements(
            "drop-deadline", "a scoped Drop reuses its recorded deadline or stamps the keeper lower bound (K11)",
            "self.drop_record(lo_micros, origin, basis, counters)",
            ("self.drop_record(0, origin, basis, counters)",),
        )

    def test_admitted_rows_keep_history_time_and_the_row_fold_boundary(self):
        for law, original, mutants in (
            ("admission keeps History's optional recorded time and retains only the prefix inputs",
             "(opened.cut(), opened.recorded_time())",
             ("(opened.cut(), Some(opened.recorded_time().unwrap_or(Timestamp::MIN)))",)),
            ("admission keeps History's optional recorded time and retains only the prefix inputs",
             "ReadCut::answered_by(&self.head, self.selected, self.basis.cut())",
             ("ReadCut::answered_by(&self.head, self.selected, self.basis.seen())",)),
            ("the row fold is whole at or above its version, otherwise capped by the selected version and optional recorded time",
             "step::row_prefix(cut.basis.position(), root.meta.head().basis.position(), cut.recorded_time)",
             ("step::row_prefix(cut.basis.position(), root.applied_version().0, cut.recorded_time)",
              "step::row_prefix(cut.basis.position(), root.meta.head().basis.position(), None)")),
            ("the whole row fold applies neither a version cap nor a time cap",
             "match step::row_prefix(cut.basis.position(),",
             ("match step::row_prefix(root.cut().basis.position(),",)),
            ("the whole row fold applies neither a version cap nor a time cap",
             "RowPrefix::Whole => snapshot,",
             ("RowPrefix::Whole => snapshot.with_position_cap(cut.basis.version()),",)),
            ("a captured read carries the exact version into the primary snapshot and its label declarations",
             "Some(time) => snapshot.with_system_time_cap(Some(time))?,\n                        None => snapshot,",
             ("Some(_) | None => snapshot,",
              "Some(time) => snapshot.with_system_time_cap(Some(time))?,\n                        None => snapshot.with_system_time_cap(Some(Timestamp::MIN))?,")),
            ("a point read asks the snapshot whether the cut shows a version, and not its time alone",
             "row_stop::counts(self.snapshot.admits_event_position(&header), ",
             ("row_stop::counts(header.system_from < self.bounds.system_time.upper(), ", "row_stop::counts(true, ")),
            ("a point read stops at the newest version held that ends it, and keeps what counts beside it",
             "let found = row.held.iter().find(", ("let found = row.held.iter().rev().find(",)),
            ("a page of a point read is placed by the rows still read that it may hold",
             "Turn::Later => later.push(page),", ("Turn::Later => {}",)),
            ("a page of a point read is placed by the rows still read that it may hold",
             "page_reaches(self.stop(*iid), page.newest)", ("!page_reaches(self.stop(*iid), page.newest)",)),
            ("Snapshot refuses a supplied time above its transaction head even for an empty fold",
             "check_time(cap, floor, self.visible.basis.map(|basis| basis.system_time))",
             ("check_time(cap, floor, cap)", "check_time(None, floor, None)")),
        ):
            self.check_rejected_replacements("version-time", law, original, mutants)

    def test_captured_erases_cannot_be_bounded_by_the_read_cut(self):
        admitted = "erase.0 > cut.position()"
        self.check_rejected_replacements(
            "captured-erasure", "the capture admits erase positions through the seen head",
            admitted, (admitted.replace(">", "<="), "false"),
        )

    def test_captured_erases_cannot_be_widened_to_the_whole_time(self):
        mark = "EraseMark { time, version: version.0, ordinal }"
        self.check_rejected_replacements(
            "captured-erasure", "a ledger erase masks each subject through its recorded ordinal",
            mark, ("EraseMark::through(time)",),
        )

    def test_captured_sources_resolve_ledger_identity_and_ties_on_the_receiving_history(self):
        for law, original, replacements in (
            ("a projected whole ledger mask uses the issuer order on the shared prefix and excludes the receiving reflection on a divergent tie",
             "Binding { receiving, shared: shared_prefix, seen: reflection }",
             ("Binding { receiving, shared: |_| None, seen: reflection }", "Binding { receiving, shared: shared_prefix, seen: |_, _| None }")),
            ("every entry of a ledger stands on the receiving history as the same binding says",
             "binding.standing(issuer, version.0)", ("Standing { below: version.0, shared: None }",)),
            ("a captured head binds ledger masks when it changes snapshot or fold metadata",
             "snapshot.with_erase_history(&meta)", ("snapshot",)),
            ("freshly attached and refreshed ledger masks bind to the captured history",
             "Some(history) => project_masks(history, masks)", ("Some(_) => masks",)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, replacements)

    def test_a_ledger_erase_cannot_be_compared_by_time_only(self):
        for law, original, replacements in (
            ("a ledger erase masks each subject through its recorded ordinal",
             "EraseMark { time, version: version.0, ordinal }", ("EraseMark { time, version: version.0, ordinal: u64::MAX }",)),
            ("a ledger page records each subject's erase ordinal", "subjects: Vec<([u8; 16], u64)>,", ("iids: Vec<[u8; 16]>,",)),
            ("a subject erased twice in one transaction keeps its later ordinal",
             "*latest = (*latest).max(*ordinal);", ("*latest = (*latest).min(*ordinal);",)),
            ("the owed entry names the staged erase events with their ordinals",
             "let erased = write.erases()?;", ("let erased = Vec::new();",)),
            ("the erase pass slots a version only through its subject's erase ordinal",
             "EraseMark { time: self.t_e, version: self.version, ordinal: *erased }.covers(system_from, version, ordinal)", ("system_from <= self.t_e",)),
            ("the erase pass slots a version only through its subject's erase ordinal",
             "versions.contains(&version)", ("!versions.is_empty()",)),
            ("the erase pass patches each block through the erase's own subject slots",
             "subjects.slot(site.table, iid, system_from, version, ordinal)", ("Some(rtdb_fold_core::erasure::Slot::Tombstone)",)),
            ("the matching IID uses the version coordinate",
             "self.versions.get(&(iid, EraseMark { time: system_from, version, ordinal }))",
             ("self.versions.values().next().filter(|_| system_from.0 >= 0)",)),
            ("the matching IID uses the version coordinate",
             "self.tombstoned_at(iid, system_from, version, ordinal).is_some()", ("false",)),
            ("the matching IID uses the version coordinate",
             "self.tombstoned_at(iid, system_from, version, ordinal).is_some();\n        Slot::for_version(whole, exact)",
             ("self.tombstoned_at(iid, system_from, version, ordinal).is_some();\n        Slot::for_version(exact, whole)",)),
            ("a ledger page records each subject's erase ordinal",
             "versions: Vec<([u8; 16], i64, u64, u64)>,", ("versions: Vec<([u8; 16], i64)>,",)),
            ("the owed entry names the staged erase events with their ordinals",
             "taints.extend(exact);", ("drop(exact);",)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, replacements)

    def test_an_erase_by_unit_keeps_its_exact_versions_in_the_ledger_scope_and_masks(self):
        for shell, law, original, replacement in (
            ("predicate-erasure", "the entry subjects preserve both whole subjects and exact versions",
             "ErasedSubjects { t_e: entry.t_e, version: position, tables, versions };",
             "ErasedSubjects { t_e: entry.t_e, version: position, tables: BTreeMap::new(), versions };"),
            ("predicate-erasure", "the entry captures admission time scope and configured bound",
             "erase_by: owed.erase_by(), erased: owed.erased(), versions: owed.versions(),",
             "erase_by: owed.erase_by(), erased: owed.erased(), versions: &[],"),
            ("predicate-erasure", "the entry captures admission time scope and configured bound",
             "part_of: owed.part_of(), scope,", "part_of: owed.part_of(), scope: vec![database],"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            "predicate-erasure", "the one ledger writer writes every owed field into the entry",
            "owed.erased, owed.versions,", ("owed.erased, &[],",),
        )

    def test_reopened_reads_cannot_drop_the_admitted_mask(self):
        apply = "read(&head.make_resident(tables).await?, None, cut)"
        self.check_rejected_replacements(
            "captured-erasure", "reopened reads get the same captured erases", apply, ("",),
        )
        kept = "let snapshot = root.snapshot().clone().with_read_floor("
        self.check_rejected_replacements(
            "captured-erasure", "a read keeps the masks that its head was admitted under", kept,
            ("let snapshot = root.snapshot().clone().without_masks().with_read_floor(",),
        )

    def test_a_read_holds_the_erase_of_each_patch_that_it_reads(self):
        for law, original, mutants in (
            ("a reader of files refuses a patch of an erase that its admitted masks miss",
             "        for trie in &tries { self.check_patches_held(table, trie)?; }\n", ("",)),
            ("a reader of files refuses a patch of an erase that its admitted masks miss",
             "patched_by().iter().all(", ("patched_by().iter().any(",)),
            ("a reader of files refuses a patch of an erase that its admitted masks miss",
             "let Some(admitted) = &self.visible.admitted else", ("let Some(admitted) = Some(&self.visible.erased) else",)),
            ("a snapshot that shows masked rows again keeps the masks it was admitted under",
             "let admitted = self.visible.admitted.clone();\n        self.masked_by(Arc::new(LineageErasures::default()), admitted)",
             ("self.masked_by(Arc::new(LineageErasures::default()), None)",)),
            ("a cold run is refused like a hot file", "    snapshot.check_patches_held(table, &trie)?;\n", ("",)),
            ("the successor walk names the erase of each patch it follows",
             "            patched_by.insert(patching_erase(&successor.patch)?);\n", ("",)),
            ("the successor walk names the erase of each patch it follows",
             "                for page in overlay.values() { patched_by.insert(patching_erase(page.patch.as_str())?); }\n", ("",)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, mutants)

    def test_every_stored_frame_has_a_bounded_overhead(self):
        shell = "frame-overhead"
        for law, original, mutants in (
            ("the genesis birth bound includes a loss successor with a fully encoded filtered point",
             "let point = database + (1 + 10) + (1 + 10) + (2 + 32);",
             ("let point = database + (1 + 10) + (1 + 10);",)),
            ("the continuing frame overhead is derived from the header's fields",
             "const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + 8 + (4 + 8 + 8) + 4 + (1 + 32);",
             ("const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + 8 + (4 + 8 + 8) + 4;",)),
            ("the genesis header overhead includes the coordinates and the canonical birth",
             "+ 4 + Birth::MAX_CANONICAL_BYTES;", ("+ 4;",)),
            ("the universal header bound covers both header variants",
             "    GENESIS_FRAME_HEADER_MAX_BYTES\n} else {\n    CONTINUING_FRAME_HEADER_MAX_BYTES\n};",
             ("    CONTINUING_FRAME_HEADER_MAX_BYTES\n} else {\n    CONTINUING_FRAME_HEADER_MAX_BYTES\n};",)),
            ("a stored frame's overhead is its magic, its lengths, its record leaf and its header",
             "const FRAME_ENVELOPE_MAX_BYTES: usize = 12 + 4 + 4 + 32;",
             ("const FRAME_ENVELOPE_MAX_BYTES: usize = 12 + 4 + 32;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_r104_birth_floor_rejects_replay_below_birth(self):
        for law, original, mutant in (
            ("a placed member refuses a cut below its birth",
             "step::blocking_birth(self.inherited_birth_version().map(|floor| floor.0), cut.0)", "step::blocking_birth(None, cut.0)"),
            ("the fork floor joins the birth root and the parent at registration",
             "floor_above(cut.0, root_floor.0, parent_floor.0)", "floor_above(cut.0, root_floor.0, root_floor.0)"),
        ):
            self.check_rejected_replacements("child-floor-is-birth", law, original, (mutant,))

    def test_r104_root_pin_is_checked_after_the_edge_is_open(self):
        for law, original, mutant in (
            ("validation follows the provisional pin and precedes its admission",
             "let pin = lineage::begin_fork_root_pin(store, self.database, child, now, target).await?;",
             "let pin = Self::require(store, self.database, self.through, self.digest).await?;"),
            ("admission promotes only the exact root held by the same edge revision",
             "Ok(self.manifest.store_lineage(store, &self.observed, &self.lineage).await?.then_some(owner))",
             "Ok(Some(owner))"),
            ("an open candidate cannot authorize itself",
             "edge.roots.contains(&target)", "edge.pinned().any(|root| *root == target)"),
            ("the cold fork pins and rechecks its registered image before installing the catalog",
             "registered.pin_fork(self.database.store.as_ref(), child, now.0).await?;",
             "let _ = registered;"),
        ):
            shell = "registered-retained-roots" if law.startswith("the cold fork") else "retained-root-after-purge"
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_hot_publication_uses_the_cas_winner_before_fork(self):
        for law, original, mutant in (
            ("the seated writer certifies a root that tells the inherited erases it still owes",
             "depth: basis.meta.fork_depth(), owed: basis.owed.clone()", "depth: basis.meta.fork_depth(), owed: inherited"),
            ("the seated writer certifies a root that tells the inherited erases it still owes",
             "CertifiedRoot::of(root, &self.cut)?", "CertifiedRoot::of(root, &another_cut)?"),
            ("the seated writer certifies a root that tells the inherited erases it still owes",
             "match self.cut_standing(basis, prepared.tip).await? {", "match Standing::Current {"),
            ("a root owes what was unresolved at its own cut",
             "self.database.unresolved_birth_erases(root_publish.frontier)?", "Vec::new()"),
            ("the debt that a cut root carries is the debt of the root the database opened from",
             "self.seat.opening_debt = root.owed().to_vec();", ""),
            ("writerless promotion requires the exact still protected identity at that epoch",
             "self.observe_boundary(database, writer, record, true).await",
             "self.observe_boundary(database, writer, record, false).await"),
            ("writerless promotion requires the exact still protected identity at that epoch",
             "self.edit_roots(database, epoch, RootEdit::Stage(root)).await", "Ok(Some(root))"),
            ("writerless promotion requires the exact still protected identity at that epoch",
             "RootEdit::Boundary { record, requires_stage }", "RootEdit::Boundary { record, requires_stage: false }"),
            ("the installed seal belongs to the requested database and root",
             "CoveredRoot::from_installed(database.as_u128(), root, installed)",
             "CoveredRoot::from_installed(installed.cursor().database().uuid().as_u128(), root, installed)"),
            ("writerless promotion requires the exact still protected identity at that epoch",
             "stored.registration(database.as_u128(), writer.0, root, installed, admission)",
             "sealed_root(database, root, installed)"),
            ("writerless promotion requires the exact still protected identity at that epoch",
             "stored.registration(database.as_u128(), writer.0, root, installed, admission)",
             "stored.registration(database.as_u128(), writer.0, root, installed, another_admission)"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "self.database.unapplied_lineage_masks(read.mark()).map_or(false, |erases| !erases.is_empty())",
             "self.database.unapplied_lineage_masks(read.mark()).map_or(false, |erases| erases.is_empty())"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "self.database.flush_writer().log_punctures(writer_epoch).await?;", "self.database.flush_writer().log_punctures(prior).await?;"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             ".admit_park(self.database.options.database, writer_epoch.epoch, end.0)", ".admit_park(self.database.options.database, prior.epoch, end.0)"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "writer_epoch.epoch, end.0).await?;", "writer_epoch.epoch, opened.0).await?;"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "self.register_rest(writer_epoch, admission, stored)", "self.register_rest(writer_epoch, previous, stored)"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "register_parked_root(writer_epoch, &installed, admission, stored)", "register_parked_root(writer_epoch, &prior, admission, stored)"),
            ("the serving writer admits its own cut before parking and registers it only against the installed root",
             "let _ = self.database.write_view().drop_parked_history(log.as_ref(), &installed).await;", ""),
            ("a settled cut needs the live seat at the requested writer epoch",
             "holds_prefix(epoch.epoch.0, seat.authority().epoch.0, seat.generation().epoch().0, state.epoch.0)", "true"),
            ("a settled cut needs the live seat at the requested writer epoch",
             "seat.generation().epoch().0, state.epoch.0", "epoch.epoch.0, state.epoch.0"),
            ("a settled cut needs the live seat at the requested writer epoch",
             "may_cut(self.settled_authority()?.map(|serving| serving.epoch.0), writer_epoch.epoch.0)", "Some(true)"),
            ("a different serving epoch refuses a cut",
             "if serving == asked { Some(true) } else { None }", "Some(true)"),
            ("park registration compares the admission and stored object with the installed cut",
             "if !admission.names(database, epoch, root.0)", "if false"),
            ("park registration compares the admission and stored object with the installed cut",
             " || self.epoch != epoch\n", "\n"),
            ("park registration compares the admission and stored object with the installed cut",
             "|| self.root != installed.digest()\n", "\n"),
            ("a root publication is appended only for its stored object",
             "append_root_record(writer_epoch, stored)", "append_root_record(writer_epoch, named)"),
            ("an upload that can hold a row is claimed to a keeper's deadline or refused",
             "let now = self.database.log().time_window().await?;\n        let deadline",
             "let now = self.database.log().time_window().await.unwrap_or_default();\n        let deadline"),
            ("an upload that can hold a row is claimed to a keeper's deadline or refused",
             "flush_step::upload_expiry(deadline)", "Some(deadline as u64)"),
            ("a parked root's pages are written under a claim that ends and outlasts their registration",
             "publications_under_leased(writer_epoch, upload_expires)?.publication();\n        let image", "publications_under(writer_epoch)?.publication();\n        let image"),
            ("each contested writer edit uses its own epoch checked register, tag and write identity",
             "current.clone().edited(epoch, edit)", "initial.clone().edited(epoch, edit)"),
            ("each contested writer edit uses its own epoch checked register, tag and write identity",
             "current.clone().edited(epoch, edit)", "current.clone().edited(current.epoch, edit)"),
            ("an edit that lowers the newest covered cut is refused before its send",
             'fn schedule(entropy: &dyn bijection_effects::Entropy, edited: &Edited,', 'fn schedule(entropy: &dyn bijection_effects::Entropy, edited: &RootRegister,'),
            ("park registration takes the catalog from the stored image and holds its object to the installed head's checkpoint",
             "published, installed, admission, object).await", "published, prior, admission, object).await"),
            ("park registration takes the catalog from the stored image and holds its object to the installed head's checkpoint",
             "writer_epoch.epoch, published, installed", "previous.epoch, published, installed"),
            ("the writer gives up nothing past the end of its trim basis",
             "if !drop_scope::within_limit(through, self.database.drop_limit()?.0) { return Ok(()); }", ""),
            ("the writer gives up nothing past the end of its trim basis",
             "match self.retire_below(TrimEvidence::Parked(root)).await {", "match Ok(()) {"),
            ("the writer gives up nothing past the end of its trim basis",
             "view.trim_history(log.as_ref(), &basis).await.map(drop)", "Ok(())"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "Ask::Flush => self.flush().await?,", "Ask::Flush => {},"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "self.forks.local_retained_root_covering(frontier).await?", "self.forks.local_retained_root_covering(Version(0)).await?"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "let (through, root) = point.registered.identity();", "let (through, root) = other.identity();"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "step::source_end(at_lsn.0).ok_or_else(invalid_restore)?", "at_lsn.0"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "Lsn(restore.through), root: restore.root,", "Lsn(restore.through), root: [0; 32],"),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "self.settle_awake_restore(writer_epoch, opening).await?;", ""),
            ("the scoped rewind appends the registered root and registers the settled restore before returning",
             "self.flush_read().register_roots(writer_epoch, None).await?;", ""),
            ("checkpoint winners are unique and ordered before indexed reuse",
             "self.open(through).ok_or_else(malformed)", "self.open(u64::MAX).ok_or_else(malformed)"),
            ("writer checkpoint and register share the replayed head, floor and installed root",
             "self.opened_roots()?.checkpoint(through.0)",
             "self.opened_roots()?.checkpoint(u64::MAX)"),
            ("one opening derives its required positions from the log floor and the installed root",
             "request(&mut required, root.cursor().through().0);", ""),
            ("one opening derives its required positions from the log floor and the installed root",
             "previous_or_first(log_floor)", "log_floor"),
            ("one opening derives its required positions from the log floor and the installed root",
             "stage_root(root, self.head)", "stage_root(root, root.0)"),
            ("one opening derives its required positions from the log floor and the installed root",
             "staging: Some(root), ..self", "staging: self.newest, ..self"),
            ("one opening derives its required positions from the log floor and the installed root",
             "request(&mut required, root.cursor().through().0);", "request(&mut required, root.cursor().through().0 + 1);"),
            ("writer checkpoint and register share the replayed head, floor and installed root",
             "replayed.head(), state.floor.0, self.database.seat.installed_root.as_ref()", "replayed.head(), state.floor.0, None"),
            ("writer checkpoint and register share the replayed head, floor and installed root",
             "replayed.head(), state.floor.0,", "replayed.head(), state.head.0,"),
            ("writer checkpoint and register share the replayed head, floor and installed root",
             "self.database.options.database, writer_epoch.epoch, &roots,", "self.database.options.database, previous.epoch, &roots,"),
            ("writer checkpoint and register share the replayed head, floor and installed root",
             "let replayed = state.replayed().ok_or_else(", "let replayed = state.unfinished().ok_or_else("),
            ("the publication fold resumes and trims at the requested cuts",
             "publication::record(&mut self.publications, (at, root))", "true"),
            ("the publication fold resumes and trims at the requested cuts",
             "publication::trim(&mut self.publications, floor);", "self.publications.clear();"),
            ("the publication fold resumes and trims at the requested cuts",
             "coverage::trim(&mut self.covered, floor);", ""),
            ("the writer withholds before append and clears only for its covered winner",
             "        owes_jobs(self.database.flush_cut.unrooted.is_some(), self.database.flush_cut.sketches_dropped)\n    }", "        false\n    }"),
            ("the writer withholds before append and clears only for its covered winner",
             "        self.database.flush_cut.sketches_dropped = true;\n        self.database.writes()", "        self.database.writes()"),
            ("one opening derives its required positions from the log floor and the installed root",
             "self.history.overtaken(self.newest, winner)", "false"),
            ("one opening derives its required positions from the log floor and the installed root",
             "self.history.uncovered_root(self.newest)", "self.newest"),
            ("wake and takeover resume the installed predecessor after catch up",
             "sealed_root(database, root, installed)?", "proposed"),
            ("wake and takeover resume the installed predecessor after catch up",
             "self.resume_seal(sealed_root(database, root, installed)?);", ""),
            ("a woken writer binds the installed seal to its own database before resuming the register",
             " || image.through != installed.cursor().through()", ""),
            ("a woken writer binds the installed seal to its own database before resuming the register",
             "image.basis.own().is_none() || image.through", "image.through"),
            ("a woken writer binds the installed seal to its own database before resuming the register",
             "state.root_history.observe_seal(database, root, installed)", "Ok(())"),
            ("a woken writer binds the installed seal to its own database before resuming the register",
             "self.database.restore_root_history(&lease.root, &lease.installed)?;", ""),
            ("a woken writer binds the installed seal to its own database before resuming the register",
             "register.resume_seals(&mut state.root_history);", ""),
            ("same-seat recovery projects coverage before serving",
             "self.database.resume_root_observations().await?;", ""),
            ("same-seat recovery projects coverage before serving",
             "self.restore_prefix(writer_epoch, tip).await?;", "self.restore_prefix(writer_epoch, acknowledged).await?;"),
            ("same-seat recovery projects coverage before serving",
             "self.database.require_live_append(writer_epoch)?;", ""),
            ("coverage needs the exact preceding publication",
             "coverage::cover(&mut self.covered, &self.publications, at, publication, root)",
             "coverage::cover(&mut self.covered, &self.publications, at, at, root)"),
            ("certified prefix and committed suffix share the coverage fold",
             "state.inherit_roots(root.history.resume(root.root_publish.through.0)?);", ""),
            ("the retained cut precedes pin enumeration and retains birth reach",
             "cut.live.extend(birth);", ""),
            ("awake selection requires publication of the exact digest",
             "RegisteredRetainedRoot::require_published(self.database.store.as_ref(), self.database.options.database, through, root)",
             "RegisteredRetainedRoot::require(self.database.store.as_ref(), self.database.options.database, through, root)"),
            ("provisional pins recheck publication before admission",
             "Self::require_published(store, self.database, self.through, self.digest)",
             "Self::require(store, self.database, self.through, self.digest)"),
            ("provisional pins recheck publication before admission",
             "registered = match registered.recheck_published(store).await",
             "registered = match self.clone().recheck_published(store).await"),
            ("provisional pins recheck publication before admission",
             "return Ok((owner, registered));", "return Ok((owner, self.clone()));"),
            ("cold selection takes a published identity from the inventory",
             "let ((through, digest), selection) = Selection::registered(entry);",
             "let ((through, digest), selection) = (entry.root(), Selection::Catalog);"),
            ("cold selection takes a published identity from the inventory",
             "newest_at(&positions).and_then(|at| register.published_objects().nth(at))",
             "register.published_objects().next()"),
            ("retained rechecks preserve the intersection before using a root cut",
             "self.selection = self.selection.meet(evidence).ok_or_else(unregistered)?;",
             "self.selection = evidence;"),
            ("retained rechecks preserve the intersection before using a root cut",
             "Selection::Object(digest) => RootNamed::Object(*digest),",
             "Selection::Object(_) => RootNamed::Catalog(self.digest),"),
        ):
            self.check_rejected_replacements("registered-retained-roots", law, original, (mutant,))

    def test_retained_root_installation_cannot_use_an_unregistered_listing(self):
        shell = "registered-retained-roots"
        self.check_forbidden_replacements(
            shell, "fork and restore selection do not use a root object listing",
            "None => RegisteredRetainedRoot::newest_published(store, database).await?",
            ("None => rtdb_fold_persisted::durable_roots::newest_object(store, database).await?",),
        )
        for law, original, mutant in (
            ("the capability requires an exact root in the K11 register or a fork edge",
             "register.protected().any(|root| *root == target)",
             "register.protected().next().is_some()"),
            ("an image must match the admitted physical position and catalog digest",
             "&& stands_as((root.root_publish.through.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))",
             ""),
            ("the cold fork pins and rechecks its registered image before installing the catalog",
             "registered.at_cut(&parent)?", "registered"),
            ("flushed fork points register a publication that covers the observed frontier",
             "step::published_here(record.at.0, at.0)", "true"),
            ("flushed fork points register a publication that covers the observed frontier",
             ".map(|record| record.root_publish.clone())\n            .filter(|publish| step::retained_frontier(publish.covers_version(frontier),",
             ".map(|record| record.root_publish.clone())\n            .filter(|publish| step::retained_frontier(true,"),
            ("the cold fork pins and rechecks its registered image before installing the catalog",
             "let root = registered.bind(image)?;",
             "let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted()); };"),
            ("a fork birth names the current exact recorded catalog and any foreign owner reference",
             ".filter(|birth| &birth.fork == expected)", ""),
            ("ordinary retirement requires the applied control beyond the opening",
             "state.contains_root_publish(publish)", "true"),
            ("ordinary retirement requires the applied control beyond the opening",
             "state.root_history.covers((publish.through.0, publish.root))", "true"),
            ("ordinary retirement requires the applied control beyond the opening",
             "self.published.map_or(through, |(at, _)| at.max(through))", "through"),
            ("ordinary retirement requires the applied control beyond the opening",
             "archive_through: state.head,", "archive_through: Lsn(0),"),
            ("ordinary retirement requires the applied control beyond the opening",
             ".max(self.archive_through)", ""),
            ("ordinary retirement requires the applied control beyond the opening",
             "self.feed.archive(archive_through).await?;", "self.feed.archive(through).await?;"),
            ("ordinary retirement requires the applied control beyond the opening",
             "self.source.first_unarchived(self.log.as_ref(), through).await?", "None"),
            ("ordinary retirement requires the applied control beyond the opening",
             "drop_scope::ends_packet(packet.last().0, through.0)", "true"),
            ("ordinary retirement requires the applied control beyond the opening",
             "packet.verify(self.log.as_ref()).map(Some).map_err(StorageRefusal::anomaly)", "Ok(Some(unchecked))"),
            ("park registration takes the catalog from the stored image and holds its object to the installed head's checkpoint",
             "let published = image.parked_publication(db)?;", "let published = (0, [0; 32]);"),
            ("a wake selects the installed object and checks its inner position",
             "if root.root_publish.through.0 != self.through.0 {", "if false {"),
            ("a wake selects the installed object and checks its inner position",
             ".wake_checkpoint(db, writer, registered, installed)",
             ".wake_checkpoint(db, writer, (0, registered.1), installed)"),
            ("the register rejects invalid pending sets and competing winners on read and write",
             "!self.valid_entries()", "false"),
            ("the register rejects invalid pending sets and competing winners on read and write",
             "self.validate()?;\n        Ok(Bytes::from(self.to_bytes(", "Ok(Bytes::from(self.to_bytes("),
            ("the register rejects invalid pending sets and competing winners on read and write",
             "Self::stored(bytes).ok_or_else(malformed)?;", "Self::from_bytes(bytes).ok_or_else(malformed)?;"),
            ("the child basis checks publication before selecting the parent cut",
             "RegisteredRetainedRoot::require_fork_pin(store, self.parent.database, child, self.owner, Lsn(self.point.at), self.point.root)",
             "RegisteredRetainedRoot::require_published(store, self.parent.database, Lsn(self.point.at), self.point.root)"),
            ("the child basis checks publication before selecting the parent cut",
             ".await?.at_cut(&self.parent)", ".await"),
            ("awake selection includes covered roots below the replay opening",
             "state.root_history.newest_covered(at.map(|lsn| lsn.0))", "state.root_history.newest_covered(None)"),
            ("borrowed birth rechecks an independent published source",
             ".await?.at_cut(parent)?;", ".await?;"),
            ("registering a new fork birth checks its source before writing references",
             "let registered = retained::RegisteredRetainedRoot::require_published(store, fork.parent",
             "let registered = retained::RegisteredRetainedRoot::require(store, fork.parent"),
            ("registering a new fork birth checks its source before writing references",
             "Begins::Selected(fork) => registered_fork_version(store, cold, fork).await?", "Begins::Selected(fork) => Version(fork.at)"),
            ("unflushed loss checks the registered prior birth before pinning another edge",
             "        registered_inherited_loss(store, lost, fork, &cold.basis).await?;\n", ""),
            ("K11 reads the root registry before the pins and includes registered birth catalogs",
             "for (owner, through, digest) in retained.cut.live",
             "for (owner, through, digest) in retained.fork_pins"),
            ("cold restore prepares its frontier and resolves time through the registry check",
             "            self.checked_restore_root(&observed).await?;\n", ""),
            ("cold restore prepares its frontier and resolves time through the registry check",
             "RegisteredRetainedRoot::parked(buffers.object_store().as_ref(), db, &image)",
             "RegisteredRetainedRoot::newest_published(buffers.object_store().as_ref(), db)"),
            ("cold restore prepares its frontier and resolves time through the registry check",
             "return Ok(Some(ColdRoot::Root(registered.bind(&image)?)));", "return Ok(Some(cold));"),
            ("awake restore gets its capability from the flushed fork point",
             "self.forks.local_retained_root_covering(frontier)", "self.forks.local_retained_root(None)"),
            ("awake restore gets its capability from the flushed fork point",
             "let frontier = state.transactions.head().cut().basis.version();", "let frontier = state.stream.version(state.head)?;"),
            ("a fork adoption binds both root bytes and the basis",
             "birth.image.object() == expected.object()",
             "birth.image.object().through == expected.object().through"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_definition_lookups_use_the_head_and_requested_basis(self):
        shell = "fold-meta"
        for law, original, replacement in (
            ("a lookup at the head reads unbounded and any other basis reads at itself",
             "named_cut::reads_at(self.cut.basis, basis)", "basis"),
            ("the head's table lookup goes through lookup_basis",
             "self.definitions.definition(table, self.lookup_basis(self.cut.basis))",
             "self.definitions.definition(table, self.cut.basis)"),
            ("positional definition and table lookups go through lookup_basis",
             "self.definitions.tables(self.lookup_basis(basis))", "self.definitions.tables(basis)"),
            ("a database head answers its lookups from the lookups of its index",
             "self.index.tables(basis)", "self.index.definitions.tables(basis)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_image_completeness_compares_versions_against_the_root_frontier(self):
        shell = "image-frontier"
        for law, original, replacement in (
            ("the frontier defaults to the log position only where the two agree",
             "pages_step::frontier_at(self.frontier.map(|version| version.0), through.0)", "through.0"),
            ("the image records a frontier only relative to the same log position",
             "pages_step::distinct_frontier(frontier.0, through.0)", "pages_step::distinct_frontier(through.0, through.0)"),
            ("the head opens at the frontier read from the top page",
             "let frontier = top.tail.frontier.map(Version);", "let frontier = None;"),
            ("the top page writes the tail before pruning and reads its frontier first",
             "page.tail.frontier = read(&mut rest)?;", "page.tail.frontier = None;"),
            ("both retired slots are rejected before pruning is decoded",
             "for _ in 0..2 {", "for _ in 0..1 {"),
            ("both retired slots are rejected before pruning is decoded",
             "if !pages_step::absent_slot(retired)", "if !pages_step::absent_slot(None)"),
            ("format and retirement are judged before decoding the top",
             "codec_step::format_of(format, PAGE_FORMAT,", "codec_step::format_of(PAGE_FORMAT, PAGE_FORMAT,"),
            ("pruning entries rise by table oid",
             "codec_step::rises(left.0, right.0)", "codec_step::rises(right.0, left.0)"),
            ("the register form determines the checked page count",
             "codec_step::paged_fault(pages.len(),", "codec_step::paged_fault(1,"),
            ("image_complete compares versions against the root's frontier",
             "slot.scalars.flushed <= frontier)", "slot.scalars.flushed < frontier)"),
            ("parking judges the image against the newest root's frontier",
             "complete: head.catalog().image_complete(newest.root_publish.frontier), current: state.names_newest_root(),",
             "complete: head.catalog().image_complete(Version(newest.root_publish.through.0)), current: state.names_newest_root(),"),
            ("a catalog publish judges the image against the newest root's frontier",
             "if !self.catalog_due(epoch)? { return Ok(None); }",
             ""),
            ("a catalog publish judges the image against the newest root's frontier",
             "|| self.database.damaged_root == Some(registered(&newest.root_publish))", ""),
            ("a catalog publish judges the image against the newest root's frontier",
             "self.root_falls_behind(state, newest)", "Ok(true)"),
            ("a catalog publish judges the image against the newest root's frontier",
             "complete: head.catalog().image_complete(newest.root_publish.frontier),\n            withheld:",
             "complete: head.catalog().image_complete(Version(newest.root_publish.through.0)),\n            withheld:"),
            ("a catalog publish judges the image against the newest root's frontier",
             "|| !basis.matches(state)? || !self.catalog_due(epoch)?", "|| !basis.matches(state)?"),
            ("compaction judges the image against the catalog's frontier",
             "catalog.image_complete(catalog.frontier())", "catalog.image_complete(Version(catalog.at().0))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_partials_are_consumed_only_as_a_sum(self):
        shell = "partials-sum"
        law_ref = "SHARD-v2 R57 §3.1"
        accessor = f"no consumer reads one owner's own or absorbed text partial on its own: a share is read only through the sum over own and absorbed partials ({law_ref})"
        statistic = f"no consumer reads a text statistic from one partial by label ({law_ref})"
        holder = f"no consumer holds an OwnerPartial: partials are consumed only as a sum ({law_ref})"
        counts = f"no consumer reads a kept count's own or absorbed partial on its own, only the merged timeline or the sum over every owner ({law_ref})"
        read_for = "        published_text_statistics_at_clock(head, head.snapshot().lineage_erasures(), key, place, terms, access,"
        for law, original, mutants in (
            (accessor, read_for,
             ("        let _own = head.meta.own_text_partial(key, place)?;\n" + read_for,
              "        let _all = head.meta.text_partials(key, place)?;\n" + read_for)),
            (statistic, read_for,
             ("                let _documents = head.fold().meta.text_partials(key, place)?[0].1.label(None).documents;\n" + read_for,
              "                let _documents = shares.label(Some([1; 32])).documents;\n" + read_for)),
            (holder, read_for,
             ("                let _partial: Option<Arc<OwnerPartial>> = None;\n" + read_for,)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            (accessor + " (erase router)",
             "        let Some(own) = base.meta.own_text_partial(&key, place)? else { continue };",
             ("        let Some(own) = base.meta.text_partials(&key, place)?.pop().map(|(_, own)| own) else { continue };",)),
            (counts, "    pub fn text_partial_sum(\n",
             ("    fn peek(&self) -> usize { self.index.erasure.kept_counts.len() }\n    pub fn text_partial_sum(\n",
              "    fn peek(&self) -> usize { self.erasure().absorbed_counts.len() }\n    pub fn text_partial_sum(\n")),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            (f"a placed total's kept residue sums every owner's timeline at the pinned cut, never the deciding head's alone ({law_ref})",
             "view.meta().kept_erased_total(section, place, through, valid_until)?",
             ("view.meta().kept_erased_total(section, place, through, valid_until)?.min(1)",)),
            (f"a head's text share is the exact sum of its own and absorbed partials, the only form outside the fold and handoff code ({law_ref})",
             "        rtdb_text_epochs::epochs::sum_partials(partials.iter().map(|(_, partial)| partial.as_ref()))",
             ("        rtdb_text_epochs::epochs::sum_partials(partials.iter().take(1).map(|(_, partial)| partial.as_ref()))",
              "        rtdb_text_epochs::epochs::sum_partials(partials.iter().skip(1).map(|(_, partial)| partial.as_ref()))")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_predicates_and_deadline_arms_use_the_issuer_and_receiving_versions(self):
        for law, original, mutants in (
            ("an exact ledger mask matches only a source version on the issuer's common history",
             "fold_meta_step::exact_erase(shares_source, || versions.binary_search(&source).is_ok())",
             ("versions.binary_search(&source).is_ok()", "fold_meta_step::exact_erase(true, || versions.binary_search(&source).is_ok())")),
            ("the receiving version orders a tied whole erase after a divergent source arm",
             "self.erase_on_history(issuer, position).map(|at| at.0)", ("Some(position)", "None")),
            ("a typed proof checks an erase after its basis on the receiving line even before reflection",
             "entry_after(since.0, erase_position(meta, issuer, position))",
             ("position > since.0", "erase_position(meta, issuer, position).is_some_and(|at| at > since.0)")),
            ("a typed proof checks an erase after its basis on the receiving line even before reflection",
             "&& ledger_erase_after(meta, issuer, position, since)",
             ("&& position > since.0",)),
            ("a typed proof checks an erase after its basis on the receiving line even before reflection",
             "Err(left) => return vec![erase_position(meta, left.issuer, left.position)],", ("Err(_) => return Vec::new(),",)),
            ("a typed proof refuses an intersecting inherited erase before using row changes",
             "if inherited_erase_since(view, &table, predicate, since) {", ("if false {",)),
            ("a rebuild weighs the cut and excludes ended or independently erased versions",
             "after_cut: above(event, last.system_time, last.basis.position())?,", ("after_cut: false,",)),
            ("a rebuild weighs the cut and excludes ended or independently erased versions",
             "newest_image(self.emptied(table, newest), self.slot(table, newest).is_some())", ("newest_image(false, false)",)),
            ("a rebuild weighs the cut and excludes ended or independently erased versions",
             "slot == Some(Slot::Erased), slot == Some(Slot::Tombstone)", ("false, false",)),
        ):
            self.check_rejected_replacements("version-time", law, original, mutants)

    def test_fork_census_distinguishes_a_missing_image_from_an_independent_erase(self):
        law = "a rebuild weighs the cut and excludes ended or independently erased versions"
        for original, mutants in (
            ("let all = head.meta.source_erasures(&masks).into_owned();",
             ("let all = head.meta.source_erasures(&others).into_owned();",)),
            ("others: head.meta.source_erasures(&others).into_owned()",
             ("others: head.meta.source_erasures(&masks).into_owned()",)),
            ("matches!(newest.operation, StoredOperation::Delete(_))", ("true", "false")),
            ("self.all_slot(table, newest) == Some(Slot::Tombstone)",
             ("self.slot(table, newest) == Some(Slot::Tombstone)", "self.all_slot(table, newest).is_some()")),
            ("self.slot(table, newest).is_some()", ("self.all_slot(table, newest).is_some()",)),
            ("self.all.slot(table, event.iid", ("self.others.slot(table, event.iid",)),
            ("self.others.slot(table, event.iid", ("self.all.slot(table, event.iid",)),
            ("HiddenRow::Lost => lost += 1,", ("HiddenRow::Lost => {},",)),
        ):
            self.check_rejected_replacements("version-time", law, original, mutants)

    def test_inherited_erase_refusal_uses_the_applied_frontier(self):
        self.check_rejected_replacements(
            "version-time", "a typed proof refuses an intersecting inherited erase before using row changes",
            "let untold = ChangeError::untold(since, latest);",
            ("let untold = ChangeError::untold(since, Version(head.basis.position()));",))

    def test_a_place_range_boundary_is_always_a_whole_cell(self):
        shell = "cell-aligned"
        self.check_rejected_replacements(
            shell, "folded ranges use the canonical record for both endpoints",
            "Self::from(&PlaceRange::of_cells(start, end))",
            ("Self::from(&PlaceRange::of_cells(0, end))", "Self::from(&PlaceRange::of_cells(start, end - 1))"))
        read = "a Place range is read whole from its big-endian bytes, a prefix as four and a cell as eight"
        self.check_rejected_replacements(
            shell, read, "start: u64::from_be_bytes(*start),",
            ("start: u64::from_be_bytes(*start) >> 8,", "start: u64::from(start[0]),"))
        self.check_rejected_replacements(
            shell, read, "start: u32::from_be_bytes(*start),",
            ("start: u32::from_be_bytes(*start) >> 8,", "start: u32::from(start[0]),"))

    def test_a_kept_event_settles_once_per_place_and_only_an_authenticated_identity_settles(self):
        shell = "kept-settlement"
        for law, original, mutants in (
            ("the mask's event is the evidence's own: the row's version and admitted deadline, with no content (SHARD-v2 R44)",
             'iid: self.row, system_from: self.version.time.0, version: self.version.version, ordinal: self.version.ordinal,\n            },\n            deadline: self.deadline,',
             ('iid: self.row, system_from: self.version.time.0, version: self.version.version, ordinal: self.version.ordinal,\n            },\n            deadline: None,',
              'iid: self.row, system_from: self.version.time.0, version: 0, ordinal: self.version.ordinal,\n            },\n            deadline: self.deadline,',)),
            ('the payload-free row lookup reads the head under no lineage mask, so the evidence of a row the mask will end is still found (SHARD-v2 R44)',
             'let open = self.without_masks();\n        let keys: BTreeSet<ReadKey> = [\n',
             ('let open = self.clone();\n        let keys: BTreeSet<ReadKey> = [\n',)),
            ("a kept event settles once per (event, place): the settle-once ledger is keyed by the place and the event's identity (SHARD-v2 R44)",
             "let key = (section, event.place.clone(), event.id());",
             ("let key = (section, event.place.clone(), [0; 32]);", "let key = (section, Vec::new(), event.id());")),
            ("an event the ledger holds settles nothing, so applying it again is a no-op",
             "if self.index.erasure.settled_events.contains_key(&key) {\n            return Ok(self.clone());\n        }",
             ("", "if false {\n            return Ok(self.clone());\n        }")),
            ("a settled event is recorded in the ledger with its count",
             "erasure.settled_events.insert(key, (at.system_time, at.basis.position()));\n        erasure.compact_settlements(floor);",
             ("let _ = (key, time);\n        erasure.compact_settlements(floor);", "erasure.settled_events.insert(key, (at.system_time, at.basis.position()));")),
            ("every kept event is authenticated against its sealed record and the applying head before anything settles (SHARD-v2 R44)",
             "authenticate_kept_event(base, &meta, cut, &erased, count, event)?;",
             ("let _ = authenticate_kept_event(base, &meta, cut, &erased, count, event);",)),
            ("a kept event names the record that ends it",
             "if event.database != cut.basis.database_id() || event.ended_at != cut.basis.position() {",
             ("if event.database != cut.basis.database_id() {",)),
            ("a kept event names the owner authenticated for the ending record",
             "if event.owner != HOME_OWNER {", ("if false {",)),
            ("the expiry evidence admits only a row unexpired at the ending cut",
             "if !event.unexpired_at(cut.system_time.0) {", ("if !event.unexpired_at(i64::MIN) {",)),
            ("a carried event identity that is not the digest of the event it names is refused",
             "if event.id != decoded.id() {", ("if false {",)),
            ("an owner's corrections settle once per (decision version, owner) (SHARD-v2 R51)",
             "let key = (evidence.cut().basis.position(), owner);",
             ("let key = (evidence.cut().basis.position(), 0);", "let key = (0, owner);")),
            ("an owner's corrections settle once per (decision version, owner) (SHARD-v2 R51)",
             "if self.index.erasure.settled_corrections.contains_key(&key) {", ("if false {",)),
            ("applied corrections are recorded in the ledger",
             "erasure.settled_corrections.insert(key, time);\n        erasure.compact_settlements(floor);",
             ("let _ = (key, time);\n        erasure.compact_settlements(floor);", "erasure.settled_corrections.insert(key, time);")),
            ("compaction only below the floor: the settled-event ledger drops exactly the entries settled below the history floor, since a cut below it is retired and never re-applied (SHARD-v2 R44)",
             "self.settled_events = std::mem::take(&mut self.settled_events).into_iter().filter(|(_, (time, _))| *time >= floor).collect();",
             ("self.settled_events = std::mem::take(&mut self.settled_events).into_iter().filter(|(_, (time, _))| *time > floor).collect();",
              "self.settled_events = std::mem::take(&mut self.settled_events).into_iter().filter(|(_, (time, _))| *time < floor).collect();",
              "self.settled_events = Default::default();")),
            ("compaction only below the floor: the corrections ledger drops exactly the entries settled below the history floor (SHARD-v2 R51)",
             "self.settled_corrections = std::mem::take(&mut self.settled_corrections).into_iter().filter(|(_, time)| *time >= floor).collect();",
             ("self.settled_corrections = std::mem::take(&mut self.settled_corrections).into_iter().filter(|(_, time)| *time > floor).collect();",
              "self.settled_corrections = Default::default();")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_row_address_is_authored_with_its_commit_by_a_database_of_shards_and_holds_no_payload(self):
        shell = "row-addresses"
        for law, original, mutants in (
            ("a local slot carries only its table and receipt",
             "optional bytes writer_receipt = 3;", ("optional bytes writer_receipt = 3;\n  optional uint64 cell = 4;",)),
            ("the checkpoint folds local slots as well as positioned routes",
             "let version = addresses.version();\n        self.remove(version);",
             ("if addresses.positioned_rows().is_none() { return; }\n        let version = addresses.version();\n        self.remove(version);",
              "if addresses.local_slots().is_none() { return; }\n        let version = addresses.version();\n        self.remove(version);")),
            ("the checkpoint folds local slots as well as positioned routes",
             "history.record(addresses);", ("if addresses.local_slots().is_some() { history.record(addresses); }",)),
            ("an address receipt is derived from the header actually assigned by the writer",
             "let receipt = rtdb_format::event::writer_change_key(table, header);", ("let receipt = [0; 32];",)),
            ("each route has one original receipt in writer order",
             "receipts.len() != rows.len() || !climbs(&receipts, |left, right| left < right)",
             ("!climbs(&receipts, |left, right| left < right)", "receipts.len() != rows.len()")),
            ("the fold refuses an address section that names another commit than the one it rides in",
             "if record.version().0 != self.cut.basis.position() || record.database() != self.cut.basis.database_id() {",
             ("if false {", "if record.database() != self.cut.basis.database_id() {")),
            ("accepted addresses go into the head register", "self.row_addresses.record(record);", ("drop(record);",)),
            ("the checkpoint carries the signed addresses", "sections.push(Framed::encode(row_addresses)?);", ("",)),
            ("the floor releases addresses strictly below its cut", "self.row_addresses.trim_below(record.position);", ("",)),
            ("an address section holds at least one row and a commit's own version",
             "if version.0 == 0 || rows.is_empty() ||",
             ("if rows.is_empty() ||", "if version.0 == 0 ||")),
            ("an address section holds at least one row and a commit's own version",
             "if version.0 == 0 || slots.is_empty() ||",
             ("if slots.is_empty() ||", "if version.0 == 0 ||")),
            ("a replay claims the address section as the transaction's own",
             "| SectionFamily::RowAddresses => {", ("=> {",)),
            ("a marker is judged under the id of the head that holds it",
             "head.cut().basis.database_id(), commit.version().0", ("commit.database(), commit.version().0",)),
            ("a keyed page names the line that chose its touches",
             "through_event: page.through.receipt(), named_by: Some(line),", ("through_event: page.through.receipt(), named_by: None,",)),
            ("a page says what the lines of its keyed interests leave out, from the caller's cursor",
             "fold(LeftOut::Nothing, LeftOut::with)", ("fold(LeftOut::Nothing, |_, _| LeftOut::Nothing)",)),
            ("a keyed page looks for the erases that signed no address",
             "if index.address_coverage(stands.first_version()) != AddressCoverage::Whole {",
             ("if index.address_coverage(stands.first_version()) == AddressCoverage::Missing {",)),
            ("a window from before the first signed version is judged from the rows",
             "signed: head.meta.index().address_coverage(rtdb_storage_encoding::coord::Version(after).next_or_last()) == AddressCoverage::Whole", ("signed: head.meta.index().address_coverage(rtdb_storage_encoding::coord::Version(after).next_or_last()) != AddressCoverage::Missing",)),
            ("an admission starts the signed line after the head and the inherited cut",
             "RowAddressHistory::begun(head, self.inherited_version())?", ("RowAddressHistory::begun(Version(0), Version(0))?",)),
            ("every opened head checks where its line is signed from",
             "placement, self.admits_row_addresses())?;", ("placement, self.row_addresses.signed_from().is_some())?;",)),
            ("no fork opens signed from a version it inherits",
             "is_some_and(|from| from.0 <= born)", ("is_some_and(|from| from.0 < born)",)),
            ("a fork is signed from after the cut it inherits",
             "row_addresses.born(Version(census_cutoff))?", ("row_addresses.clone()",)),
            ("a replacement keeps the id each address was signed under",
             "row_addresses.continued_after(self.index.cut.basis.database_id(), self.index.cut.basis.version())?;\n", ("",)),
            ("a fork starts its signed row addresses at the selected parent cut",
             "row_addresses.born(Version(census_cutoff))?", ("row_addresses.born(Version(0))?",)),
            ("no typed row is erased whole, since such an erase signs no address",
             "if erases_typed_row_whole(effect) { return Err(crate::errors::invalid_record()); }", ("",)),
            ("a page over several places keeps the least receipts", "Keep::Replace => { receipts.pop_last(); }", ("Keep::Replace => {}",)),
            ("a full page ends before the last receipt it holds",
             "            receipts.pop_last();\n            receipts.last_key_value()", ("            receipts.last_key_value()",)),
            ("a page ends no later than any of its scans",
             "nomination.frontier.into_iter().chain(routed).min()", ("nomination.frontier.or(routed)",)),
            ("the key and the label fields stay reserved, never reused (SHARD-v2 R61)",
             "reserved 3, 7;", ("reserved 3;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "an address never carries a cell value", "RowSlot { table: table.clone(), writer_receipt: receipt",
            ("RowSlot { table: table.clone(), writer_receipt: receipt, cells: cells.clone(),",))
        self.check_forbidden_replacements(
            shell, "no row key or label in RowAddresses (authoring)", "RowSlot { table: table.clone(), writer_receipt: receipt",
            ("RowSlot { table: table.clone(), writer_receipt: receipt, row_key: Vec::new(),",
             "RowSlot { table: table.clone(), writer_receipt: receipt, label: Vec::new(),"))
        self.check_forbidden_replacements(
            shell, "no row key or label in RowAddresses (struct)", "pub cell: Cell,",
            ("pub cell: Cell,\n    pub row_key: Vec<u8>,", "pub cell: Cell,\n    pub label: Vec<u8>,"))
        self.check_forbidden_replacements(
            shell, "no row key or label in RowAddresses (proto)", "reserved 3, 7;",
            ("reserved 3, 7;\n  optional bytes row_key = 8;", "reserved 3, 7;\n  optional bytes label = 8;"))
        self.check_forbidden_replacements(
            shell, "an address holds no payload", "pub cell: Cell,", ("pub cell: Cell,\n    pub cells: Vec<u8>,",))

    def test_no_site_asks_a_place_for_its_owner(self):
        shell = "no-place-owner"
        self.check_forbidden_replacements(
            shell, "no production site asks a Place for its owner: a row asks by its cell, a place by owners_at or sole_owner_at",
            "fn session_resolution(request: &GuardedWrite) -> bool {",
            ("fn guessed_owner(&self) { self.ranges.owner(Place::Home); }\nfn session_resolution(request: &GuardedWrite) -> bool {",
             "fn guessed_owner(&self) { self.ranges.owner_at(Place::At([0; 4]), 0); }\nfn session_resolution(request: &GuardedWrite) -> bool {"))

    def test_a_read_across_shards_serves_each_owned_row_once(self):
        shell = "shard-shares"
        for law, original, replacement in (
            ("the captured cut comes from the filtered Home read",
             "self.read.cut()\n    }\n\n    pub fn basis", "self.read.head().cut()\n    }\n\n    pub fn basis"),
            ("a Home cap lowers the same filtered read",
             "read: self.read.with_system_time_cap(effective)?", "read: self.read"),
            ("The admitted Home read serves one whole partition",
             "vec![Partition::whole(capture.into_read())]", "vec![]"),
            ("shared partitions retain their own heads under the statement cap",
             "*partition = partition.clone().with_system_time_cap(effective)?;", "*partition = partition.clone();"),
            ("a narrowed snapshot keeps its partition's share",
             "partitions: vec![partition.clone()]",
             "partitions: vec![Partition::whole(partition.read().clone())]"),
            ("a narrowed snapshot keeps its partition's share",
             "self.partitions.iter().find(|held| std::ptr::eq(*held, partition))?",
             "self.partitions.iter().find(|held| std::ptr::eq(held.snapshot(), partition.snapshot()))?"),
            ("a read is shared iff some partition serves less than every row",
             "self.partitions.iter().any(|part| *part.share() != PartitionShare::Whole)",
             "self.partitions.len() > 1"),
            ("a partition whose share reads none of the table is skipped, and every other keeps its confinement",
             "let Some(confined) = partition.share().of_table(snapshot.placement(&scan.table.name.table)) else { continue };",
             "let confined = partition.share().of_table(snapshot.placement(&scan.table.name.table)).flatten();"),
            ("a statement cap lowers each partition to the cap, and a shared one also to its own head",
             "if shared { next.min(head.system_time) } else { next }", "if shared { head.system_time } else { next }"),
            ("a shared read takes no index acceleration",
             "scan.nullness.is_empty(), database.is_shared(), restricted, context.scan_iid_range.is_some(),",
             "scan.nullness.is_empty(), false, restricted, context.scan_iid_range.is_some(),"),
            ("an unaccelerated scan has no fragmenter",
             "accelerate.then(|| execution.context.catalog.fragmenter.clone()).flatten();",
             "execution.context.catalog.fragmenter.clone();"),
            ("the primary path confines the partition read to its share",
             "read.confined = self.confined;\n        Ok(read)", "Ok(read)"),
            ("only a database of one partition splits into fragments",
             "context.text_bindings.is_some(), database.partitions().len(),", "context.text_bindings.is_some(), 1,"),
            ("a confined scan admits only pages meeting its range", "let PageRange { lower, upper } = PageRange { lower, upper }.confined(self.read.confined);", ""),
            ("a confined scan clamps its task's rows to its range",
             "let PageRange { lower: range_lower, upper: range_upper } = task.range.confined(self.read.confined);", "let PageRange { lower: range_lower, upper: range_upper } = task.range;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_system_time_does_not_fall_with_versions_and_may_tie(self):
        shell = "version-time"
        for law, original, replacement in (
            ("a decision passes the check of its record before it is an append",
             "Appendable::after(head, recorded)", "Appendable::after(before, recorded)"),
            ("a record is checked against the head it is applied to",
             "let checked = Checked::after(self.head(), position, tx, &self.reports)?;\n            self.install_record(checked)",
             "let checked = Checked::after(self.head(), tx.receipt.basis.position(), tx, &self.reports)?;\n            self.install_record(checked)"),
            ("the receipt clock is checked once, against the cut and census floor of the same head, and its cut reaches adapter replay",
             "before.meta.census_fold().moment_time()", "Timestamp::MIN"),
            ("the next record of a group is checked under the metadata and placements this one leaves",
             "Arc::clone(before.catalog()), Arc::clone(meta)", "Arc::clone(before.catalog()), Arc::clone(&before.meta)"),
            ("the next record of a group is checked under the metadata and placements this one leaves",
             "before.snapshot().with_declared_placements(&placements)?", "before.snapshot().clone()"),
            ("the receipt clock is checked once, against the cut and census floor of the same head, and its cut reaches adapter replay",
             "receipt.timed_cut(), receipt.is_request_local(),", "receipt.timed_cut(), false,"),
            ("the receipt clock is checked once, against the cut and census floor of the same head, and its cut reaches adapter replay",
             "super::adapter_resolve::check_record(tx, before, order, reports)?;", ""),
            ("replay checks the decoded frame against the checked order",
             "if !frame.matches_order(&order)", "if false"),
            ("a decoded frame uses the checked database and order",
             "self.log == LogId::of(order.head().basis.database) && order.accepts(self.order)", "true"),
            ("a typed submit uses the decision time before trailing controls",
             "time: view.cut.predecessor_time(),", "time: Some(view.cut.system_time),"),
            ("a typed submit uses the decision time before trailing controls",
             "view.cut.frontier(view.head.applied_version())", "view.cut.basis.version()"),
            ("validation-only writes read through both cut and controls",
             "self.durable.cut().frontier(self.durable.head().applied_version())", "self.durable.head().applied_version()"),
            ("a read owner compares the requested version with both cut and controls",
             "if basis.version() > head.cut().frontier(head.applied_version()) {",
             "if basis.version() > head.cut().basis.version() {"),
            ("the codec takes and emits all nine order fields",
             "effective_observed: frame.effective_observed.take(),", "effective_observed: frame.observed.take(),"),
            ("the codec takes and emits all nine order fields",
             "frame.ordering_predecessor_time = self.ordering_predecessor_time;",
             "frame.ordering_predecessor_time = self.predecessor_time;"),
            ("a submit encodes the complete frame order", "fields.write_tail(&mut frame);", ""),
            ("only a time refusal requires a fallback observed assignment",
             ".open(timed_refusal).ok_or_else(invalid_frame)?", ".open(false).ok_or_else(invalid_frame)?"),
            ("an immutable split omits the prior order and writes the new fields on either side",
             "crate::model::OrderFields::take(&mut frame);", ""),
            ("an immutable split omits the prior order and writes the new fields on either side",
             "fields.write_tail(&mut order_tail);", "fields.write_tail(&mut order_head);"),
            ("rebound carries the supplied cut through the prepared frame and receipt",
             "frame.position, now, snapshot_cut.system_time, before_bound,", "frame.position, now, snapshot_cut.system_time, None,"),
            ("rebound carries the supplied cut through the prepared frame and receipt",
             "let encoded_frame = split_frame.encode_rebound(order);", "let encoded_frame = Vec::new();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            shell, "a time resolves to the last position whose batch time is at or below it",
            "Ok(TimeSelection::Surviving(search.answer()))", ("Ok(TimeSelection::Surviving(head))",),
        )
        self.check_rejected_replacements(
            shell, "a time resolves to the last position whose batch time is at or below it",
            "search = search.told(at, recorded_data_time(at).await?);\n        }\n        Ok(TimeSelection",
            ("search = search.told(at, None);\n        }\n        Ok(TimeSelection",
             "search = search.told(at, recorded_data_time(head).await?);\n        }\n        Ok(TimeSelection"),
        )
        self.check_rejected_replacements(
            shell, "an expired feed reports the first version at its time floor or the raised version",
            "let survivor = storage.first_surviving_version_at_or_after(home, floor_time).await?;\n        erase_step::surviving_floor(survivor, home.cut().basis.position(), seen, min_floor)",
            ("storage.batch_written_at(home, floor_time).await?",
             "let survivor = storage.first_surviving_version_at_or_after(home, floor_time).await?;\n        erase_step::surviving_floor(survivor, home.cut().basis.position(), seen, 0)"),
        )
        self.check_rejected_replacements(
            shell, "restore time resolves later versions before falling back to an inherited cut",
            "let opened = self.open_restore_basis(floor, BasisRequest::AsOf(time)).await?;",
            ("let opened = self.open_restore_basis(floor, BasisRequest::Exact(Version(floor.position))).await?;",),
        )
        self.check_rejected_replacements(
            shell, "restore time resolves later versions before falling back to an inherited cut",
            "step::inherited_floor(self.birth_version().await?.map(|version| version.0), floor.position)",
            ("self.birth_version().await?.map(|version| version.0)",),
        )
        self.check_rejected_replacements(
            shell, "an awake restore persists the validated version of its time cut",
            "position, cap: point.cap, marker_commit: Some(time), at: at_version.0",
            ("position: floor.position, cap: point.cap, marker_commit: Some(time), at: at_version.0",),
        )
        self.check_rejected_replacements(
            shell, "an awake restore judges its cut again behind the flush, under the pin it took before it",
            "require_kept_basis(floor.position, position)?;", ("",),
        )
        self.check_rejected_replacements(
            shell, "an awake restore judges its cut again behind the flush, under the pin it took before it",
            "let RewindPort { pin: _restore_pin, point, proof, recorded, .. } = port;",
            ("let RewindPort { pin: _, point, proof, recorded, .. } = port;",),
        )
        for original, mutant in (
            ("rewind_run::begin(false)", "rewind_run::begin(true)"),
            ("database.read_pins.pin(version,", "database.read_pins.pin(Version(0),"),
            ("Ask::Flush => self.flush().await?,", "Ask::Flush => (),"),
            ("Ask::Keep { position } => self.keep(position).await?,", "Ask::Keep { position } => self.keep(0).await?,"),
            ("history.open_restore_basis(floor, BasisRequest::Exact(Version(position))).await?;",
             "history.open_restore_basis(floor, BasisRequest::Exact(Version(floor.position))).await?;"),
        ):
            self.check_rejected_replacements(
                shell, "an awake restore judges its cut again behind the flush, under the pin it took before it",
                original, (mutant,),
            )
        self.check_forbidden_replacements(
            shell, "an inherited cut at the requested time cannot bypass the surviving version lookup",
            "let opened = self.open_restore_basis(floor, BasisRequest::AsOf(time)).await?;",
            ("if inherited.is_some() && floor.time_micros == Some(time.0) {\n            return Ok(TerminalCut { position: floor.position, time_micros: floor.time_micros });\n        }\n        let inherited_cut = None",),
        )
        self.check_rejected_replacements(
            shell, "an ordinal ending at the time floor is still retained",
            "held.ended.is_some_and(|ended| ended < floor)",
            ("held.ended.is_some_and(|ended| ended <= floor)",),
        )
        for name, law, original, mutant in (
            (shell, "a fork cap includes positioned assertions only through its time and version",
             "header.position.and_then(|position| u64::try_from(position.transaction.0).ok())", "None"),
            (shell, "a fork cap includes positioned assertions only through its time and version",
             "self.leaves(erase, header.system_from,", "self.leaves(false, header.system_from,"),
            (shell, "a fork caps signed section edits at their own commit version",
             "if !cap.includes(Timestamp(entry.time), Some(entry.at)) {", "if entry.time > cap.system_time.0 {"),
            (shell, "a merge deals each row it keeps to one output and writes every row it dealt",
             "in dealt.into_outputs() {\n                    outputs", "in dealt.into_outputs().into_iter().skip(1) {\n                    outputs"),
            (shell, "a fork rewrite clips file assertions using the inherited cap",
             "let clipped = cap.clip_page_event(event);", "let clipped = (!cap.hides(&event.header())).then_some(event);"),
            (shell, "a fork by time records its resolved version in the birth image",
             "step::needs_exact_cut(matches!(from, ForkFrom::Head), version.0, publication.frontier.0)", "step::needs_exact_cut(true, version.0, publication.frontier.0)"),
            (shell, "a fork by time records its resolved version in the birth image",
             "position: version.0,\n                time,\n                cap: self.point.cap,", "position: self.point.at,\n                time,\n                cap: self.point.cap,"),
            ("fold-subfolds", "a root pays for the whole schema before reading the prefix",
             "root_step::schema_image_size(full.len(), SCHEMA_WIDTH, tail.len(), isize::MAX as usize)",
             "root_step::schema_image_size(full.len(), SCHEMA_WIDTH, 0, isize::MAX as usize)"),
            ("fold-subfolds", "a root pays for the whole schema before reading the prefix",
             "require_schema_extent(slot, pages.len(), part.len())?;", ""),
            ("fold-subfolds", "the statistics are charged beside the head and schema before decoding",
             "held.saturating_add(series_catalog.held_bytes()), registers.largest()", "held, registers.largest()"),
            ("fold-subfolds", "the statistics are charged beside the head and schema before decoding",
             "root_step::held_root_bytes(head.bytes.len(), schema_page.bytes.len(), bytes.len())",
             "root_step::held_root_bytes(head.bytes.len(), 0, bytes.len())"),
            ("fold-subfolds", "the head settles its existing charge in place under the lock",
             "charge.settle_to(bytes).is_ok()", "charge.settle_to(0).is_ok()"),
            ("fold-subfolds", "the lowest cap of a reached basis root limits visibility",
             "ForkCap::of_file(self.caps.all(), self.caps.births(), survives, capped_at.0)", "ForkCap::of_file(self.caps.all(), self.caps.all(), survives, capped_at.0)"),
            ("fold-subfolds", "no restore caps a file of a table that survives it",
             "file_cap(rtdb_storage_encoding::id::survives_restore(table), capped_at)", "file_cap(false, capped_at)"),
            ("fold-subfolds", "a rebuilt census counts every row of a table that survives a restore",
             "if rtdb_storage_encoding::id::survives_restore(table) { head.cut() } else { cut }", "cut"),
            ("fold-subfolds", "only the retry receipts table survives a restore",
             "table.schema.as_str() == RECEIPTS_SCHEMA && table.table.as_str() == RECEIPTS_NAME",
             "table.schema.as_str() == RECEIPTS_SCHEMA || table.table.as_str() == RECEIPTS_NAME"),
            ("fold-subfolds", "replay refuses a merge that dropped receipts above the retry floor its state folded",
             "if !rtdb_fold_persisted::catalog::reclaims_below(&publication, self.transactions.head().meta.effective_retry_floor()) {",
             "if false {"),
            ("fold-subfolds", "replay refuses a merge that dropped rows a read before the table's last drop can show",
             "if !rtdb_fold_persisted::catalog::drops_only_dead(head.catalog(), &head.meta, publication, self.compaction_horizon()) {",
             "if false {"),
            ("fold-subfolds", "a folded rewrite without outputs is known by its retired inputs",
             "                    catalog.retired_at(record, version)\n                } else {", "                    false\n                } else {"),
            ("fold-subfolds", "a rewrite leaves out the rows a drop hides only below what the head and the horizon give",
             "permits_drop(claim, dead.map(|at| at.0))", "dead.is_some()"),
            ("fold-subfolds", "a rewrite leaves out the rows a drop hides only below what the head and the horizon give",
             "permits_drop(claim, dead.map(|at| at.0))", "permits_drop(None, dead.map(|at| at.0))"),
            ("fold-subfolds", "a rewrite reclaims receipts only below the writer's witnessed floor and leaves out rows only for reasons its head and planned ledgers give",
             "let erased = planned.has_erase();", "let erased = !planned.0.is_empty();"),
            ("fold-subfolds", "a rewrite reclaims receipts only below the writer's witnessed floor and leaves out rows only for reasons its head and planned ledgers give",
             "permits_reclaim(record.retry_floor().map(|floor| (floor.0).0), retry_floor.map(|time| time.0))",
             "permits_reclaim(None, retry_floor.map(|time| time.0))"),
            ("fold-subfolds", "a job leaves out the rows of a dropped table only below what the head hides at the planning horizon",
             "first_read.and_then(|first| meta.as_ref()?.dead_below(table, first))",
             "meta.as_ref().and_then(|meta| meta.dead_below(table, Timestamp::MAX))"),
            ("fold-subfolds", "a merge judges a row behind a drop by its recorded version, before the rows of one time meet",
             "header.position.is_some() && header.version().transaction_version() < below", "header.version().transaction_version() <= below"),
            ("fold-subfolds", "no offload takes a file with rows that a drop hides",
             "hidden.is_some_and(|below| file.first < below)", "false"),
            ("fold-subfolds", "the output of a rewrite past a drop starts at the bound",
             "record.dropped_below().map(|below| below.0));", "None);"),
            ("fold-subfolds", "a root keeps the highest retry floor its merges reclaimed under",
             "if let Some(floor) = record.retry_floor() { next.root.fold.fold_reclaimed(floor.0); }", ""),
            ("fold-subfolds", "no head opens below the retry floor its image reclaimed under",
             "!self.root.fold.reclaimed_within(head.effective_retry_floor())", "false"),
            ("fold-subfolds", "fork definitions are selected at the cap and rebased to the child",
             "defined.line().reached_by(cap.position)", "defined.line().set_by(cap.system_time.0)"),
            ("terminal-successor", "the manifest records the birth cut before publishing the birth root",
             "Birth::fork(version.0,",
             "Birth::fork(fork.at,"),
            ("terminal-successor", "the child’s manifest precedes its entry in the parent’s child index",
             "change_child(store, accepted.database, child, ChildChange::Link(accepted)).await", "Ok(())"),
            ("terminal-successor", "the successor lookup distinguishes a fork a different birth and a missing manifest",
             "None => ChildBirth::Unrecorded,", "None => ChildBirth::NotForked,"),
            ("terminal-successor", "a declared-loss birth records the inherited prefix before publishing its root",
             ".born_of.map(|parent| Version(parent.source_through))", ".born_of.map(|_| Version(u64::MAX))"),
        ):
            self.check_rejected_replacements(name, law, original, (mutant,))
        for law, original, mutant in (
            ("at tied event times the transaction version precedes the duplicate ordinal check",
             "row_step::meet(held, (time.0, bucket, ordinal),", "row_step::meet(held, (time.0, 0, ordinal),"),
            ("at tied event times the transaction version precedes the duplicate ordinal check",
             "(header.iid.cmp(&iid), row)", "(header.iid.cmp(&iid), Row { last: (row.last.0, 0, row.last.2), ..row })"),
            ("positioned buckets start strictly above unpositioned commits",
             "event_order::precedence(self.system_from, position, self.commit_position)",
             "event_order::precedence(self.system_from, position, 0)"),
            ("settled histories use full event precedence",
             "order: (system.0, order), lo", "order: (system.0, (0, order.1)), lo"),
            ("retained event reads order by full event precedence",
             "fn newest_first(events: &mut [StoredEvent]) {\n    events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));",
             "fn newest_first(events: &mut [StoredEvent]) {\n    events.sort_by_key(|event| std::cmp::Reverse(event.system_from));"),
            ("page and scalar headers decode the same optional position",
             "Self::decode_position(event_positions, row)?", "None"),
            ("page and scalar headers decode the same optional position",
             "Self::decode_position(Some(positions), row)", "Ok(None)"),
            ("index derivation applies events in full precedence order",
             "!iids.insert(event.header().iid)", "false"),
            ("index derivation applies events in full precedence order",
             "let events = replay_events(events)?;", "let events: Vec<_> = events.into_iter().collect();"),
            ("text rebuild consumes one checked row history",
             "let events = replay_events(events)?;", "let events: Vec<_> = events.iter().collect();"),
            ("text rebuild consumes one checked row history",
             "event.iid != first.iid", "false"),
            ("index file derivation selects positioned source events from the file",
             "(event.header().version(), event.valid_time.lower())", "(event.header().version(), Timestamp::MIN)"),
            ("index file derivation selects positioned source events from the file",
             "slot.map(Option::take)", "slot.map(|slot| *slot)"),
            ("index file derivation selects positioned source events from the file",
             "claims(held, original.is_some(), same)", "claims(held, true, same)"),
            ("index file derivation selects positioned source events from the file",
             "Claim::Refused => Err(inconsistent()),", "Claim::Refused => Ok(false),"),
            ("index file derivation selects positioned source events from the file",
             "if owned.values().any(Option::is_some)", "if false"),
            ("index file derivation selects positioned source events from the file",
             "original.retained_history_fingerprint()?", "event.retained_history_fingerprint()?"),
            ("index derivation applies events in full precedence order",
             "(header.precedence(), header.valid_time.lower())", "(header.precedence(), Timestamp::MIN)"),
            ("index derivation applies events in full precedence order",
             "events.sort_by_key(|event| replay_order(*event));",
             "events.sort_by_key(|event| (event.system_from, event.header().ordinal()));"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            shell, "compaction prunes closed cells only strictly before the first retained time",
            "super::horizon_step::last_prunable(horizon.map(|floor| floor.0))",
            ("horizon.map(|floor| floor.0)", "horizon.map(|floor| floor.0.wrapping_sub(1))"),
        )
        for law, original, mutant in (
            ('a range repair uses the positioned erase boundary for its rows',
             "visible: readable_at(self.head, table, event, end.time, Some(end.at), scope),",
             "visible: readable_at(self.head, table, event, end.time, None, scope),"),
            ('a range repair uses the positioned erase boundary for its rows',
             "event_at_or_before(event, end.time, Some(end.at)) && of_generation(event, generation)",
             "event.system_from <= end.time && of_generation(event, generation)"),
            ('a range repair uses the positioned erase boundary for its rows',
             'point_of(event).is_through(LinePoint { version: position, time: time.0 })', 'point_of(event).is_through(LinePoint { version: None, time: time.0 })'),
            ("both named and unnamed ledger boundaries project the issuer's version onto the receiving history",
             "let at = self.order.erase_on_history(boundary.issuer, boundary.version.0)?;", "let at = boundary.version;"),
            ("a row erase covers versions by full event precedence",
             "self.0.covers(event.header().precedence())", "self.0.covers((event.system_from, (0, 0)))"),
            ("a positioned row takes its origin from the write version before any time lookup",
             "let position = u64::try_from(header.position?.transaction.0).ok()?;", "let position = 0;"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for name, law, original, mutant in (
            (shell, "a captured read carries the exact version into the primary snapshot and its label declarations",
             "snapshot.with_position_cap(Version(position))", "snapshot"),
            (shell, "a captured read carries the exact version into the primary snapshot and its label declarations",
             "meta.tables_at_version(version)", "meta.tables_at(meta.head().system_time)"),
            (shell, "both scan and covered-page pruning respect the selected position",
             " && self.read.snapshot.admits_event_position(&anchor)", ""),
            (shell, "both scan and covered-page pruning respect the selected position",
             "PageHide { cap }.clip_header(anchor)", "Some(anchor)"),
            (shell, "both scan and covered-page pruning respect the selected position",
             "caps[place].clip_header(head.header)", "Some(head.header)"),
            (shell, "both scan and covered-page pruning respect the selected position",
             "if !self.read.snapshot.admits_event_position(&head.header)", "if false"),
            (shell, "published text epochs cannot cover an exact erase later than the selected version",
             "read_w50_step::outside_cut(version.map(|v| v.0), at.0)", "position > at.0"),
            (shell, "published text epochs cannot cover an exact erase later than the selected version",
             "erasures.named_rows(&key.table, |left| later(left.issuer, left.position))", "erasures.named_rows(&key.table, |_| false)"),
            ("text-statistics-epoch", "an unapplied ancestor mask refuses the old text statistics",
             "head.meta.definition_at_version(&key.table, at).and_then(|table| table.visibility.as_ref())",
             "head.meta.scope_column_at(&key.table, system_time)"),
        ):
            self.check_rejected_replacements(name, law, original, (mutant,))
        law = "a feed window over a version that records its position is a window over positions"
        window = "rtdb_changes::changes::within(position, self.after, self.through, self.request.after_event.is_some())"
        self.check_rejected_replacements(shell, law, window, (
            window.replace("self.after,", "0,"),
            window.replace("self.through,", "u64::MAX,"),
            window.replace("self.request.after_event.is_some()", "false"),
        ))
        self.check_rejected_replacements(
            shell, law, "recorded.map_or_else(|| includes_time(event.system_from), includes)",
            ("includes_time(event.system_from)",),
        )
        self.check_rejected_replacements(
            shell, "typed exact visibility selects the declaration by version",
            "meta.definition_at_version(table, basis.version())?.visibility.as_ref()",
            ("meta.table(table)?.visibility.as_ref()", "meta.definition_at(table, head.cut().system_time)?.visibility.as_ref()"),
        )
        self.check_rejected_replacements(
            shell, "typed exact generation selects the declaration by version",
            "self.meta.definition_at_version(table, cut.basis.version()).map_or(0, |definition| definition.generation)",
            ("self.meta.definition_at(table, cut.system_time).map_or(0, |definition| definition.generation)",),
        )
        self.check_rejected_replacements(
            shell, "a positioned row change is after a SQL claim only by version",
            "crate::claim_step::written_after(cut.basis.position(), cut.system_time.0, position, time.0)",
            ("time > cut.system_time", "crate::claim_step::written_after(cut.basis.position(), cut.system_time.0, None, time.0)"),
        )
        self.check_rejected_replacements(
            shell, "the SQL claim tests an erase by its recorded version too",
            "matches!(event.operation, StoredOperation::Erase) && later(record)",
            ("matches!(event.operation, StoredOperation::Erase) && event.system_from > at.system_time",),
        )
        for law, original, mutant in (
            ("a typed unchanged guard separates later writes and basis images by version",
             "at: at.map(|at| at.0), written: event", "at: at.filter(|at| at.0 > since.0 + 1).map(|at| at.0), written: event"),
            ("a typed unchanged guard separates later writes and basis images by version",
             "Err(error) => rows_w41_step::hidden_position(masks.hidden_at_both_ends(), error),", "Err(_) => Ok(None),"),
            ("a typed unchanged guard checks definition writes after its version",
             "for event in view.reads.since(&registry, iid, since.0)? {\n",
             "for event in view.reads.since(&registry, iid, since.0)?.iter().take(1) {\n"),
            ("a typed witness emits commits after its cut by version",
             "let committed = |event: &StoredEvent| crate::record_effect::event_after(event, after);",
             "let committed = |event: &StoredEvent| event.system_from > after.system_time;"),
            ("positioned guard events use the transaction version in the cut comparison",
             "crate::claim_step::numbered(position.transaction.0)",
             "crate::claim_step::numbered(0)"),
            ("positioned guard events use the transaction version in the cut comparison",
             "written_after(event_version(event), event.system_from, cut)\n}",
             "written_after(None, event.system_from, cut)\n}"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_home_replay_cannot_append_an_idle_marker(self):
        self.check_forbidden_replacements("home-mark",
            "no shard writer or home appends an idle marker, and no replay or read knows one (SHARD-v2 §3)",
            "receipt = self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;",
            ("append_idle_marker();\nreceipt = self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;",))
        self.check_forbidden_replacements("home-mark",
            "a database of one stream writes no Mark (SHARD-v2 §9): only home's own Mark writer builds the record",
            "pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {",
            ("pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {\n        let _ = ShardRecord::Mark { w: 0 };",))

    def test_shared_batch_time_ports_stay_on_the_version_line(self):
        for law, original, mutant in (
            ("shared time lookup accepts only a logical version",
             "async fn recorded_batch(\n    head: &crate::HeadState, storage: &Arc<BufferPool>, version: Version,",
             "async fn recorded_batch(\n    head: &crate::HeadState, storage: &Arc<BufferPool>, version: Lsn,"),
            ("a batch that a restore took back never answers for a version",
             "let Some(cap) = undone else { return Ok(Some((iid, time))); };", "let Some(cap) = undone else { return Ok(None); };"),
            ("a capped file shows no batch after its cut",
             "cap.map_or(through.0, |cap| cap.last_version(through.0))", "through.0"),
            ("the shared cache only serves a durable stream without batch erasures",
             "snapshot.lineage_erasures().names_rows_of(&batches_table())", "false"),
            ("the transaction probe checks its cap and live clock before opening a segment",
             "basis.system_time.0, cap, head)", "basis.system_time.0, None, head)"),
            ("the first exact segment row settles even a malformed clock",
             "return Ok(asked::Evidence::Row(event_batch_time(&event.operation)));", "continue;"),
            ("predecessor files confirm only the exact requested row",
             "asked::exact_row(&event.iid.0, &target.0)", "true"),
            ("a cached batch that a restore took back is looked up again",
             "asked::cached_answer(cached, undone)", "asked::cached_answer(cached, None)"),
            ("a cached batch that a restore took back is looked up again",
             "cached.flatten().and_then(|(at, _)| head.undone_cap(at))", "head.undone_cap(version.0)"),
            ("persisted traversal consumes both window bounds and keeps closure results settled",
             "self.scan = self.scan.persisted(from, to);", "self.scan = self.scan.persisted(from, i64::MAX);"),
            ("a history starts with an empty prefix and exposes only a settled stop time",
             "filter(|_| self.scan.settled())", "filter(|_| true)"),
            ("every accepted event enters the same history",
             "for event in events {\n        if history.wants(&event.header()) { history.insert(event); }",
             "for event in events {\n        history.insert(event);"),
            ("shared time selectors return logical versions",
             "asked::written_at(first.map(|at| at.0), head.cut().basis.version().0)", "asked::written_at(first.map(|at| at.0), 0)"),
            ("shared time selectors return logical versions",
             "pub async fn batch_written_at(head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version>",
             "pub async fn batch_written_at(head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Lsn>"),
        ):
            self.check_rejected_replacements("version-time", law, original, (mutant,))

    def test_producer_relative_erase_checks_stay_sound(self):
        shell = "merge-readmission"
        for law, original, replacement in (
            ("a fork starts a separate version line and persists it in the root",
             "next.root.version_line = child;", ""),
            ("a publication takes the logical version line from the catalog separately from its admission producer",
             ".publish(at, self.root.database_id, self.root.version_line, record)",
             ".publish(at, self.root.database_id, self.root.database_id, record)"),
            ("catalog pages retain the original publication catalog through checkpoint and install",
             "source_catalog: life.source_catalog.0,", "source_catalog: life.producer.0,"),
            ("catalog pages retain the original publication catalog through checkpoint and install",
             "source_catalog: SpaceId(life.source_catalog)", "source_catalog: SpaceId(life.producer)"),
            ("every publication judges each input that it reads by its admission in this catalog",
             "rule::Lifetime { admitted: life.admitted_in(own),", "rule::Lifetime { admitted: life.admitted,"),
            ("a derived publication judges the tries that it adds to and a file publication its inputs",
             "live: true, admitted: life.admitted_in(own),", "live: true, admitted: life.admitted,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_birth_refuses_a_file_past_its_cap(self):
        self.check_rejected_replacements(
            "birth-compose", "a birth refuses an image with a table flushed past the version its cap stands at",
            "if !self.image_complete(basis) {",
            ("if false {", "if !self.image_complete(self.frontier()) {", "if self.image_complete(basis) {"),
        )
        self.check_rejected_replacements(
            "birth-compose", "a birth refuses an image with a table flushed past the version its cap stands at",
            'INSTALL_REFUSED, "The source catalog holds', ('FORK_PAST_ROOT, "The source catalog holds',),
        )

    def test_restore_and_fork_keep_the_content_cut(self):
        shell = "restore-fork-cut-t-regression"
        for law, original, replacement in (
            ("CUT-T restore judges the folded head's cut and passes the restore cap through",
             "restore.require_goes_back(head, self.lineage())?;", ""),
            ("CUT-T in-place restore keeps the content cut's time and version in lineage",
             "self.record_restore(restore);\n        self.caps.add_restore(ForkCap { at, position, system_time: cap, valid_time: None });", "self.record_restore(restore);\n        self.caps.add_restore(ForkCap { at, position: at, system_time: cap, valid_time: None });"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_birth_root_coordinates(self):
        shell = "birth-root-coordinates"
        for law, original, replacement in (
            ("offload checks the existing archive against the candidate cap and edge",
             "decision::defer_offload(through.0, birth, top, edge,", "decision::defer_offload(through.0, None, top, edge,"),
            ("offload checks the existing archive against the candidate cap and edge",
             "self.held_archive().any(|held| held.waits_for(top, edge))", "self.held_archive().all(|held| held.waits_for(top, edge))"),
            ("the placed birth refuses a home image beyond the root version (§5.0)",
             "!step::root_covers(head.basis.order(frontier))", "head.basis.version().0 > at.0"),
            ("the placed birth refuses a home image beyond the root version (§5.0)",
             "!step::root_covers(head.basis.order(frontier))", "head.basis.version() > root.version"),
            ("the new line is distinct from the parent and ancestors",
             "ancestor.database_id == child", "false"),
            ("an undone position cannot become a fork cut",
             "parent.check_not_undone(cut.basis.position())?;", ""),
            ("the placed birth refuses a cut beyond the root version (§5.0)",
             "cut.basis.order(frontier), cut.system_time.0", "Some(std::cmp::Ordering::Equal), cut.system_time.0"),
            ("the placed birth refuses a cut beyond the line time at the root (§5.0)",
             "cut.system_time.0, root.time.0)", "cut.system_time.0, cut.system_time.0)"),
            ("a single-root fork delegates with the aligned version and parent time (§5.0)",
             "BirthRoot { version: Version(at), time: parent.head().system_time }",
             "BirthRoot { version: Version(at + 1), time: parent.head().system_time }"),
            ("the child head stands at the version of its root and the root's time (§5.0a)",
             "meta.advance(Cut { basis: Basis::new(child, root.version.0), system_time: root.time })",
             "meta.advance(Cut { basis: Basis::new(child, at.0), system_time: root.time })"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_opaque_operation_has_one_owner_and_refuses_uninstalled(self):
        for law, original, mutants in (
            ("the operation family keeps its identity and carries only the tag and original bytes",
             "Extension { tag: u32, bytes: Vec<u8> },",
             ("Extension { tag: u32, bytes: Vec<u8>, digest: [u8; 32] },",)),
            ("the aligned codec refuses critical operations typed",
             "fn project_extension(&self, _: &Record) -> Result<RecordProjection> {\n        Err(extension_unsupported())",
             ("fn project_extension(&self, _: &Record) -> Result<RecordProjection> {\n        Ok(RecordProjection::None)",)),
            ("the base validates the one outer field before it may be carried",
             "operation::tag_of(bytes).map_err(|why| invalid(why.reason()))",
             ("operation::tag_of(bytes).or(Ok(0))",)),
            ("the old outer Reservation tag 59 refuses before decoding (P11)",
             "if tag == 59 {", ("if false {",)),
        ):
            self.check_rejected_replacements("reservation-order" if law.startswith("the old outer") else "record-extension",
                                             law, original, mutants)
        self.check_forbidden_replacements(
            "record-extension", "the shared operation family cannot select the placed runtime",
            '|| same_name(family, RETIRED_RESTORE_CAUSE)', ('|| same_name(family, "rtdb.format.ShardOperation")',),
        )

    def test_the_host_installs_the_placed_record_facts(self):
        for law, original, mutant in (
            ("the host copies the selected record facts into pool ports",
             "OpenerInterpreters::aligned()",
             "unconfigured_interpreters()"),
            ("the opener installs the selected record facts on the database log",
             "self.frame_facts(), self.interpreters.records)", "self.frame_facts(), &rtdb_format_keys::log_record::AlignedRecordFacts)"),
            ("the retained record decoder uses the database's installed record facts",
             "codec.validate_retained_operation(&operation, header, at)?;", ""),
            ("aligned facts refuse before opening a critical operation",
             "fn require_extension(&self) -> Result<()> {\n        Err(extension_unsupported())",
             "fn require_extension(&self) -> Result<()> {\n        Ok(())"),
        ):
            self.check_rejected_replacements("record-extension", law, original, (mutant,))

    def test_placed_frame_header_fields_are_forbidden_outside_the_extension(self):
        self.check_forbidden_replacements(
            "frame-facts", "L2 only the shard extension reads placed frame-header fields",
            "if StoredFrame::decode(&frame.body)?.opening.header.requires_extension() {",
            ("if StoredFrame::decode(&frame.body)?.opening.header.placed() {",
             "if StoredFrame::decode(&frame.body)?.opening.header.control().is_some() {",
             "if let ContinuingTime::Pending(_) = StoredFrame::decode(&frame.body)?.opening.header.time {",
             "if let PlacedTime::Terminal(_) = StoredFrame::decode(&frame.body)?.opening.header.time {",
             "if PlacedFrameHeader::decode(bytes)?.placed {",
             "if StoredFrame::decode(&frame.body)?.opening.header.extension_bytes().is_some() {"),
        )

    def test_verified_frame_facts_reject_altered_admission(self):
        for shell, law, original, mutants in (
            ("frame-facts", "each fact takes exactly one verified opening",
             "fn home_version(&self, frame: &VerifiedOpening) -> Result<Version>;",
             ("fn home_version(&self, frame: &VerifiedOpening, roster: &Roster) -> Result<Version>;",
              "fn home_version(&self, frame: &VerifiedOpening, next: &VerifiedOpening) -> Result<Version>;")),
            ("frame-facts", "L6 fence time takes exactly one verified opening",
             "fn fence_time(&self, frame: &VerifiedOpening) -> Result<FenceTime>;",
             ("fn fence_time(&self, frame: &VerifiedOpening, catalog: &Catalog) -> Result<FenceTime>;",
              "fn fence_time(&self, frame: &VerifiedOpening, next: &VerifiedOpening) -> Result<FenceTime>;")),
            ("frame-facts", "every aligned projection refuses uninstalled critical frames typed",
             "if header.requires_extension() {", ("if false {",)),
            ("frame-facts", "a verified opening has private fields and is built after seal authentication",
             "crate::writer_evidence::authenticate_frame(genesis, seal, &opening, payload, path, at, replication)?;",
             ("", "crate::writer_evidence::authenticate_frame(genesis, seal, &opening, payload, path, at, Replication::LocalSingleKeeper)?;")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for projection, answer, unread in (
            ("home_version", "Version", "Version(0)"),
            ("clock", "FrameClock", "FrameClock::Untimed"),
            ("restore_commitment", "Option<RestoreCommitment>", "None"),
            ("fence_time", "FenceTime", "FenceTime::Skip"),
            ("birth", "Option<rtdb_history::lineage::Birth>", "None"),
        ):
            before = f"fn {projection}(&self, frame: &VerifiedOpening) -> Result<{answer}> {{\n        let header = &frame.opening().header;\n"
            self.check_rejected_replacements(
                "frame-facts", "every aligned projection refuses uninstalled critical frames typed",
                before + "        require_aligned(header)?;", (before, before + f"        return Ok({unread});"),
            )
        self.check_forbidden_replacements(
            "frame-facts", "evidence services obtain frame facts through the installed interpreter",
            "let (sealed, frame) = encode_frame(&committed_frame(packet, at)?)?;", ("frame.opening().header.system_time()",),
        )
        self.check_forbidden_replacements(
            "frame-facts", "a version comes from a log position only through the frame coordinates",
            "let version = |at| lowest.version(at).map_err(|_| Invalid::Malformed);",
            ("let version = |_: Lsn| Ok(Version(seal.last.0));", "let version = |_: Lsn| lowest.version(Lsn(opened.version.0));"),
        )
        self.check_forbidden_replacements(
            "frame-facts", "an adapter turns a wire cut into a log position only where the wire names one",
            "    let version = Version(cut.told().map_err(|_| invalid())?.position);", ("    let version = Version(Lsn(cut.position).0);",),
        )
        for shell in ("restore-receipt-coordinates",):
            self.check_rejected_replacements(
                shell, "restore source admission propagates log and frame refusals before comparing the opening",
                "Err(refusal) => Err(refusal.anomaly()),",
                ("Err(_) => Ok(None),",),
            )

    def test_history_boundaries_are_required_by_every_floor_and_undo_reader(self):
        for shell in ("restorable-floor", "floor-evidence", "hold-undone-everywhere", "restore-scales"):
            with self.subTest(shell=shell):
                self.assertIn("history-boundaries", json.loads((RULES / f"{shell}.json").read_text())["requires"])

    def test_history_boundaries_use_verified_packets_and_walk_the_restore_chain_by_version(self):
        for law, original, mutant in (
            ("history pages check retention before reading and again before returning packets",
             "self.require_page_kept(history, after, through).await?;\n        let start =", "let start ="),
            ("history pages check retention before reading and again before returning packets",
             "page_step::packet_cursor_step(at, packet.first().0, packet.last().0)", "Some(packet.last().0)"),
            ("both requested boundaries are checked against the latest committed restore",
             "asked.first.into_iter().chain(asked.last)", "asked.first.into_iter()"),
            ("both requested boundaries are checked against the latest committed restore",
             "self.undone(history, last.clone(), version).await?", "self.undone(history, last.clone(), Version(boundary.0)).await?"),
            ("both requested boundaries are checked against the latest committed restore",
             "return Err(HistoryError::Undone(mark));", "return Ok(());"),
            ("undo uses the frame version at the requested position in the archive or the scoped log",
             "packet.frame(at).map(|frame| frame.cut.version())", "packet.frames().first().map(|frame| frame.cut.version())"),
            ("undo uses the frame version at the requested position in the archive or the scoped log",
             "Ok(frame.cut.version())", "Ok(Version(at.0))"),
            ("undo follows previous markers until a covering interval or a lower marker",
             "fields.previous_marker else", "None else"),
            ("undo follows previous markers until a covering interval or a lower marker",
             "marker: fields.marker_version.0", "marker: fields.marker_position.0"),
            ("the archive cut uses the requested database and position",
             "self.archive(log, db).cut(at)", "self.archive(log, db).cut(Lsn(1))"),
            ("the latest restore opens by position or refuses missing evidence",
             "at, log.log.as_ref()).await?.ok_or(HistoryError::Unsealable)", "at, log.log.as_ref()).await?.ok_or(HistoryError::Discontinuous)"),
            ("older restores open by marker version or refuse missing evidence",
             "version, log.log.as_ref()).await?.ok_or(HistoryError::Unsealable)", "version, log.log.as_ref()).await?.ok_or(HistoryError::Discontinuous)"),
            ("the archive uses the database and scoped log supplied by the history reader",
             "&self.domain, db.0, log.log.as_ref()", "&self.domain, Default::default(), log.log.as_ref()"),
            ("the archive selects the pack containing the requested position",
             "index_step::cut_pack_step(&manifest.packs, manifest.retired_through, at)", "manifest.packs.first()"),
            ("a cut reads one packet at the exact position",
             "self.page(range, key, at, at, 1)", "self.page(range, key, range.first, at, 1)"),
            ("only missing objects can leave a page absent",
             "error.code.is(&rtdb_unit_contract::error::MISSING_OBJECT), error", "true, error"),
            ("the archive reads the indexed range containing the requested endpoints",
             "slot.first <= through", "slot.first <= range.last"),
            ("every decoded packet matches its slot and passes verification before release",
             "self.verified(&packet)?;", ""),
            ("the archive checks packet ownership and the commit proof against its log",
             "packet.database().uuid().as_u128(), self.database.as_u128()", "self.database.as_u128(), self.database.as_u128()"),
            ("frame lookup indexes from the first position of the packet",
             "self.frames.get(usize::try_from(offset).ok()?)", "self.frames.first()"),
            ("the proof covers all payloads and returns the packet database and end",
             "log.verify_payloads(&batch, &self.proof)", "log.verify_commit_proof(self.database, &self.proof)"),
            ("the append proof names the batch database and first position",
             "logkeeper::Lsn(batch.at.0)", "logkeeper::Lsn(1)"),
            ("the committed marker binds the restore digest and version",
             "!self.opening.verifies_digest(digest)?", "false"),
            ("the retained index resolves the requested marker version",
             "!address::at_version(version, &restore.opening.fields)", "false"),
            ("the indexed opening verifies at its stored position",
             "if !address::at_position(true, at, &restore.opening.fields)", "if false"),
        ):
            self.check_rejected_replacements("history-boundaries", law, original, (mutant,))

    def test_frame_reads_check_the_signed_opening_and_do_not_reseal(self):
        for original, replacement in (
            ("u128::from_be_bytes(parsed.database), genesis.log_ref.log.0,", "genesis.log_ref.log.0, genesis.log_ref.log.0,"),
            ("parsed.at, rtdb_storage_encoding::coord::Lsn(at.0)", "at.0, rtdb_storage_encoding::coord::Lsn(at.0)"),
            ("parsed.stored.opening == *self", "true"),
            ("parsed.stored.opening == *self, parsed.version,", "parsed.stored.opening == *self, parsed.at,"),
            ("if FrameHeader::decode(&encoded)? != self.header {", "if false {"),
            ("let tag = crate::stored_frame::opaque_tag(payload);", "let tag = self.commitment()?;"),
        ):
            self.check_rejected_replacements(
                "frame-commitment", "certificate openings must name the segment whose seal they open", original, (replacement,),
            )
        for law, original, replacement in (
            ("certificate openings must name the segment whose seal they open",
             "self.header.segment().0, genesis.id().0, self.batch_position", "genesis.id().0, genesis.id().0, self.batch_position"),
            ("certificate openings must name the segment whose seal they open",
             "self.batch_position(genesis, seal, path.index).map(|position| position.0), at.0,", "Some(at.0), at.0,"),
            ("point and packet placement bind the signed span and the birth identity",
             "genesis.log_ref.log.0, u128::from_be_bytes(birth.database().0)", "genesis.log_ref.log.0, genesis.log_ref.log.0"),
            ("point and packet placement bind the signed span and the birth identity",
             "birth.created().map(|(_, epoch)| epoch.0)", "None"),
            ("point and packet placement bind the signed span and the birth identity",
             "seal.last.0, index, birth.is_some()", "seal.last.0, index, false"),
            ("certificate openings must name the segment whose seal they open",
             "genesis.well_formed_with_replication(replication), &tag,",
             "genesis.well_formed_with_replication(logkeeper_contract::Replication::LocalSingleKeeper), &tag,"),
            ("certificate openings must name the segment whose seal they open",
             "path.opens(seal, tag)\n                    && ", ""),
            ("certificate openings must name the segment whose seal they open",
             "header.last_allowed, header.id(), &header.segment_key)", "header.last_allowed, seal.segment_id, &header.segment_key)"),
            ("the erased answer and decision cut name the requested database",
             "step::same_database(&decided.database, &self.database)", "step::same_database(&decided.database, &decided.database)"),
            ("unsigned replies refuse foreign envelopes and recorded evidence before accepting positions",
             "step::unsigned_header(&reply.database_id, &self.database, reply.refusal_evidence.is_some())",
             "step::unsigned_header(&reply.database_id, &self.database, false)"),
            ("unsigned replies refuse foreign envelopes and recorded evidence before accepting positions",
             "step::same_database(&cut.database, &self.database)", "step::same_database(&cut.database, &cut.database)"),
            ("an unsigned validation takes the checked cut",
             "position: position(&validated.cut)?", "position: 0"),
            ("a reply's frame is opened at the cut it states and gives the decision its header signs",
             "let signed = opened.decision;", "let signed = None;"),
            ("a reply's writer is admitted by the segment check",
             "|(frame, _): &Opened| self.admit_writer(frame),", "|_: &Opened| Ok(()),"),
            ("a reply's statement is the commitment of the request sent, under the caller's own receipt key",
             "commitment(&Binding { salt, request: request.digest() }, &key, outcome)", "commitment(&Binding { salt, request: request.digest() }, request.key(), outcome)"),
            ("a reply's commit is judged by the proof it carries",
             "proof_suffices(strict, evidence == CommitEvidence::KeeperQuorum)", "proof_suffices(strict, evidence.is_committed())"),
            ("a reply's commit is judged by the proof it carries",
             "let strict = request.requirement == rtdb_frame_evidence::commit_proof::CommitRequirement::KeeperQuorum;",
             "let strict = !replayed && request.requirement == rtdb_frame_evidence::commit_proof::CommitRequirement::KeeperQuorum;"),
            ("an opening claimed by keeper quorum cannot use a writer attestation",
             "proof_suffices(true, self.evidence == CommitEvidence::KeeperQuorum)", "proof_suffices(true, self.evidence.is_committed())"),
            ("a reply's commit is judged by the proof it carries",
             "replayed, Invalid::Ack.anomaly(), Invalid::Downgrade.anomaly(),",
             "true, Invalid::Ack.anomaly(), Invalid::Downgrade.anomaly(),"),
            ("a reply's commit is judged by the proof it carries",
             "&frame.commit_verifier(self.writers), commit, self.database, opened.version, opened.header_digest,",
             "&frame.commit_verifier(self.writers), None, self.database, opened.version, opened.header_digest,"),
            ("a reply's commit is judged by the proof it carries",
             "commit, self.database, opened.version, opened.header_digest,",
             "commit, self.database, opened.version, [0; 32],"),
            ("the opened decision is the one the verified header signs",
             "Ok((signed, opening.opening().header.decision_digest()))", "Ok((signed, frame.opening.header.decision_digest()))"),
            ("the decrypted salt and payload must recompute the commitment",
             "header.digest() != payload.digest() || header.commitment(&payload.leaf())? != *commit", "false"),
            ("the production open reads a fresh key and verifies the payload",
             "let keys = match self.keys.fresh_assignment(&name, seal).await {",
             "let keys = match self.keys.lease(&name, seal).await.map(|(keys, _)| keys) {"),
            ("the production open reads a fresh key and verifies the payload",
             "RecordPayload::open(&keys, &name, bytes, header, commit)",
             "let Some(payload) = RecordPayload::open(&keys, &name, bytes, header, commit)? else { return Ok(None); };\n"
             "        let _ = self.seal(address, &payload).await?;\n        Ok(Some(payload))"),
            ("record construction draws on the owning keyrings",
             "RecordPayload::new(plaintext, self.keys.entropy().as_ref())",
             "RecordPayload::new(plaintext, rtdb_effects::system::entropy().as_ref())"),
            ("the writer prefixes plaintext with a fresh salt",
             "entropy.fill_bytes(&mut *salt).map_err(|_| rtdb_value::errors::entropy_failed())?;", ""),
            ("the write adapter seals a new payload once",
             "let sealed = self.keys.seal(address, &payload).await?;", "let sealed = Bytes::new();"),
            ("the patch encodes the redacted batch and hashes only its page bytes",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length, memory)?",
             "encode_padded_page(schema.as_ref(), &batch, metadata_length, body_length, memory)?"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_branch_requires_the_signed_parent_version(self):
        self.check_rejected_replacements(
            "frame-commitment", "a branch signs only the parent database and version",
            "BranchRecord { database: from.database.0, version: from.version.0 }",
            ("BranchRecord { database: from.database.0, version: 0 }",),
        )

    def test_public_fork_birth_does_not_append_the_selection(self):
        self.check_rejected_replacements(
            "frame-commitment", "the commitment binds the encoded header and opaque record leaf",
            "if Self::decode(&encoded)? != *self {", ("if false {",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "a fork header commits the canonical birth",
            "let bytes = birth.canonical_bytes();",
            ("let mut bytes = birth.canonical_bytes();\n"
             "                if let Some(filter) = &birth.filter { bytes.extend(filter.split_bytes()?); }",),
        )

    def test_restored_puncture_exemption_requires_decoded_record_kind(self):
        decoded_check = (
            "let evidence = if opening.header.restore_digest()?.is_some() {\n"
            "            let commit = opening.commitment()?;\n"
            "            match self.open_payload(at, opening, &commit, sealed, OpeningPurpose::Read).await {\n"
            "                Ok(None) => Evidence::Gone,\n"
            "                Ok(Some((_, OpenedBody::Sections(sections), _)))\n"
            "                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,\n"
            "                Ok(Some(_)) => Evidence::Other,\n"
            "                Err(error) => record_protection_step::opening_failure_step(error.has_detail(public::PLAIN_COMMITMENT), error),\n"
            "            }\n"
            "        } else {\n"
            "            Evidence::NoDigest\n"
            "        };\n"
            "        if !record_protection_step::may_puncture(evidence)? { return Ok(()); }"
        )
        self.check_rejected_replacements(
            "frame-commitment", "puncture names the unit at the frame's address",
            decoded_check,
            (
                "if opening.header.restore_digest()?.is_some() {\n            return Ok(());\n        }",
                decoded_check.replace(
                    "Ok(Some((_, OpenedBody::Sections(sections), _)))\n"
                    "                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,",
                    "Ok(Some(_)) => Evidence::Restored,",
                ),
                decoded_check.replace("error.has_detail(public::PLAIN_COMMITMENT)", "true"),
                decoded_check.replace("Evidence::Gone", "Evidence::Other"),
                decoded_check.replace("!record_protection_step::may_puncture", "record_protection_step::may_puncture"),
                decoded_check.replace("may_puncture(evidence)?", "may_puncture(evidence).unwrap_or(true)"),
            ),
        )
        self.check_rejected_replacements(
            "frame-commitment", "a trim verifies the covering root, takes this database's cut from it, and waits until the archive accounts for that history",
            'if !evidence_step::trim_owner(basis.cursor().database().uuid().as_u128(), options.database.as_u128()) {',
            ('if false {',),
        )
        self.check_rejected_replacements(
            "frame-commitment", 'a trim basis rests on the root of its checkpoint, read back intact and installed in the log',
            'if installed.as_ref() != Some(root) {',
            ('if installed.is_none() {',),
        )
        self.check_rejected_replacements(
            "frame-commitment", 'a trim basis rests on the root of its checkpoint, read back intact and installed in the log',
            'if !bytes.is_some_and(|image| root.matches(&image)) {',
            ('if bytes.is_none() {',),
        )
        self.check_rejected_replacements(
            "frame-commitment", "a trim verifies the covering root, takes this database's cut from it, and waits until the archive accounts for that history",
            'AccountedHistory::read(store, &options.domain, options.database, through)',
            ('AccountedHistory::read(store, &options.domain, options.database, Lsn(0))',),
        )

        self.check_rejected_replacements(
            "frame-commitment", "a trim verifies the covering root, takes this database's cut from it, and waits until the archive accounts for that history",
            'records.request_trim(basis, &accounted).await?;',
            ('',),
        )

    def test_keyless_openings_carry_domain_separated_sub_salts(self):
        restore = "restore openings hash a domain-separated sub-salt, never the record salt"
        payload = "keyless payload openings carry the derived sub-salt, never the record salt"
        for law, original, replacement in (
            (payload, "restore_open_salt(self.salt())\n", "*self.salt()\n"),
            (payload, "let salt = self.restore_open_salt();", "let salt = *self.salt();"),
            (restore, 'hash(b"rtdb/restore-open-salt/v1\\0", &[record_salt])',
             'hash(b"rtdb/fork-filter-salt/v1\\0", &[record_salt])'),
            (restore, 'Ok(hash(b"rtdb/restore-open/v1\\0", &[salt_r,', 'Ok(hash(b"rtdb/fork-filter/v3\\0", &[salt_r,'),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_restored_records_open_canonically_and_are_never_punctured(self):
        closed = "the canonical restore encoding is closed: valid fields only, no trailing bytes"
        for law, original, replacement in (
            (closed, "self.write().ok_or_else(malformed)", "Ok(Vec::new())"),
            (closed, "Self::read(bytes).ok_or_else(malformed)", "Self::read(&bytes[..40]).ok_or_else(malformed)"),
            ("the restore digest of a plaintext decodes it canonically first",
             "    let fields = RestoredControlFields::decode_canonical(plaintext)?;\n    restore_digest(salt_r, &fields)",
             '    Ok(hash(b"rtdb/restore-open/v1\\0", &[salt_r, plaintext]))'),
            ("a restore opening parses canonically and verifies only an untimed continuing header's digest",
             "&& self.verifies_digest(commitment.digest)?)", "&& true)"),
            ("a restore opening parses canonically and verifies only an untimed continuing header's digest",
             "Ok(self.fields.valid() && self.digest()? == digest)", "Ok(self.fields.valid())"),
            ("the writer binds public frame metadata to the payload digest and leaf",
             "let opening = FrameOpening { header, record_leaf: payload.leaf() };", "let opening = FrameOpening { header, record_leaf: [0; 32] };"),
            ("the writer binds public frame metadata to the payload digest and leaf",
             "fields.marker_position.0, fields.marker_version.0, at.0, address.stream, address.version.0",
             "at.0, address.version.0, at.0, address.stream, address.version.0"),
            ("a keyless restore opening matches its signed fields and the committed header digest",
             "if parsed.fields != stated {", "if false {"),
            ("a keyless restore opening matches its signed fields and the committed header digest",
             "opened.database().as_slice() == database_id, opened.at().0,", "true, opened.at().0,"),
            ("a keyless restore opening matches its signed fields and the committed header digest",
             "if !parsed.verifies_commitment(&commitment)? {", "if false {"),
            ("an import seals only its signed source and version at physical one",
             "birth.open_import(at.0, coordinates.place()).ok_or_else(invalid_genesis)?;\n            (Birth::Forked(birth), None)",
             "(Birth::Forked(birth), None)"),
            ("an import seals only its signed source and version at physical one",
             "require_birth_fields(codec.database(), at, entry.epoch, birth)?;", ""),
            ("a signed import binds a nonempty unfiltered cut from the lost database",
             "lost.0, point.cut.basis.database_id(),", "lost.0, lost.0,"),
            ("a signed import binds a nonempty unfiltered cut from the lost database",
             "point.cut.basis.database_id(), point.cut.basis.version.0,", "point.cut.basis.database_id(), 1,"),
            ("a signed import binds a nonempty unfiltered cut from the lost database",
             "point.cut.system_time.0,", "0,"),
            ("only the imported predecessor fixes its physical start and stream alignment",
             "self.import_cut()?.placed(", "self.import_cut().unwrap().placed("),
            ("only the imported predecessor fixes its physical start and stream alignment",
             "position, place.home,", "1, true,"),
            ("only the imported predecessor fixes its physical start and stream alignment",
             "place.offset, place.ordinal)", "place.offset, 0)"),
            ("the decoded import uses the checked constructor",
             "return ForkedBirth::imported(child, lost, point, root, terms);",
             "return ForkedBirth::imported(child, lost, point, [1; 32], terms);"),
            ("the fork body continues to check qualifiers and the exact opening in both birth arms",
             "let cut = birth.open_import(at.0, coordinates.place()).ok_or_else(invalid_genesis)?;",
             "let cut = birth.import_cut().ok_or_else(invalid_genesis)?;"),
            ("log entry metadata must match the opened record",
             "birth.open_import(at, header.coordinates()?.place()) == Some(*cut)", "at == 1"),
            ("log entry metadata must match the opened record",
             "return Ok(next.restore_digest() == Some(restore_digest(&fields)?));", "return Ok(next.restore_digest().is_some());"),
            ("log entry metadata must match the opened record",
             "Ok(names_decision(&next.commitment, decision))", "Ok(true)"),
            ("log entry metadata must match the opened record",
             "Ok(log_entry_step::header_agreement(next.time == time, names_decision(&next.commitment, decision)))",
             "Ok(names_decision(&next.commitment, decision))"),
            ("the read adapter releases only plaintext that agrees with the header",
             "|fields| payload.restore_digest(fields),", "|_| Ok([0; 32]),"),
            ("puncture names the unit at the frame's address",
             "Ok(Some((_, OpenedBody::Sections(sections), _)))\n                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => Evidence::Restored,", ""),
            ("puncture names the unit at the frame's address", "Ok(Some(_)) => Evidence::Other,", "Ok(Some(_)) => Evidence::Restored,"),
            ("restored control fields bind the shared restore cap time",
             "rtdb_history::lineage::restore::restore_cap_time_micros(restored.cap, restored.scope_change.as_ref())", "Some(restored.cap)"),
            ("one restore cap time function", "crate::basis::restored_at::cap_time(cap_micros, scope_change.map(|scope| scope.cut_time_micros))", "Some(cap_micros)"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_r79_lineage_carriers_bind_the_parent_and_first_placement_mark(self):
        for law, original, mutants in (
            ("a fork is born on its registered birth root, which names its parent cut (R79 §6)",
             'self.fold_fork_birth(&registered).await?;', ('',)),
            ("a birth shows a succeeded loss and refuses a branch in its place (R79 §6)",
             "rtdb_history::lineage::ForkOrigin::Branch { .. } => Err(Invalid::Loss.anomaly()),",
             ("rtdb_history::lineage::ForkOrigin::Branch { .. } => Ok(rtdb_value::coord::DatabaseId([0; 16])),",)),
        ):
            self.check_rejected_replacements("r79-lineage-head", law, original, mutants)

    def test_the_mark_fold_trees_proofs_and_header_bits(self):
        """R79 §3.1, §3.3: the Merkle trees, the range proof, the fold's one encoding, PLACED and HEADER_CONTROL."""
        for law, original, mutants in (
            ("a range proof verifies only when the recomputed root is the committed root, the run lies inside the committed size and every proof hash is used (R79 §3.3)",
             "same && taken.left == left.len() && taken.right == right.len()",
             ("same && taken.right == right.len()", "same", "taken.left == left.len() && taken.right == right.len()")),
            ("a leaf and a node hash under distinct prefixes (R79 §3.1)",
             "hash.update([0x01]);\n    hash.update(left);", ("hash.update([0x00]);\n    hash.update(left);",)),
            ("the variant byte carries PLACED only for continuing placed frames (R79 §3.1)",
             "if front.variant == PLACED_CONTINUING { return true; }",
             ("if front.variant & 0x80 != 0 { return true; }",
              "if front.variant == PLACED_CONTINUING || front.variant == GENESIS | 0x80 { return true; }")),
        ):
            self.check_rejected_replacements("mark-fold", law, original, mutants)

    def test_catalog_io_requires_its_installed_head_codec(self):
        law = "production catalog checkpoint and opening use the installed head codec (seam decision 17 Q1)"
        for original, mutant in (
            ("catalog.head_image_with(self.head_codec(), &self.schemas()?)", "catalog.head_image()"),
            ("catalog.with_head_image_with(head, extension, &inventory)", "catalog.with_head_image(head)"),
        ):
            self.check_rejected_replacements("hold-trail-floor", law, original, (mutant,))

    def test_record_puncture_removes_the_derivation_cover(self):
        self.check_rejected_replacements(
            "frame-commitment", "the keyring punctures the derivation cover",
            "keyring.cover.puncture(gone);", ("",),
        )

    def test_owned_schema_identity_is_required_for_admission_and_decode(self):
        self.check_rejected_replacements(
            "fold-meta", "a framed payload opens only at its current schema identity",
            "Err(Mismatch::Schema) => Err(behind_schema(self.family(), self.schema())),",
            ("Err(Mismatch::Schema) => T::try_decode(self.bytes()),",),
        )
        self.check_rejected_replacements(
            "fold-meta", "admission refuses a family whose signed identity differs from its current one",
            "|schemas| schemas.write == id", ("|_| true",),
        )
        self.check_rejected_replacements(
            "fold-meta", "admission refuses a family whose signed identity differs from its current one",
            "if !self.reads(family, schema) {", ("if false {",),
        )

    def test_a_row_history_gives_one_touch_for_each_kept_version(self):
        for original, replacement in (
            ('if !in_window { continue; }',
             'if !in_window || hidden_before { continue; }'),
            ('        if !within_frontier(at, receipt) { continue; }\n        if let Some(slot)',
             '        if !within_frontier(at, receipt) || erasures.hides(event) { continue; }\n        if let Some(slot)'),
            ('    let order = oldest_first(&held);\n    let mut changes',
             '    let order = oldest_first(&held[1..]);\n    let mut changes'),
            ('        let receipt = writer_change_key(table, event.header());\n        if !request.retains_event',
             '        let receipt = writer_change_key(table, event.header());\n        if hidden { continue; }\n        if !request.retains_event'),
        ):
            self.check_rejected_replacements("sealed-changes", 'a row history gives one touch for each version its page keeps', original, (replacement,))
        for original, replacement in (
            ("if !telling.ends_row { continue; }", "if !telling.ends_row || !scope.is_restricted() { continue; }"),
            ("if std::ptr::eq(survivor, event) || !reads_prior(survivor) { continue; }", "if !reads_prior(survivor) { continue; }"),
        ):
            self.check_rejected_replacements("sealed-changes",
                "an erased event before the marker is followed by every slice that its row holds at the commit", original, (replacement,))

    def test_a_history_leaves_out_no_file_that_may_hold_a_version(self):
        for law, original, replacement in (
            ("a history reads every file, whatever its date",
             "        let mut reader = Self::new(head, storage, head.cut(), memory)?;\n        reader.at_head = false;\n",
             "        let mut reader = Self::new(head, storage, head.cut(), memory)?;\n"),
            ("a history reads every file, whatever its date",
             "            from: Timestamp::MIN,\n            to: reader.cut.system_time,",
             "            from: reader.cut.system_time,\n            to: reader.cut.system_time,"),
            ("a history reads every file, whatever its date",
             "reader_step::file_floor(self.at_head, self.floor())", "Some(self.floor())"),
            ("only the walk for the changed rows leaves a file closed for its last commit",
             "selected, columns, Some(cold), None, None, None, |batch",
             "selected, columns, Some(cold), Some(0), None, None, |batch"),
            ("a history skips a file only by the ids it may hold",
             "after: written_after };", "after: Some(self.cut.basis.position()) };"),
            ("a history skips a file only by the ids it may hold",
             "in kept(files, &wanted) {\n", "in kept(files, &wanted) {\n            if !trie.may_hold_at(self.cut.system_time) { continue; }\n"),
            ("a history skips a file only by the ids it may hold",
             "in kept(files, &wanted) {", "in files.into_iter().take(1) {"),
            ("a file says its date, its partition and its last commit",
             "self.trie.written_through().map(|last| last.0) }", "Some(self.trie.key.through().0) }"),
            ("a file is judged by its partition, its recorded ids and what earlier reads found",
             "            && !self.files.is_some_and(|files| self.evidence.excludes(self.pool, files, *id))\n",
             "            && self.files.is_some_and(|files| !self.evidence.excludes(self.pool, files, *id))\n"),
            ("a feed reads its histories with the reader of every file, and gives each version of them to its row",
             "let reader = Reader::history(head, storage, Arc::clone(&memory))?;",
             "let reader = Reader::new(head, storage, head.cut(), Arc::clone(&memory))?;"),
            ("a feed reads its histories with the reader of every file, and gives each version of them to its row",
             "                numbered_mut(&mut histories, index)?.take(needs, event, charge, pool)\n",
             "                if index > 64 { return Ok(()); }\n                numbered_mut(&mut histories, index)?.take(needs, event, charge, pool)\n"),
            ("a feed drops a page by its keys only when each of its leaves rules it out",
             "reader_step::skip_feed_keys(self.pages.len(), keys)", "keys.is_empty()"),
            ("a feed drops a page by its keys only when each of its leaves rules it out",
             "reader_step::include_leaf(*seen, possible)", "possible"),
            ("a feed drops a page by its keys only when each of its leaves rules it out",
             "reader_step::keep_feed_page(admitted.get(page).copied())", "admitted.get(page).copied().unwrap_or(false)"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_the_history_floor_never_falls_and_no_live_file_is_dropped(self):
        for law, original, replacement in (
            ("a rebuilt catalog takes the fold of its source, and no other crate installs one",
             "pub(crate) fn with_fold(", "pub fn with_fold("),
            ("a catalog refuses to forget a live file",
             "return Err(CatalogRefusal(Decision::RemovedLive(*name)));", ""),
            ("the fold of a removal takes what the table's catalog answers", "let kept = cat.remove(names)?;", "let kept = cat.clone();"),
            ("a table keeps the highest version at which a forgotten file was taken",
             "next.forgotten = rule::forgotten_through(self.forgotten, &ended);", ""),
            ("a writer forgets only what its newest published root covers",
             "let Some(covered) = state.newest_root().map(|root| root.root_publish.frontier) else { return Ok(()) };",
             "let covered = state.transactions.head().catalog().at();"),
            ("no root is stored without its history floor", "if !self.root.fold.records_floor() {", "if false {"),
            ("a fork child keeps the fold of the image it is made from",
             "        next.root.at = basis;\n        Ok(next)", "        next.root.at = basis;\n        next.root.fold = FoldImage::default();\n        Ok(next)"),
            ("a rebuilt image keeps the history floor of its source", "empty.with_history_of(head.catalog())", "empty.clone()"),
            ("a publication takes a file from the live ones only as an input that it accounted for",
             "            other => return Err(CatalogRefusal(other)),\n        }",
             "            _ => {}\n        }"),
            ("a publication that leaves a row without a reason is refused",
             "        self.unaccounted(own, record, |_, _| Grants::every()).unwrap_or(Decision::Applied)\n", "        Decision::Applied\n"),
            ("a catalog names the partition of each live file, and none has two",
             "!leaf.life.contains_key(name) || file.meta().part != *prefix", "!leaf.life.contains_key(name)"),
            ("a head that is restored keeps its catalog and caps each of its files",
             "let view = resident_view(self.catalog(), &meta)?;", "let view = resident_view(self.catalog(), &self.meta)?;"),
            ("the view of a catalog lists each resident table with its files under their caps",
             "        if let Some(tries) = catalog.resident_tries(table) {",
             "        if let Some(tries) = catalog.resident_tries(table).filter(|_| false) {"),
            ("a view takes every file of a listing, each under its cap",
             "    tries.files().iter().map(|file| {", "    tries.files().iter().skip(1).map(|file| {"),
            ("a table whose files the view does not list is read from its catalog first",
             " && !self.snapshot().trie_catalog().holds(table))", " && false)"),
            ("a view holds a table only when it lists its live files",
             "self.tables.get(table).is_some_and(|state| state.listed)", "self.tables.contains_key(table)"),
            ("a view refuses a second file at one position",
             "Entry::Occupied(_) => return Err(invalid(format!(\"Two live files share the trie position of {}\", trie.key))),",
             "Entry::Occupied(_) => {}"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))
        for law, original, replacement in (
            ("no other code replaces the history floor",
             "self.floor.record();", "self.floor = Default::default();"),
            ("no root code replaces the fold or its history floor",
             "        next.root.fold.checkpoint_floor();\n", "        next.root.fold.checkpoint_floor();\n        next.root.fold = FoldImage::default();\n"),
            ("no other code takes a file from the live ones",
             "            next.leaves.admit(file.clone(), Life { admitted: at, removed: None, first, producer: own, source_catalog });\n",
             "            next.leaves.edit(&file.meta().object.name, |leaf| { leaf.live.remove(&file.meta().object.name); });\n"),
        ):
            self.check_forbidden_replacements("sealed-changes", law, original, (replacement,))

    def test_no_bound_hides_a_row(self):
        for law, original, replacement in (
            ("a page is measured by the id of each of its rows",
             "let physical = crate::iid_block::of_page(events.len(), |row| iids.get(row).map(|iid| iid.0))?;\n        let iids = crate::IidPrefixRange::of(&physical);",
             "let physical = crate::iid_block::of_page(events.len(), |row| iids.get(row).map(|iid| iid.0))?;\n        let iids = crate::IidPrefixRange::of(&physical[1..]);"),
            ("a file records the ids of each page added to it",
             "self.iids = crate::IidPrefixRange::joined(self.iids, page.iids);", "self.iids = page.iids;"),
            ("a file is refused when a page is out of its place or out of the tree",
             "if !crate::iid_bounds::page_placed(part, &path, columns.physical_iids()?) {", "if false {"),
            ("a file is refused when a page is out of its place or out of the tree",
             "if reached != self.page_count { return Err(", "if false { return Err("),
            ("a flush refuses a file with a row out of its place", "    metadata.require_placed(trie.part())?;\n", ""),
            ("a merge refuses a file with a row out of its place", "    output.metadata.require_placed(&input.part)?;\n", ""),
            ("an output is checked against the partition that names its file",
             "Some(date), job.output.part(), schema)", "Some(date), &[], schema)"),
            ("the bounds of a path are the verified ones", "iid_bounds::path_bounds(path)", "iid_bounds::path_bounds(&path[1..])"),
            ("a partition holds the ids that the verified test says", "iid_bounds::in_path(&iid.0, part)", "true"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))
        for law, original, replacement in (
            ("an output takes no partition but the one that names its file",
             "Some(date), job.output.part(), schema)", "Some(date), &job.part, schema)"),
        ):
            self.check_forbidden_replacements("sealed-changes", law, original, (replacement,))

    def test_believed_history_keeps_admitted_versions_in_their_own_rows(self):
        offer = "a stopping erase ends the scan and offered rows keep their own marks and charge"
        for law, original, replacement in (
            ("live versions use matching row offsets before the file pass",
             "numbered(locations, offset, miss)", "numbered(locations, 0, miss)"),
            ("only a singleton narrows files and inherited runs use the archive floor",
             "archive_floor(inherits, rows.settled_from())", "archive_floor(false, rows.settled_from())"),
            ("the archived pass visits all cold files matching any requested row",
             "iids.iter().any(|&iid| entry.matches_iid(iid))", "iids.iter().all(|&iid| entry.matches_iid(iid))"),
            ("routing uses the open points and the retained page count",
             "routed.pages.len(), open.len()", "open.len(), routed.pages.len()"),
            ("both direct and prefetched pages enter the same row histories",
             "self.take_page(table, file, (events, false, None), rows, charge)", "Ok(())"),
            ("split histories take newest pages first under both time and point bounds",
             "rows.takes_page(bounds, newest)", "rows.takes_page(bounds, None)"),
            ("a file contributes only admitted clipped rows grouped by id and full precedence",
             "file.clip_event(event)", "Some(event)"),
            ("every wanted row reaches the lineage mask after file clipping",
             "if history.is_raw()", "if true"),
            ("every wanted row reaches the lineage mask after file clipping",
             "masked_feed_event(erased, table, event)", "Some(event)"),
            (offer, "history.erase(header);", ""),
            (offer, "history.leave_unread(header, columns);", ""),
            (offer, "if older { history.leave_older(); }", ""),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_the_typed_feeds_read_archived_runs_of_every_date(self):
        for law, original, replacement in (
            ("a feed finds the changed rows in the archived runs of every date",
             "self.table, self.reader.effective_cold_window(), rtdb_storage_encoding::coord::Version(0),",
             "self.table, crate::persisted::ColdReadWindow { from:self.reader.cut.system_time, to: self.reader.cut.system_time }, rtdb_storage_encoding::coord::Version(0),"),
            ("a reader asks for archived runs in the window it was opened with",
             "reader_step::cold_window(self.cold_window,", "reader_step::cold_window(None,"),
            ("the history of a changed row is read from the archived runs of its reader's window",
             "table, self.effective_cold_window(), written,",
             "table, crate::persisted::ColdReadWindow { from: self.floor(), to: self.cut.system_time }, written,"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_a_feed_page_reads_archived_runs_by_position(self):
        for law, original, replacement in (
            ("the archived runs of a feed page are chosen by position and never by time",
             "let written = after.next_or_last();", "let written = upper;"),
            ("the archived runs of a feed page are chosen by position and never by time",
             "tries.retain(|trie| trie.covers(after, upper));", "tries.clear();"),
            ("the selected bounded head caps the range and supplies the read for the named tables",
             "retained_upper(after, upper, current.basis.position())", "retained_upper(after, upper, upper)"),
            ("the selected position window bounds both stored events and the files opened for them",
             "point.in_window(window.after, window.upper, window.from.0, window.through.0)",
             "point.in_window(0, window.upper, window.from.0, window.through.0)"),
            ("the selected position window bounds both stored events and the files opened for them",
             "version: recorded_position(&event),", "version: None,"),
            ("the selected position window bounds both stored events and the files opened for them",
             "tries.extend(&cold);", ""),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_a_restored_database_judges_a_witness_at_the_time_that_stands(self):
        for law, original, replacement in (
            ("placed histories force judgment and wake the single-owner wait even without matching rows",
             "feed_wait::feed_frontier(ordering, position)", "ordering"),
            ("placed histories force judgment and wake the single-owner wait even without matching rows",
             "serving_step::witness_activity_gate(head.meta.placed(), through, after)", "serving_step::witness_activity_gate(false, through, after)"),
            ("a witness is judged at the time its version has in the history that stands",
             "AdapterWitnessHead::at_time(head, system_time)", "AdapterWitnessHead::at_time(head, cut.system_time)"),
            ("an applied ordered deadline wakes before skipping a disjoint window",
             "head.feed_time(&self.storage, position).await?.0", "head.cut().system_time.0"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))

    def test_durable_cursor_pin_generation_progress_and_expiry(self):
        law = "a durable cursor pin moves a live generation forward without changing its deadline"
        for original, replacement in (
            ("cursor_asks(held, pin, position, witnessed)", "cursor_asks(None, pin, position, witnessed)"),
            ("if window.expires != pin.expires", "if false"),
            ("    Ok(pin)\n}\n\n/// The keeper witness", "    Ok(held.unwrap_or(pin))\n}\n\n/// The keeper witness"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))
        self.check_rejected_replacements(
            "fold-meta",
            "a HistoryPin section routes only to retention, at the version it was logged at unless it renews an earlier one",
            "self.retention.apply_cursor_pin(record.name, pin, position, self.witnessed_lower(), self.limits.pins)?;",
            ("self.retention.apply_pin(record.name, pin, self.witnessed_lower(), self.limits.pins)?;",
             "self.retention.apply_cursor_pin(record.name, pin, position, self.witness.0, self.limits.pins)?;"),
        )
        self.check_rejected_replacements(
            "fold-meta",
            "a HistoryPin section routes only to retention, at the version it was logged at unless it renews an earlier one",
            "self.retention.apply_pin(record.name, pin, self.witnessed_lower(), self.limits.pins)?;",
            ("self.retention.apply_pin(record.name, pin, self.witness.0, self.limits.pins)?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", "a HistoryPinReleased section routes only to retention",
            "self.retention.release_pin(&record.name, self.witnessed_lower()),",
            ("self.retention.release_pin(&record.name, self.witness.0),",),
        )
        self.check_rejected_replacements(
            "fold-meta",
            "a HistoryPin section routes only to retention, at the version it was logged at unless it renews an earlier one",
            "at: Some(held_from)", ("at: Some(position)",),
        )

    def test_fold_meta_witness_expires_pins_at_the_new_bound(self):
        body = (
            "    fn witness(&mut self, lo: Timestamp) {\n"
            "        self.witness.witness(lo);\n"
            "        self.retention.expire_pins(self.witnessed_lower());\n"
            "    }"
        )
        self.check_rejected_replacements(
            "fold-meta", "Witnessed expires pins at the newly folded lower bound",
            body, (body.replace(
                "        self.witness.witness(lo);\n"
                "        self.retention.expire_pins(self.witnessed_lower());",
                "        self.retention.expire_pins(self.witnessed_lower());\n"
                "        self.witness.witness(lo);",
            ),),
        )
        witnessed = "Arc::make_mut(&mut next.index).witness(lo);"
        self.check_rejected_replacements(
            "fold-meta", "a control frame's witness folds into a clone of the head",
            witnessed, ("Arc::make_mut(&mut next.index).witness.witness(lo);",),
        )

    def test_an_absent_placement_map_writes_no_snapshot(self):
        shell = "shard-placement"
        generic = ("a register at its absent state writes no snapshot, a missing snapshot restores it absent, "
                   "and a recorded absent state is refused")
        for original, replacement in (
            ("$(if !self.$field.is_absent() { sections.push(self.$field.snapshot(context)?); })+",
             "$(sections.push(self.$field.snapshot(context)?);)+"),
            ("    if register.is_absent() {\n        return Err(", "    if false {\n        return Err("),
            ("        return R::absent().ok_or_else(", "        return None.ok_or_else("),
        ):
            self.check_rejected_replacements(shell, generic, original, (replacement,))

    def test_fold_meta_a_control_section_keeps_the_head_s_cut(self):
        law = "a control section folds only a control family, stamped at its version, and leaves the head's cut where it was"
        self.check_rejected_replacements(
            "fold-meta", law, "        index.cut = cut;\n        index.require_limits()?;",
            ("        index.require_limits()?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", law, "        if !SectionFamily::of(section.family()).is_some_and(SectionFamily::is_control) {",
            ("        if false && !SectionFamily::of(section.family()).is_some_and(SectionFamily::is_control) {",),
        )

    def test_fold_meta_a_floor_raise_is_a_control_family_that_moves_the_catalog_floor_and_never_falls(self):
        self.check_rejected_replacements(
            "fold-meta", "a control fold that raises the history floor raises the head catalog's read floor in the same fold",
            "            head = head.with_catalog(catalog);\n",
            ("            let _ = catalog;\n",),
        )

    def test_fold_meta_checkpoint_uses_the_verified_floor_projection(self):
        law = "the checkpoint codec uses the verified witness projection in both directions"
        self.check_rejected_replacements(
            "fold-meta", law, "Ok(write_maybe(self.persisted()))", ("Ok(write_maybe(None::<i64>))",),
        )
        self.check_rejected_replacements(
            "fold-meta", law, "crate::witness::reopened(read_maybe(bytes).map_err(unread)?)", ("crate::witness::reopened(None)",),
        )

    def test_fold_meta_cannot_return_a_witnessed_head_on_refusal(self):
        define = "a definition folds at the head's cut through the one fold of a definition and returns only the successful checked clone"
        body = (
            "        next.index_mut().fold_table_definition(table, definition, floor)?;\n"
            "        next.require_limits()?;\n"
            "        Ok(next)\n"
            "    }"
        )
        self.check_rejected_replacements(
            "fold-meta", define,
            body, (body.replace("next.require_limits()?;", "if next.require_limits().is_err() { return Ok(next); }"),
                   body.replace("definition, floor)?;", "definition, Timestamp::MIN)?;")),
        )
        for forgotten in ("begun", "ended"):
            line = f"        for key in &{forgotten} {{ self.text_epochs.begin(key); }}\n"
            self.check_rejected_replacements(
                "fold-meta", "a definition folds into the definitions register at the head's cut and forgets the statistics of each text projection it begins to maintain or ends",
                line, ("", line.replace(f"&{forgotten}", f"{forgotten}.iter().take(1)")),
            )
        hold = "a hold folds only into retention and returns only the successful checked clone"
        retain = "next.index_mut().retention.apply_scoped(command, observed_at, floor, addresses)?;\n        next.require_limits()?;"
        self.check_rejected_replacements(
            "fold-meta", hold, retain,
            (retain.replace("next.require_limits()?;", "if next.require_limits().is_err() { return Ok(next); }"),
             retain.replace("observed_at, floor, addresses", "observed_at, Timestamp::MIN, addresses")),
        )
        order = "a transaction's metadata folds its definitions and then its hold over its write's addresses"
        self.check_rejected_replacements(
            "fold-meta", "the transaction folds each definition in order and checks the register limits after each definition",
            "            next.index_mut().fold_table_definition(table.clone(), definition.clone(), floor)?;\n            next.require_limits()?;",
            ("            next.require_limits()?;",
             "            next.index_mut().fold_table_definition(table.clone(), definition.clone(), floor)?;"),
        )
        self.check_rejected_replacements(
            "fold-meta", order, "head = head.hold(command.clone(), *observed_at, *floor, Some(addresses))?;",
            ("head = head.hold(command.clone(), *observed_at, Timestamp::MIN, Some(addresses))?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", order, "head.with_table_definitions(&self.defines, floor)?;",
            ("head.with_table_definitions(&self.defines, Timestamp::MIN)?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", order,
            "entry_step::home_counter(counter, HOME_OWNER).map_err(|()| invalid_record())?",
            ("entry_step::home_counter(counter, HOME_OWNER + 1).map_err(|()| invalid_record())?",),
        )
        self.check_rejected_replacements(
            "fold-meta", order, "head = head.with_owner_counter_edit(edit)?;", ("",),
        )

    def test_fold_meta_an_effect_cannot_step_an_extra_subfold(self):
        self.check_rejected_replacements(
            "fold-meta", "a ForkMaterialized section routes only to lineage",
            "IndexFamily::ForkMaterialized(record) => self.lineage.materialize(record.at.0),",
            ("IndexFamily::ForkMaterialized(record) => self.lineage.materialize(0),",),
        )

    def test_hosted_basis_authenticates_the_interval_and_applies_both_floors(self):
        for shell, law, original, changes in (
            ("hosted-history-basis", "AsOf refuses the signed open interval before using the observed Head",
             "LastSeen::begin(head, asked, head_time, restores)",
             ("LastSeen::begin(head, asked, head_time, &[])", "LastSeen::begin(head, asked, None, restores)")),
            ("hosted-history-basis", "AsOf refuses the signed open interval before using the observed Head",
             "Err(link) => return Ok(TimeSelection::Undone(link)),", ("Err(link) => return Ok(TimeSelection::Surviving(link.cap)),",)),
            ("hosted-history-basis", "AsOf chooses the greatest eligible surviving version and preserves its asked time separately",
             "Ok(TimeSelection::Surviving(search.answer()))", ("Ok(TimeSelection::Surviving(head))",)),
            ("hosted-history-basis", "the Exact version cannot round down and both restore endpoints survive",
             "BasisSelector::Exact(version) => version,", ("BasisSelector::Exact(_) => self.head.version(),",)),
            ("hosted-history-basis", "a reopened restore index keeps the signed cap time and marker instant after feed eviction",
             "marker: Version(SNAPSHOT.required(at, \"an evicted restore's marker\")?),\n                        marker_commit: marker_commit_micros.map(Timestamp),",
             ("marker: Version(SNAPSHOT.required(at, \"an evicted restore's marker\")?),\n                        marker_commit: cap.map(Timestamp),",)),
            ("hosted-history-basis", "a recorded head uses the register time including its absence",
             "self.observed.lookup(version, self.inherited)", ("self.observed.lookup(version, None)",)),
            ("hosted-history-basis", "a replacement uses the later of its row position and the preserved read basis",
             "self.basis = previous.rebased(self.basis.row_cut());", ("self.basis = previous;",)),
            ("hosted-history-basis", "every metadata the head installs carries its basis onto the metadata's row cut",
             "let basis = AppliedBasis::at_row(meta.head().basis.version());", ("let basis = AppliedBasis::at_row(Version(0));",)),
            ("hosted-history-basis", "every metadata the head installs carries its basis onto the metadata's row cut",
             "self.basis = self.basis.rebased(meta.head().basis.version());", ("",)),
            ("hosted-history-basis", "every metadata the head installs carries its basis onto the metadata's row cut",
             "pub struct HeadMeta(Arc<DbHead>);", ("pub struct HeadMeta(pub Arc<DbHead>);",)),
            ("hosted-history-basis", "a captured read retains only the checked basis",
             ".capture(at, recorded)?", (".capture(at, None)?",)),
            ("hosted-history-basis", "the journal supplies its own position together with the recorded cut",
             "head.captured_at(self.version_at(self.head)?, recorded)",
             ("head.captured_at(self.transactions.cut().basis.version(), recorded)",
              "head.captured_at(self.version_at(self.head)?, None)")),
            ("hosted-history-basis", "the journal supplies its own position together with the recorded cut",
             "self.recorded_cut.map(|cut| cut.time_micros.map(Timestamp))", ("self.recorded_cut.map(|_| None)",)),
            ("hosted-history-basis", "raw undone batch rows cannot supply the recorded data time",
             "Ok(super::batch_times::indexed_batch(head, buffers, version).await?.map(|(_, time)| time))",
             ("Ok(super::page_reader::trie_predecessor(head, buffers, version).await?.map(|(_, time)| time))",)),
            ("hosted-history-basis", "a repeated restore checks the marker instant against the separately authenticated opening",
             "&& fields.restore_time_micros == restore.marker_commit.map(|time| time.0)", ("",)),
            ("hosted-history-basis", "a Restore marker is assigned with the R127 predecessor and keeper observation",
             "ok_or_else(rtdb_log::errors::no_writer)?.pipeline.grant_predecessor_time();",
             ("ok_or_else(rtdb_log::errors::no_writer)?.pipeline.predecessor().predecessor_time();",)),
            ("hosted-history-basis", "a Restore marker is assigned with the R127 predecessor and keeper observation",
             "assign_restore_commit(previous, self.database.census_moment().await?)?;",
             ("assign_restore_commit(None, self.database.census_moment().await?)?;",
              "assign_restore_commit(previous, self.database.keeper_time().await?.upper())?;")),
            ("hosted-history-basis", "a Restore marker is assigned with the R127 predecessor and keeper observation",
             "marker_commit: Some(time),", ("marker_commit: Some(point.cap),",)),
            ("hosted-history-basis", "a Restore marker is assigned with the R127 predecessor and keeper observation",
             "Ask::Erases => self.forks.database.erasure_work().refresh_ledgers_now().await?,", ("Ask::Erases => {}",)),
            ("restorable-floor", "History refuses strictly below the selected version floor",
             "classify_version(self.version_floor, self.head.version(), restores, version)",
             ("classify_version(Version(0), self.head.version(), restores, version)",
              "classify_version(self.version_floor, self.head.version(), &[], version)")),
            ("restorable-floor", "History refuses strictly below the selected version floor",
             "match self.selection(version, restores) {",
             ("match self.selection(self.head.version(), restores) {", "match self.selection(version, &[]) {")),
            ("restorable-floor", "History refuses strictly below the selected version floor",
             "Selection::Retired => Err(cut_retired(version, self.version_floor)),",
             ("Selection::Retired => Ok(cut),",)),
            ("restorable-floor", "a retired cut names its position and the floor",
             ".with_context(\"floor\", floor.0.into())", (".with_context(\"floor\", version.0.into())",)),
            ("restorable-floor", "History compares recorded data time to its own inclusive floor",
             "before_time_floor(time, floor)",
             ("before_time_floor(time, Timestamp::MIN)", "self.head.version().0 < floor.0")),
            ("restorable-floor", "AsOf checks its requested time against the same floor",
             "self.check_time_floor(Some(asked))?;", ("", "self.check_time_floor(head_time)?;")),
        ):
            self.check_rejected_replacements(shell, law, original, changes)

    def test_time_holds_share_as_of_selection_and_clamp_at_the_restore_cap(self):
        for shell, law, original, mutants in (
            ("hosted-history-basis", "a time hold uses the surviving version or holds the cap of the refused interval",
             "TimeSelection::Undone(link) => link.cap,",
             ("TimeSelection::Undone(link) => Version(link.cap.0 + 1),", "TimeSelection::Undone(link) => link.marker,")),
            ("hosted-history-basis", "a time hold uses the same observed restore links and data time as AsOf",
             "History::retention_version_at(version, time, read(version).await?, &times.restores, read).await",
             ("History::retention_version_at(version, time, read(version).await?, &[], read).await",)),
            ("floor-raise", "a live history pin clamps the raise at its cursor or surviving held version",
             "None => retention_version_at(head, &self.buffers, pin.time).await?.0,",
             ("None => batch_at(head, &self.buffers, pin.time).await?.0,",)),
            ("floor-raise", "a scoped hold clamps the raise at its surviving held version",
             "hold(FloorHolder::ScopedHold, retention_version_at(head, &self.buffers, floor).await?.0);",
             ("hold(FloorHolder::ScopedHold, batch_at(head, &self.buffers, floor).await?.0);",)),
            ("floor-raise", "a pinned read clamps the raise at its surviving held version",
             "hold(FloorHolder::PinnedCut, retention_version_at(head, &self.buffers, time).await?.0);",
             ("hold(FloorHolder::PinnedCut, batch_at(head, &self.buffers, time).await?.0);",)),
            ("floor-raise", "pin admission compares the cursor or surviving held version against the version floor",
             "let (at, recorded) = standing(head, &self.database.buffers, time).await?;",
             ("let (at, recorded) = (batch_at(head, &self.database.buffers, time).await?, Some(time));",)),
            # A pin at 120 over a version of 90 lets the floor rise to 120, and every read of the version is refused.
            ("floor-raise", "pin admission compares the cursor or surviving held version against the version floor",
             "(at.0, recorded.ok_or_else(basis_retired)?)", ("(at.0, time)", "(at.0, recorded.unwrap_or(time))")),
            ("floor-raise", "the projected floor is clamped by the cursor or surviving held version",
             "None => retention_version_at(head, &self.buffers, pin.time).await?.0,",
             ("None => batch_at(head, &self.buffers, pin.time).await?.0,",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            "version-time", "time-to-version callers have no raw batch selector",
            "None => retention_version_at(head, &self.buffers, pin.time).await?.0,\n        })",
            ("None => batch_at(head, &self.buffers, pin.time).await?.0,\n        })",),
        )

    def test_projected_time_floor_uses_the_first_surviving_version(self):
        for shell, law, original, mutants in (
            ("hosted-history-basis", "the time floor uses the shared restore span and takes its first inclusive version",
             "FirstReached::begin(head, asked, restores, hint)",
             ("FirstReached::begin(head, asked, &[], hint)", "FirstReached::begin(hint, asked, restores, hint)")),
            ("hosted-history-basis", "the time floor uses the shared restore span and takes its first inclusive version",
             "Ok(search.answer())\n    }", ("Ok(Some(hint))\n    }",)),
            ("hosted-history-basis", "the time floor supplies AsOf's observed History evidence",
             "History::first_surviving_version_at_or_after(observed.version(), time, &times.restores, |version|",
             ("History::first_surviving_version_at_or_after(observed.version(), time, &[], |version|",)),
            ("floor-raise", "a projected time floor uses the first surviving version from History",
             "first_surviving_version_at_or_after(head, &self.buffers, time).await?",
             ("Some(batch_written_at(head, &self.buffers, time).await?)",)),
            ("floor-raise", "a projected time floor uses the first surviving version from History",
             "known_start(time.0)", ("known_start(i64::MIN)",)),
            ("floor-raise", "a projected time floor uses the first surviving version from History",
             "readable_position(first.map(|version| version.0), head.cut().basis.version().0)",
             ("readable_position(None, head.cut().basis.version().0)", "readable_position(first.map(|version| version.0), 0)")),
            ("floor-raise", "the version that stood as the window opened joins the holds of every floor",
             "self.standing_at(opening).await?", ("None",)),
            ("floor-raise", "the version that stood as the window opened joins the holds of every floor",
             "window_lane(self.fenced()?.map(|fence| fence.0), standing.map(|version| version.0))",
             ("after.map(|cursor| cursor.0)", "standing.map(|version| version.0)")),
            ("floor-raise", "the version that stood as the window opened joins the holds of every floor",
             "need_births(recorded.map(|time| time.0), opening.0)", ("false",)),
            ("floor-raise", "the standing version is the one below the first commit after the opening moment",
             "opening_instant(opening.0)", ("opening.0",)),
            ("floor-raise", "the standing version is the one below the first commit after the opening moment",
             "predecessor_candidate(next.0, recorded.map(|time| time.0), moment.0)",
             ("predecessor_candidate(next.0, None, moment.0)",)),
            ("floor-raise", "the standing version is the one below the first commit after the opening moment",
             "Some(before) if head.meta.check_not_undone(before).is_ok()", ("Some(before)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_registered_catalog_identity_and_restore_coverage_keep_their_coordinates(self):
        self.check_rejected_replacements(
            "registered-retained-roots", "registered catalog identity stays on the Home publication physical line",
            "stands_as((root.root_publish.through.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))",
            ("stands_as((root.through.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))",
             "stands_as((root.root_publish.frontier.0, root.root_publish.root), root.through.0, (self.through.0, self.digest))"),
        )
        self.check_rejected_replacements(
            "registered-retained-roots", "cold restore binds the checked head to a registered catalog before installation",
            "let root = registered.bind(image)?;",
            ("let root = image.decode()?;",),
        )
        self.check_rejected_replacements(
            "registered-retained-roots", "cold restore binds the checked head to a registered catalog before installation",
            "if matches!(birth.root(), ColdRoot::Root(_)) {", ("if false {",),
        )
        self.check_forbidden_replacements(
            "restore-scales", "awake restore does not compare the head version with the catalog LSN",
            'if !head.live().last_writes().is_empty() {',
            ('if head.cut().basis.version() > through.0 || !head.live().last_writes().is_empty() {',),
        )

    def test_ordered_cow_page_verifies_length_and_digest_before_decoding(self):
        check = "if bytes.len() as u64 != page.length || digest(&bytes) != page.digest {"
        self.check_rejected_replacements(
            "ordered-packs", "tree verifies page length and digest before decoding",
            check, (
                "if bytes.len() as u64 != page.length {",
                "if digest(&bytes) != page.digest {",
                "if false {",
            ),
        )

    def test_ordered_cow_tree_load_cannot_skip_decode_referenced(self):
        call = "let page = decode_referenced(store.get_page(root).await?, root)?;"
        self.check_rejected_replacements(
            "ordered-packs", "cow tree load decodes every page through decode_referenced",
            call, ("let page = decode(store.get_page(root).await?, root.height)?;",),
        )

    def test_packed_page_reader_reads_exact_referenced_page_range(self):
        span = "let page = bytes.get(start..end)"
        self.check_rejected_replacements(
            "ordered-packs", "the packed page reader slices the exact referenced range",
            span, ("let page = bytes.get(..end)", "let page = bytes.get(start..)"),
        )

    def test_ordered_reader_verifies_the_pinned_declaration_section_and_version(self):
        shell = "ordered-packs"
        for law, original, replacements in (
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             ".filter(|held| held == declaration).ok_or_else(missing)?;",
             (".ok_or_else(missing)?;",)),
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             "targets(&held, definition.generation)?.into_iter().nth(ordinal)",
             ("targets(&held, declaration.generation)?.into_iter().nth(ordinal)",)),
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             "let target = captured_target(partition, declaration, ordinal)?;",
             ("let target = targets(declaration, 0)?.into_iter().next().unwrap();",)),
            ("the SQL routed read opens only an active generation serving its captured place",
             "router.serves_at(partition.basis().version())",
             ("router.activation().is_some()", "true")),
            ("the SQL routed read opens only an active generation serving its captured place",
             "owns_sql_place(partition, &declaration.table, &id.scope.place)", ("true",)),
            ("the SQL routed read opens only an active generation serving its captured place",
             "rtdb_index::projection::vector_generation_range(&id.scope.place, id.staged_at.0)",
             ('rtdb_index::projection::vector_generation_range(b"", id.staged_at.0)',)),
            ("the pinned owner file supplies the requested SectionKey's object and its fork cap",
             "match file_section(trie, key) {\n        FileSection::Predates => return Ok(runs),",
             ("match file_section(trie, &other_key) {\n        FileSection::Predates => return Ok(runs),",)),
            ("the pinned owner file supplies the requested SectionKey's object and its fork cap",
             "(\n            storage, object, key, trie.fork_cap, repair.memory, Some(ranges),\n        ).await?",
             ("(\n            storage, object, key, None, repair.memory, Some(ranges),\n        ).await?",)),
            ("each file run matches the requested projection identity and table generation",
             "let key = (key.identity, key.generation);",
             ("let key = (key.identity, 0);", "let key = ([0; 32], key.generation);")),
            ("each file run matches the requested projection identity and table generation",
             "self.sections.iter().filter(move |(held, _)| *held == key).map(|(_, object)| object)",
             ("self.sections.iter().filter(move |(held, _)| held.0 == key.0).map(|(_, object)| object)",
              "self.sections.iter().filter(move |(held, _)| held.1 == key.1).map(|(_, object)| object)")),
            ("the shared section reader verifies the stored digest before decoding",
             "let bytes = match storage.object_store().read_object(&object.key, ObjectRead::Sealed(expected)).await {",
             ("let bytes = match storage.object_store().read_object(&object.key, ObjectRead::Whole).await {",)),
            ("the shared section reader verifies the stored digest before decoding",
             " && cached.object_digest == digest", ("",)),
            ("sealed section bytes match the catalog digest before they are opened",
             "if !matches(&sealed) { return Err(digest_mismatch(key)); }",
             ("",)),
            ("the signed section decoder requires the shared format tag",
             "bytes.strip_prefix(SECTION_FORMAT.as_slice())",
             ("bytes.get(SECTION_FORMAT.len()..)",)),
            ("missing or damaged section objects are reconstructed from the same retained file at the capture",
             "let derived = derive_section_runs(snapshot, storage, repair, trie, key, &cancellation);\n    futures::pin_mut!(derived);\n    while let Some(section) = derived.try_next().await? {\n        let selected",
             ("let derived = futures::stream::empty();\n    futures::pin_mut!(derived);\n    while let Some(section) = derived.try_next().await? {\n        let selected",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_disposal_checks_the_verdict_and_owner_references_before_deletion(self):
        finish = "self.delete_root_register_with_leases(db_id).await?;"
        law = "the disposal verdict precedes any disposal pass deletion"
        remaining = "return Ok((Collected::default(), DisposalProgress::Remaining { until: self.next_disposal_pass() })),"
        self.check_rejected_replacements(
            "custody-destroy", law, remaining, (f"{finish}\n            {remaining}",),
        )
        self.check_rejected_replacements(
            "custody-destroy", law, "if self.awaits_lost_cut(db_id).await? {", ("if false {",),
        )
        for shell in ("staging-disposal", "custody-destroy"):
            self.check_rejected_replacements(
                shell, "disposal refuses outstanding owner references before removing the root register",
                "self.retire_disposed_log(db_id).await?;", ("",),
            )
            self.check_rejected_replacements(
                shell, "disposal refuses outstanding owner references before removing the root register",
                "refuse_owner_references(store, db_id).await?;\n        self.delete_root_register_with_leases(db_id).await?;",
                ("self.delete_root_register_with_leases(db_id).await?;",),
            )

    def test_only_the_family_root_destroys_the_family_key(self):
        for shell, law in (
            ("custody-destroy", "the founder can destroy the lineage key only after its last child and edge are gone"),
            ("disposal-tombstone", "the founder destroys the family before forgetting its tombstone"),
        ):
            self.check_rejected_replacements(
                shell, law, "Some(_) => None,\n        };",
                ("Some(_) => self.last_root(db_id).await?,\n        };",),
            )
            self.check_rejected_replacements(
                shell, law, "Err(FamilyWait::Member) => None,",
                ("Err(FamilyWait::Member) => Some(condemned),",),
            )

    def test_missing_key_remask_reads_fresh_ancestor_erase_marks_and_fails_closed(self):
        shell = "custody-destroy"
        self.check_rejected_replacements(
            shell, "an unexplained missing key is a fault",
            "Err(unit_unreadable())",
            ("Ok(Absence::Erased)",),
        )
        remask_law = "ancestor remasking reads each ancestor's fresh erase mark and loads only entries past its cached position"
        for original, replacement in (
            ("let mut mark = marks.fresh(db).await?;", "let mut mark = marks.leased(db).await?;"),
            ("if limits::past_capture(retirement::through(retired), newest) {", "if false {"),
            ("if !limits::past_capture(mark.erase, newest) { return Ok(None); }", "if true { return Ok(None); }"),
            ("limits::past_capture(Some(*position), newest)", "true"),
            ("let prefix = committed_prefix(positions, db, mark, retired)?;", "let prefix = positions;"),
            ("if db == self.own { continue; }", "let _ = db;"),
        ):
            self.check_rejected_replacements(shell, remask_law, original, (replacement,))
        page_law = "an unexplained missing page refreshes ancestor erase masks once before failing with unit-unreadable"
        for original, replacement in (
            ("snapshot.remasked().await?.is_some_and(|remasked| remasked.explains(table, page))", "snapshot.remasked().await?.is_some()"),
            ("Err(unread) => (LeftRows::NotKnown, unread),", "Err(_) => (LeftRows::Nothing, missing_page(table)),"),
            ("KeylessPage::Lost | KeylessPage::NotKnown => Err(refused),", "KeylessPage::Lost | KeylessPage::NotKnown => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, page_law, original, (replacement,))

    def test_erasure_cannot_enter_a_burst(self):
        shell = "custody-destroy"
        gate = "the batch predicate rejects erasures and validation-only transactions"
        for original in ("self.request.uses_erasure()", "self.request.validates_only()", "self.request.ticket().is_some()"):
            self.check_rejected_replacements(shell, gate, original, ("false",))
        for law, original in (
            ("filling a burst stops at a nonbatchable command", "Ok(Submission::Write(work)) if joins_intake(side, &work) => {\n                budget.admit(&work);"),
            ("pre-publication intake also requires batchability", "Ok(Submission::Write(work)) if work.batchable() => {\n                            Box::pin(burst("),
            ("a command arriving during an append joins only if it is batchable", "Some(Submission::Write(work)) if work.batchable() => {"),
            ("possible erases include both native arms and the typed submit", ".and(self.otherwise.used())"),
        ):
            self.check_rejected_replacements(shell, law, original, ("",))
        serial = (
            "let mut resolved = Box::pin(database.apply_serial_transaction(\n"
            "                    &request, origin.transaction(), origin.premises(),\n"
            "                )).await;"
        )
        self.check_rejected_replacements(
            shell, "a nonbatchable command waits for the serial method before it replies", serial,
            ("let mut resolved = Err(order_error(\"unordered\"));", serial.replace("origin.transaction()", "TransactionOrder::Local"),
             serial.replace("origin.premises()", "None")),
        )

    def test_typed_range_endpoint_controls(self):
        shell = "predicate-erasure"
        self.check_rejected_replacements(
            shell, "typed endpoints must have the same variant",
            "if !start.is_of_type(end) { return Err(RangeFault::TwoTypes); }",
            ("if false { return Err(RangeFault::TwoTypes); }",),
        )

    def test_disposal_paging_uses_the_keeper_interval_upper_bound(self):
        law = "the disposal incident uses the keeper interval upper bound or pages unwitnessed"
        self.check_rejected_replacements(
            "predicate-erasure", law, "deadline::pages(Some(paging_from(erase_by).0), time.observe().await.ok().map(|now| now.upper().0))",
            ("deadline::pages(Some(paging_from(erase_by).0), time.observe().await.ok().map(|now| now.lower().0))",
             "deadline::pages(Some(paging_from(erase_by).0), Some(erase_by.0))",),
        )

    def test_inflight_deadline_controls(self):
        shell = "predicate-erasure"
        self.check_rejected_replacements(
            shell, "the in-flight deadline arms by the one rule and an unarmed window is empty, never held open (G3)",
            "bound_step::inflight_cutoff(t_e, lapse::arm(t_e, self.0))",
            ("bound_step::inflight_cutoff(Timestamp::MAX, lapse::arm(t_e, self.0))",),
        )
        self.check_rejected_replacements(
            shell, "a failed arming closes the window at admission",
            "None => admission,", ("None => Timestamp::MAX,",),
        )
        self.check_rejected_replacements(
            shell, "restore binds the erase section to the recorded head",
            "HeadCut::anchored(cut, witness.bytes(), section.bytes(), erase_section.bytes())",
            ("HeadCut::anchored(cut, witness.bytes(), section.bytes(), &[])",
             "HeadCut::anchored(cut, &[], section.bytes(), erase_section.bytes())"),
        )
        self.check_rejected_replacements(
            shell, "the head cut frames the witnessed floor and both history sections",
            "for section in [witness, lineage, erasure]",
            ("for section in [lineage, erasure]", "for section in [witness, lineage]"),
        )
        self.check_rejected_replacements(
            shell, "the fresh upper bound must precede the cutoff less the margin",
            "lapse::before(cutoff, witnessed_upper)", ("witnessed_upper <= cutoff",),
        )
        self.check_rejected_replacements(
            shell, "the fresh upper bound must precede the cutoff less the margin",
            "cutoff.is_some_and(|cutoff| lapse::before(cutoff, witnessed_upper))",
            ("cutoff.is_none_or(|cutoff| lapse::before(cutoff, witnessed_upper))",),
        )
        self.check_rejected_replacements(
            shell, "the default in-flight bound is the declared deployment default",
            "fn default() -> Self { Self::DEFAULT }", ("fn default() -> Self { Self(Self::MAX) }",),
        )
        self.check_rejected_replacements(
            shell, "closed and straddling spans refuse delivery", "self.open.told_above(position)",
            ("self.open.told_above(u64::MAX)",),
        )
        self.check_rejected_replacements(
            shell, "the exact ledger admission supplies the bound or refuses",
            ".filter(|entry| entry.t_e == admitted)", ("", ".filter(|entry| entry.t_e <= admitted)"),
        )
        self.check_rejected_replacements(
            shell, "the applied head supplies folded own erases beyond the captured position",
            "self.meta.last_restore_marker() != restore", ("false",),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "let fresh = db.refresh_for_delivery().await;", ("let fresh = Ok(());", "let fresh = db.refresh_current().await;"),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "erasure.recorded_deadline(position, admitted).await",
            ("current.deadline(admitted)", "erasure.recorded_deadline(position + 1, admitted).await"),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "for (position, admitted) in own {", ("for (position, admitted) in own.into_iter().take(1) {",),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "earliest, Arc::clone(db.log())", ("None, Arc::clone(db.log())", "earliest, Arc::clone(other.log())"),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "Self::exec_erase_inflight(db, check.held, check.restore).await",
            ("Self::exec_erase_inflight(db, check.held, None).await",),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "n.held == check.held && n.restore == check.restore",
            ("n.held == check.held", "n.restore == check.restore", "true"),
        )
        self.check_rejected_replacements(
            shell, "the actor resolves each missed erase at its recorded in-flight bound",
            "Err(error) => Err(error.clone()),", ("Err(_) => Self::exec_erase_inflight(db, check.held, check.restore).await,",),
        )
        self.check_rejected_replacements(
            shell, "the actor takes a bounded run of consecutive delivery checks before refreshing",
            "let available = desk.input.len().min(MAX_CHECKS - 1);", ("let available = usize::MAX;",),
        )
        self.check_rejected_replacements(
            shell, "delivery judges the recorded deadline on a fresh keeper witness's upper bound and refuses without one",
            "WitnessedUpper::from_widened(now.upper())",
            ("WitnessedUpper::from_widened(now.lower())",),
        )
        self.check_rejected_replacements(
            shell, "delivery judges the recorded deadline on a fresh keeper witness's upper bound and refuses without one",
            "own_deadline.into_iter().chain(ledger).min()",
            ("own_deadline", "ledger", "own_deadline.into_iter().chain(ledger).max()"),
        )
        self.check_rejected_replacements(
            shell, "an IID masked only through an earlier admission still misses the next one",
            "mark_span(*mark, held.and_then(|held| held.mark(*iid)))",
            ("held.and_then(|held| held.mark(*iid)).is_none().then_some((None, mark.time))",),
        )
        self.check_rejected_replacements(
            shell, "the deadline spans all recorded admissions above the held mask",
            "span_deadline(recorded, *span).map(Some)",
            ("recorded.get(&span.1).copied().map(Some).ok_or(Unrecorded)",),
        )
        self.check_rejected_replacements(
            shell, "a committed position is past capture exactly when present and strictly newer",
            "(Some(next), Some(at)) => at < next,", ("(Some(next), Some(at)) => at <= next,",),
        )
        for original, mutants in (
            ("let deadline = self.inflight()?.deadline(self.t_e);", ("let deadline = Timestamp::MAX;",)),
            ("limits::past_capture(mark.erase, newest)", ("false",)),
            ("limits::past_capture(Some(*position), newest)", ("true", "false")),
            ("erased.close_units(self.units.iter().copied(), deadline);", ("",)),
            ("entry.read_into(delta, db, position, &subjects)?;", ("",)),
        ):
            self.check_rejected_replacements(shell, "every ledger admission records its own deadline at the retained time", original, mutants)
        self.check_rejected_replacements(
            shell, "a missed unit closure supplies its deadline even without an IID or a local erase position",
            "earliest_of(&self.closed, None,", ("earliest_of(&held.closed, None,",),
        )
        self.check_rejected_replacements(
            shell, "a missed unit closure supplies its deadline even without an IID or a local erase position",
            "Ok((!held.closes_in_memory(unit)).then_some(*deadline))", ("Ok(held.closes_in_memory(unit).then_some(*deadline))",),
        )
        self.check_rejected_replacements(
            shell, "joining a closure preserves the earliest recorded deadline of each unit",
            "note(&mut self.closed, unit, deadline, sooner);", ("self.closed.insert(unit, deadline);",),
        )
        self.check_rejected_replacements(
            shell, "the deadline spans all recorded admissions above the held mask",
            "let recorded = &self.inflight_until;", ("let recorded = &held.inflight_until;",),
        )
        self.check_rejected_replacements(
            shell, "a missed ledger boundary contributes the recorded deadline even when its coordinate is already masked",
            "known.contains(boundary)", ("known.iter().any(|entry| entry.time == boundary.time)",),
        )
        self.check_rejected_replacements(
            shell, "a missed ledger boundary contributes the recorded deadline even when its coordinate is already masked",
            "recorded.get(&boundary.time).copied().map(Some).ok_or(Unrecorded)", ("Ok(recorded.get(&boundary.time).copied())",),
        )
        self.check_rejected_replacements(
            shell, "a missed ledger boundary contributes the recorded deadline even when its coordinate is already masked",
            "if first_left(&self.left_out, |_, left| !held.holds_erase_of(left.issuer, Version(left.position))).is_some() {", ("if false {",),
        )
        self.check_rejected_replacements(
            shell, "masks never answer that no erase named a row while they left a row of the table in the ledger",
            "super::left_step::answered(left, self.boundaries.get(table))", ("Ok(self.boundaries.get(table))",),
        )
        self.check_rejected_replacements(
            shell, "masks never answer that no erase named a row while they left a row of the table in the ledger",
            "let left = first_left(&self.left_out, |of, left| of == table && asks(left));", ("let left = None;",),
        )
        for law, original, mutants in (
            ("an opening asks whether its root is published only after each ledger said how far it is settled",
             "&& match published.await {", ("&& match Ok::<bool, Anomaly>(true) {",)),
            ("an open database never leaves out more rows than its opening did",
             "if !cache.ledgers.contains_key(&db) { cache.settled.entry(db).or_insert(kept); }", ("cache.settled.insert(db, kept);",)),
            ("an open database never leaves out more rows than its opening did",
             "ledger.left = opening::combined_bound(ledger.left, left);", ("ledger.left = left;", "")),
            ("an open database never leaves out more rows than its opening did",
             "if opening::leaves_rows(left, position) {", ("if opening::leaves_rows(ledger.left, position) {",)),
            ("a reading that was cut short for one root serves no other root",
             "opening::still_serves(ledger.left, self.left_through(own, db))", ("true", "opening::still_serves(None, self.left_through(own, db))")),
            ("a reading that was cut short for one root serves no other root",
             ".filter(|(db, held)| self.serves(own, **db, held))", ("",)),
            ("a reading that was cut short for one root serves no other root",
             "if judged.iter().any(|(db, ledger)| !self.serves(own, *db, ledger)) { return Reading::of(own, &judged, &self.birth_masks).erasures; }", ("",)),
            ("no later root leaves out more than one before it", "past.retain(|db, _| !self.whole.contains(db));", ("",)),
            ("no later root leaves out more than one before it", "chain.iter().copied().chain(settled.into_keys())", ("settled.into_keys()",)),
            ("a marker without its body, of another family or out of its order is refused",
             "if following(marker.before, settled.through, settled.entries).is_none() {", ("if false {",)),
            ("a marker without its body, of another family or out of its order is refused",
             "if marker.issuer != *issuer.as_bytes() || marker.entry", ("if marker.entry",)),
            ("a marker is made from the one that stands and from what the review read",
             "roots::carried(&before.kept_of(store, database).await?, &roots, uploads)", ("roots::carried(&Kept::born(true), &roots, uploads)",)),
            ("the word that no older upload is open comes from the review of the images",
             "NoOlderUploads::of(false, &judged, open.is_some())", ("NoOlderUploads::of(false, &[], false)",)),
            ("the rows of learned models are always read", ".filter(|table| !asks_beside_files(table));", (";",)),
            ("only a root that the register names as published leaves rows in the ledger",
             "let published = RegisteredRetainedRoot::is_published_now(store, reader.database(), root.through, root.root_publish.root);",
             ("let published = std::future::ready(Ok(true));",)),
            ("a reader decides what it leaves in the ledgers before it reads them",
             "if let Some(opening) = &database.seat.opening_root { database.leave_settled_rows(opening.root.root()).await?; }\n", ("",)),
            ("a reader decides what it leaves in the ledgers before it reads them",
             "super::erasure::leave_settled_rows(&erasure_reader, store.as_ref(), &chain, cold).await;", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_rejected_replacements(
            shell, "closed and straddling spans refuse delivery",
            ".ok_or_else(|| Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,",
            (".unwrap_or_default(); let _ = (|| Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,",),
        )
        self.check_rejected_replacements(
            shell, "duplicate records preserve the earlier in-flight deadline", "note(&mut self.inflight_until, t_e, until, sooner);",
            ("note(&mut self.inflight_until, t_e, until, later);",),
        )
        self.check_rejected_replacements(
            shell, "the configured in-flight and rewrite bounds must fit the legal deadline",
            "if !bound_step::fits(inflight.as_nanos(), rewrite.as_nanos(), 0, LEGAL_ERASURE_BOUND.as_nanos()) {", ("if false {",),
        )

    def test_fold_subfolds_preserve_schema_pins_and_history(self):
        shell = "fold-subfolds"
        self.check_rejected_replacements(
            shell, "the root publication records the aggregate and compaction rechecks the local horizon",
            ".reader_lease_floor(meta, lane).await?",
            (".reader_lease_floor(meta, None).await?",),
        )
        self.check_rejected_replacements(
            shell, "the root publication records the aggregate and compaction rechecks the local horizon",
            "let writer_history_floor = self.database.floor_in_force().await?.position;",
            ("let writer_history_floor = 0;", "let writer_history_floor = u64::MAX;"),
        )
        self.check_rejected_replacements(
            shell, "applying per-family schema admission invokes AdmittedSchemas apply",
            "next.index_mut().admit_schemas(admission, inventory, self.index.cut.basis.version())?;",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "expiry removes every pin that no longer holds",
            "for name in expired {\n            self.pins.remove(&name);\n        }", ("",),
        )
        self.check_rejected_replacements(
            shell, "fork visibility names the selected cut while keeping the pinned root version (SHARD-v2 R60 P1 §4)",
            "ForkCap {\n                at: root.version.0,\n                position: cut.basis.position(),\n                system_time: effective_cap.unwrap_or(cut.system_time),\n                valid_time,\n            }",
            ("ForkCap { at: root.version.0, position: root.version.0, system_time: root.time }",),
        )
        for original, mutants in (
            ("instant_series.rewind(rtdb_storage_encoding::coord::Version(position))?;\n        Ok(())",
             ("Ok(())", "instant_series.rewind(rtdb_storage_encoding::coord::Version(position))?;\n        self.erasure = Default::default();\n        Ok(())")),
            ("retention.end_undone_claims(database, position, cap);", ("",)),
            ("table_versions.advance_all(rtdb_storage_encoding::coord::Version(at));", ("",)),
        ):
            self.check_rejected_replacements(shell, "restore adds its cap and rewinds versioned subfolds", original, mutants)
        self.check_rejected_replacements(
            shell, "restore adds its cap and rewinds versioned subfolds",
            "owner_counters.rewind(rtdb_storage_encoding::coord::Version(position));",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "restoration requires the previous marker before recording its link",
            "if !restore.link().follows(self.restore_links().next(), restore.previous_marker)",
            ("if false",),
        )
        self.check_rejected_replacements(
            shell, "restore clips definitions only through its selected cut",
            "self.tables = definitions_set_by(&self.tables, cap);",
            ("self.tables = self.tables.clone();",),
        )
        self.check_rejected_replacements(
            shell, "restore clips definitions only through its selected cut",
            ".filter(|defined| defined.line().reached_by(cap)).cloned()",
            (".cloned()",),
        )

    def test_page_values_cannot_survive_in_children_or_stale_statistics(self):
        redacted = ("let batch = same_rows(batch, RecordBatch::try_new(schema, columns).map_err(invalid)?)?;\n"
                    "    EventBatch::new(batch.clone())?;")
        statistic = "let leaf = rtdb_format::columns_for_event_page(&batch, calculate_blooms, seed)?;"
        for law, original, replacement in (
            ("nonnull operation children receive only surviving offsets",
             "let child = rtdb_columnar::kernel::take_from_array(op.child(id).as_ref(), &UInt32Array::from(rows), memory)?;\n"
             "        Ok(Arc::clone(child.array()))",
             "Ok(Arc::clone(op.child(id)))"),
            ("a slot drops its operation payload and blanks its entity key",
             "page_step::entity_key(*slotted, keys.value(row))", "keys.value(row)"),
            ("a slot drops its operation payload and blanks its entity key",
             "without_entity_keys(column, &slotted)", "without_entity_keys(column, &erased)"),
            ("a slot drops its operation payload and blanks its entity key",
             "kinds.iter().copied().map(slot_step::slot_masks).unzip()",
             "kinds.iter().copied().map(|kind| (kind.is_some(), kind.is_some())).unzip()"),
            ("nonnull operation children receive only surviving offsets",
             "slot_step::needs_delete_leg(slotted)", "slot_step::needs_delete_leg(&[])"),
            ("nonnull operation children receive only surviving offsets",
             "slot_step::operation_leg(*slot, erase, delete,", "slot_step::operation_leg(*slot, erase, Some(erase),"),
            ("nonnull operation children receive only surviving offsets",
             "rows.push(slot_step::operation_offset(*slot,", "rows.push(slot_step::operation_offset(None,"),
            ("redaction selects non erase versions by their full coordinates",
             "slot_event_page(batch, |iid, at, version, ordinal| slot_step::erase_slot(hides(iid, at, version, ordinal))",
             "slot_event_page(batch, |iid, at, version, ordinal| slot_step::erase_slot(!hides(iid, at, version, ordinal))"),
            ("redaction selects non erase versions by their full coordinates",
             "slot(header.iid, header.system_from, header.version().transaction_version().0, header.ordinal())",
             "slot(header.iid, header.system_from, header.version().transaction_version().0, 0)"),
            ("redaction selects non erase versions by their full coordinates",
             "slot_for(header.op, named, evidence)", "named"),
            ("redaction selects non erase versions by their full coordinates", " && events.holds_evidence(row)", ""),
            ("document statistics are rebuilt on the redacted batch",
             redacted + "\n    " + statistic, statistic + "\n    " + redacted),
            ("the metadata leaf takes the patched block statistics",
             "columns: LeafColumns::new(leaf.clone())", "columns: LeafColumns::new(Vec::new())"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_page_values_keep_room_for_what_an_erase_empties(self):
        for law, original, replacement in (
            ("a page keeps room for the nulls that an erase writes into the evidence",
             "!stores_bitmap(null_count, gains_nulls)",
             "null_count == 0"),
            ("the columns with such room are the evidence of an event",
             "PATCHED_COLUMNS.contains(",
             "PATCHED_COLUMNS[1..].contains("),
            ("an erase empties the columns that keep such room, and no other",
             "for evidence in EVIDENCE_FIELDS {",
             "for evidence in [\"_delete_units\", \"_retry_horizon\"] {"),
            ("the delete units are the only event evidence stored for erasure",
             "[&str; 1] = [\"_delete_units\"]",
             "[&str; 1] = [\"_retry_horizon\"]"),
            ("an erase empties the columns that a file keeps room in",
             "[&str; 1] = rtdb_ipc::canonical::PATCHED_COLUMNS",
             "[&str; 1] = [RETRY_HORIZON_FIELD]"),
            ("an erase that a page stops is told with the name of its file",
             "file: site.original.to_string(), block,",
             "file: site.metadata.to_string(), block,"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_page_values_rewrite_one_row_group_at_a_time(self):
        for law, original, replacement in (
            ("an erase goes through a Parquet file one row group at a time and sends the file that read back",
             "Ok(slot_event_page(batch, slot, false, seed, &room)?.is_none())", "Ok(true)"),
            ("a rewrite runs on a thread for blocking work and ends with the wait for it",
             "let _waits = stop.clone().drop_guard();", ""),
            ("a rewrite runs on a thread for blocking work and ends with the wait for it",
             "run_offloaded(runtime, move || {", "std::future::ready({"),
            ("a row group is given back before the next one is read",
             "if stop.is_cancelled() { return Err(closed()); }\n                let (_held", "let (_held"),
            ("the rebuilt statistics of a row group are kept only once they are paid for",
             ".extend(bytes)?;", ";"),
            ("a row group is given back before the next one is read",
             "writer.write_event_page(next, &memory)?;", "pages.push((next.clone(), _held));"),
            ("a row group is given back before the next one is read",
             "row_groups_step::page_to_write(&batch, patched.as_ref())", "&batch"),
            ("a rewritten Parquet file is given only once all of it read back",
             "if !row_groups_step::same_page_count(reader.page_count(), written.len()) { return Err(unlike_written()); }", ""),
            ("a rewritten Parquet file is given only once all of it read back",
             "rows_of(&batch)? == *rows", "true"),
            ("a rewritten Parquet file is given only once all of it read back",
             "|| settled(&batch)", "|| Ok(true)"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_page_values_keep_block_layout_and_discard_old_sketches(self):
        for law, original, replacement in (
            ("the rebuilt block uses the original schema and both footer lengths",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length, memory)",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length + 8, memory)"),
            ("the rebuilt page pads the new bytes with zeros", "block.resize(metadata_end + body_end, 0);",
             "block.extend_from_slice(&original_body);"),
            ("patched run index metadata discards old sketches", ("let mut sink = rtdb_ipc::ArrowFileBuffer::new(memory)?;\n"
                                                                  "    let digests"),
             ("let mut sink = previous_sketches;\n"
              "    let digests")),
            ("patched run index metadata discards old sketches", "file.write_slot_overlay(&directory, &point.directory, &bytes, &mut sink, memory)",
             "file.write_slot_overlay(&directory, &point.directory, &bytes, previous_sketches, memory)"),
            ("patched run index metadata discards old sketches", "file.write_slot_overlay(&directory, &point.directory, &bytes, &mut sink, memory)",
             "file.write_run_index(&directory, &mut sink)"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_keyed_merge_carriage_mutants(self):
        shell = "keyed-merge-carriage"
        self.check_rejected_replacements(shell,
            "only placed routed receipts may be ahead of the receiver's transaction head",
            "placement, record.local_slots().is_some(),", ("placement, false,",))

    def test_keyed_changes_mutants(self):
        shell = "keyed-changes"
        self.check_rejected_replacements(shell,
            "a possible survivor repair with no image does not produce a keyed marker (R74)",
            '!is_exact_image_change_key(&position.key) && request.scope.access().is_allowed()',
            ('request.scope.access().is_allowed()',))
        self.check_rejected_replacements(shell,
            "ordinary Changes bounds and resumes on physical writer slots (R74)",
            "let slots = commit.local_writer_slots().unwrap_or_default();", ("let slots = commit.local_slots().unwrap_or_default();",))
        ordered = "the keyed feed seeks the disjoint hash cover in original receipt order (R74)"
        self.check_rejected_replacements(shell, ordered,
            "postings.range((after, Bound::Included(through)))",
            ("postings.range((Bound::Unbounded, Bound::Included(through)))",))
        self.check_rejected_replacements(shell, ordered, "let repeated = self.delivered == Some(position);", ("let repeated = false;",))
        self.check_rejected_replacements(shell, "the hosted owner projects only routed receipts from point histories (R74)",
            "let selected_receipt = |at, key| selected.contains(&EventPosition { at: Version(at), key });",
            ("let selected_receipt = |_, _| true;",))

    def test_placed_grouped_kept_totals_hand_off_settle_inherited_masks_and_merge_owners(self):
        shell = "kept-settlement"
        for law, original, mutants in (
            ("the masked row's evidence carries each grouped projection's payload-free group, derived from the stored version under the table's birth coverage (SHARD-v2 R44)",
             "maintained_keys(&defined, 0, self.cut().system_time.0)",
             ("section_keys(&defined.def, 0)",)),
            ("the masked row's evidence carries each grouped projection's payload-free group, derived from the stored version under the table's birth coverage (SHARD-v2 R44)",
             "if let Some(group) = groups.group(&defined, projection, added, key, valid, stored, cells)? {",
             ("if let Some(group) = None::<rtdb_index::kept_total::KeptGroup> {",)),
            ("the masked row's evidence carries each grouped projection's payload-free group, derived from the stored version under the table's birth coverage (SHARD-v2 R44)",
             "ErasedColumns::Except(&defined.uncovered_fields)",
             ("ErasedColumns::WholeRow",)),
            ("a masked row's group is one of its own projections, once, at the row's own place (SHARD-v2 R44)",
             "projections.contains(&projection),",
             ("true,",)),
            ("a grouped read sums the owner's own and absorbed partials of the place (SHARD-v2 R44, R57 §3.1)",
             "let start = (section.clone(), prefix.to_vec(), (Timestamp::MIN, Version(0)), false, None);",
             ("let start = (section.clone(), prefix.to_vec(), (Timestamp::MIN, Version(0)), false, Some((0, 0)));",)),
            ("a placed database's grouped residue in an answer guard is every owner's partial at the pinned predecessor, never the deciding head's alone (SHARD-v2 R44, R57 §3.1)",
             "places.into_iter().filter(|place| admits_carry(place)).try_fold(",
             ("places.into_iter().take(1).filter(|place| admits_carry(place)).try_fold(",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_inherited_settlement_and_a_peer_predecessor_go_by_the_applying_version(self):
        for shell, law, original, mutants in (
            ("kept-settlement", "the settle-once ledger and the kept count name the coordinate the ending applies at (SHARD-v2 V11, R70)",
             "erasure.settled_events.insert(key, (at.system_time, at.basis.position()));",
             ("erasure.settled_events.insert(key, (next.head().system_time, next.head().basis.position()));",)),
            ("kept-settlement", "the settle-once ledger and the kept count name the coordinate the ending applies at (SHARD-v2 V11, R70)",
             "self.keep_total_count_at(&event.table, &event.place, event.projection, 1, at, floor)",
             ("self.keep_total_count(&event.table, &event.place, event.projection, 1, floor)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_inherited_expiry_counts_use_the_authenticated_cut_and_source(self):
        shell = "kept-settlement"
        for law, original, replacement in (
            ("inherited masks capture exact version erases and require the mask to end the selected source version",
             "                .chain(erased.exact().map(|(iid, _, _)| iid))", ""),
            ("inherited masks capture exact version erases and require the mask to end the selected source version",
             "if !erased.erases(iid, from, version, ordinal) { continue; }", ""),
            ("a masked row counts where it did at its erase: alive then in the totals that keep erased rows, expired then in those that fold",
             "counts_ended(projection, deadline, erased_at.0)", "counts_ended(projection, None, erased_at.0)"),
            ("a masked row counts where it did at its erase: alive then in the totals that keep erased rows, expired then in those that fold",
             "named.or_else(|| erased.t_e(iid))", "Some(self.cut().system_time)"),
            ("the rows of an inherited mask settle once each at the unchanged row cut",
             "let applying = self.head();", "let applying = Cut { basis: rtdb_value::coord::Cut::new(self.head().basis.database_id(), at.0), ..self.head() };"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_no_object_reachable_from_any_image_of_the_newest_root_of_roots_is_retired_or_collected(self):
        # SHARD-v2 §2, K11 (gc-shared-fix): a split receiver lists the giver's files by reference and a merge re-admits the
        # merged shard's files at home, so the images of one root of roots share objects. The one file reach follows every
        # listed shard root, every collector uses it, a root of roots retires nothing any of its images reaches, a record never
        # retires what it adds, and collection keeps whatever a current root of a sharded database reaches.
        shell = "shared-reach"
        for law, original, mutants in (
            ("every collector reaches a root's files through the one reachable_files (SHARD-v2 §2, K11)",
             "let files = BoundedCatalog::reachable_files(*root, storage.store().clone(), names, Arc::clone(cache), storage.head_codec());",
             ("let files = futures::stream::empty();",)),
            ("an exact object the same record adds stays out of collection",
             "objects.retain(|key| !added.contains(key));",
             ("",)),
            ("every recorded object follows sealed successors in the retry order",
             "ordered.append(&mut recorded);",
             ("recorded.append(&mut ordered);",)),
            ("an object collection keeps is never punctured (SHARD-v2 §2, K11)",
             ".filter(|(key, _)| deleted.contains(key))",
             ("",)),
            ("a raised floor can replace local root evidence only under aligned admission",
             "raised.position, raised.time.0, meta.placed(), restorable.position, restorable.time_micros,",
             ("raised.position, raised.time.0, false, restorable.position, restorable.time_micros,",)),
            ("a raised floor can replace local root evidence only under aligned admission",
             "    if !present_recovery_basis(seen, newest)? { return Ok(None); }\n", ("",)),
            ("a retirement record never retires a key it adds (SHARD-v2 §2, K11)",
             "retired: kept, added,",
             ("", "retired, added,",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "collection keeps no file reach of its own beside reachable_files (SHARD-v2 §2, K11)",
            "let files = BoundedCatalog::reachable_files(*root, storage.store().clone(), names, Arc::clone(cache), storage.head_codec());",
            ("let files = BoundedCatalog::reachable_files(*root, storage.store().clone(), names, Arc::clone(cache), storage.head_codec());\n"
             "        let own: Vec<_> = catalog.tries(table).await?.descriptors().to_vec();",))

    def test_placed_sections_leave_ordinary_descriptors_and_admission_frozen(self):
        manifest = RULES / "placed-only-descriptors-frozen.json"
        checks = json.loads(manifest.read_text())["checks"]
        for path, original, replacement, failure in (
            ("rust/crates/history/proto/birth.proto", "optional uint64 parent_version = 2;",
             "optional uint64 parent_version = 3;", "PO-1 descriptor source changed"),
            ("rust/crates/history/proto/controls.proto", "optional sint64 marker_commit_micros = 8;",
             "optional sint64 marker_commit_micros = 11;", "PO-1 descriptor source changed"),
            ("rust/crates/fold-persisted/proto/catalog.proto", "uint64 boundary_end = 3;",
             "uint64 boundary_end = 4;", "PO-1 descriptor source changed"),
            ("rust/crates/tx-contract/proto/outcome.proto", "message PlacementClass {",
             "message PlacementClass { bytes placed_extension = 98;", "PO-1 descriptor source changed"),
            ("rust/crates/tx-contract/proto/outcome.proto", "message TransactionMetadata {",
             "message TransactionMetadata { bytes placed_extension = 98;", "PO-1 descriptor source changed"),
            ("rust/crates/tx-contract/proto/outcome.proto", "message Mutation {\n  reserved 10, 19;",
             "message Mutation {\n  bytes placed_extension = 98;\n  reserved 10, 19;", "PO-1 descriptor source changed"),
            ("rust/crates/fold-persisted/proto/census.proto", "repeated PersistedCensusEntry persisted = 2;",
             "repeated PersistedCensusEntry persisted = 1;", "PO-1 descriptor source changed"),
            ("rust/crates/fold-persisted/proto/registers.proto", "message BranchTableEntry {",
             "message BranchTableEntry { bytes placed_stage = 98;", "PO-1 descriptor source changed"),
            ("rust/crates/catalog/proto/publication.proto", "    message Derivation {",
             "    message Derivation { bytes placed_owner = 98;", "PO-1 descriptor source changed"),
            ("rust/crates/fold-persisted/src/catalog_image/inventory.rs", "inventory.add_lazy::<crate::history::SetGlobals>()",
             "inventory.add::<crate::history::SetGlobals>()", "PO-1 open admission set changed"),
        ):
            with self.subTest(path=path, original=original), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                source = (ROOT / path).read_text()
                target.write_text(source)
                check = {**next(check for check in checks if path in check["paths"]), "paths": [path]}
                if "frozen_proto" in check:
                    check["frozen_proto"] = {path: check["frozen_proto"][path]}
                trial = root / manifest.name
                trial.write_text(json.dumps({"checks": [check]}))
                self.assertEqual(check_shell(SourceTree(root), trial), [])
                self.assertEqual(source.count(original), 1)
                target.write_text(source.replace(original, replacement))
                self.assertEqual(check_shell(SourceTree(root), trial), [f"{manifest.stem}: {failure}: {path}"])

    def test_r87_held_reader_uses_placed_data_slots_and_folds_no_share(self):
        shell = "held-data-frame-reader"
        for law, original, mutants in (
            ("X1-S checks Held using the recorded position in both entry readers",
             "decoded(codec, at, opened)", ("decoded(codec, Lsn(1), opened)",)),
            ("X1-S checks Held using the recorded position in both entry readers",
             "decoded(codec, at, codec.open_image(at, image)?)", ("decoded(codec, Lsn(1), codec.open_image(at, image)?)",)),
            ("X1-S checks Held using the recorded position in both entry readers",
             "continuing_parts(codec, body, &header, at)?", ("continuing_parts(codec, body, &header, Lsn(1))?",)),
            ("X1-S checks Held using the recorded position in both entry readers",
             "codec.validate_retained_operation(&operation, header, at)?;",
             ("codec.validate_retained_operation(&operation, header, Lsn(1))?;",)),
            ("X1-S opens the protected Held body at its authenticated position",
             "rtdb_tx::log_entry::payload_body(payload.plaintext(), &opening.header, at)?",
             ("rtdb_tx::log_entry::payload_body(payload.plaintext(), &opening.header, Lsn(1))?",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_retirement_gate(self):
        shell = "retirement-gate"
        for law, original, mutants in (
            ("authorize gives the authority only once no condition is open",
             "            open => Err(Anomaly::from_code(", ("            _ => Ok(Self(windows)),\n            open => Err(Anomaly::from_code(",)),
            ("no erase retires while one of its three conditions is open",
             "const OPEN_CONDITIONS: &[&str] = &[\n", ("const OPEN_CONDITIONS: &[&str] = &[];\nconst CLOSED_CONDITIONS: &[&str] = &[\n",)),
            ("no erase retires while one of its three conditions is open",
             '    "a recovery image is judged by its own closures and never by the runs of closed units",\n', ("",)),
            ("only a test gets the authority without the check",
             '    #[cfg(any(test, feature = "test-support"))]\n    pub fn for_test', ("    pub fn for_test",)),
            ("the archive must pay for this exact entry and mask",
             "        routers_settled(subjects, archive),", ("        true,",)),
            ("the archive must pay for this exact entry and mask",
             "archive.evidence.family_mask_digest == Some(mask)", ("archive.evidence.family_mask_digest.is_some()",)),
            ("router evidence is compared against the erased models",
             "models.is_some(), routers.is_some(), line_matches",
             ("routers.is_some(), routers.is_some(), line_matches", "models.is_some(), routers.is_some(), true")),
            ("a unit that has to be looked up is neither closed nor open for whoever takes a new version",
             "for runs in masks.runs_to_ask(unit)? {",
             ("for runs in masks.runs_to_ask(unit).unwrap_or_default() {",)),
            ("a unit that has to be looked up is neither closed nor open for whoever takes a new version",
             "let answer = own.map_or_else(|| runs.ask(unit), |own| own.ask(&runs, unit));",
             ("let answer = runs.ask(unit);", "let answer = Some(false);")),
            ("a unit that has to be looked up is neither closed nor open for whoever takes a new version",
             "Closes::Closed => Some(true),", ("Closes::Closed => Some(false),",)),
            ("a unit that has to be looked up is neither closed nor open for whoever takes a new version",
             "Closes::Ask => ask_runs(masks, own, unit),", ("Closes::Ask => Some(false),", "Closes::Ask => Some(true),",)),
            ("a unit that has to be looked up is neither closed nor open for whoever takes a new version",
             "    found.ok_or_else(unit_not_known)", ("    Ok(found == Some(true))",)),
            ("the domain collector setter stores only checked retirement authority",
             "pub fn with_retirement_windows(mut self, windows: Option<rtdb_domain::erase_retirement::EnabledRetirement>) -> Self {",
             ("pub fn with_retirement_windows(mut self, windows: Option<rtdb_domain::erase_retirement::Windows>) -> Self {",)),
            ("the erasure storage setter stores only checked retirement authority",
             "pub fn with_retirement_windows(mut self, windows: Option<rtdb_domain::erase_retirement::EnabledRetirement>) -> Self {",
             ("pub fn with_retirement_windows(mut self, windows: Option<rtdb_domain::erase_retirement::Windows>) -> Self {",)),
            ("only checked retirement authority can make an entry eligible to publish",
             "archive: Option<&ArchivedPurge>,\n    enabled: EnabledRetirement, now: WitnessedLower",
             ("archive: Option<&ArchivedPurge>,\n    enabled: Windows, now: WitnessedLower",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_whoever_takes_a_new_version_asks_the_one_question(self):
        asked = "let in_family = view.head.snapshot().closes_one([digest]);"
        self.check_forbidden_replacements(
            "retirement-gate", "another place that judges the three answers for a closed unit", asked,
            ("let in_family = Ok(view.head.snapshot().lineage_erasures().closes(&digest) == rtdb_fold_core::erasure::Closes::Closed);",))
        self.check_forbidden_replacements(
            "retirement-gate", "another caller that asks memory alone whether a unit is closed", asked,
            ("let in_family = Ok(view.head.snapshot().lineage_erasures().closes_in_memory(&digest));",))
        self.check_forbidden_replacements(
            "retirement-gate", "another caller that takes the closed units from memory", asked,
            ("let in_family = Ok(view.head.snapshot().lineage_erasures().closed_units().any(|closed| closed == digest));",))
        self.check_forbidden_replacements(
            "retirement-gate", "another caller that asks memory alone whether a dependency is closed", asked,
            ("let in_family = Ok(view.head.snapshot().lineage_erasures().closes_dependency(&digest, 0));",))

    def test_retirement_gate_requires_landed_laws(self):
        manifest = RULES / "retirement-gate.json"
        requires = json.loads(manifest.read_text())["requires"]
        self.assertEqual(set(requires), {"unit-binding-retirement"})
        with tempfile.TemporaryDirectory() as directory:
            rules = Path(directory)
            trial = rules / manifest.name
            trial.write_text(manifest.read_text())
            for name in requires:
                dependency = f"{name}.json"
                (rules / dependency).write_text((RULES / dependency).read_text())
            self.assertEqual(check_shell(REPOSITORY, trial), [])
            for name in requires:
                with self.subTest(prerequisite=name):
                    dependency = rules / f"{name}.json"
                    original = dependency.read_text()
                    dependency.unlink()
                    with self.assertRaisesRegex(ValueError, f"retirement-gate: missing required shell {name}"):
                        check_shell(REPOSITORY, trial)
                    dependency.write_text(json.dumps({"checks": [{
                        "paths": ["spec/erasure.allium"],
                        "require": {"prerequisite law": "(?!)"},
                    }]}))
                    self.assertEqual(check_shell(REPOSITORY, trial), [f"{name}: missing prerequisite law in spec/erasure.allium"])
                    dependency.write_text(original)

    def test_n1_idle_floor_mutants(self):
        shell = "n1-idle-floor"
        self.check_rejected_replacements(
            shell, "The ordered reader append checkpoints the Beacon before replying",
            "if plan_step::horizon_visible(committed_ok, published_ok) {", ("if committed_ok {",),
        )
        for law, original, mutant in (
            ("A reported idle time advances the HeadWitness and the current line time",
             "if !self.pending_bound().is_some_and(|bound| moves_witness(floor.0, bound)) { return Ok(None); }", "let _ = floor;"),
            ("A reported idle time advances the HeadWitness and the current line time",
             "if !plan_step::epoch_matches(current.epoch.0, epoch.epoch.0) { return Err(no_writer()); }", ""),
            ("A reported idle time advances the HeadWitness and the current line time",
             "self.database.seat.witnessed.observe(through, window);\n        Ok(window)", "Ok(window)"),
            ("the committed witness must strictly exceed both the folded witness and system time",
             "floor < lower && lower < i64::MAX - 1", "floor <= lower && lower < i64::MAX - 1"),
            ("the committed witness must strictly exceed both the folded witness and system time",
             "Some(lo) if lo > system => lo,", "Some(lo) => lo,"),
            ("the committed witness must strictly exceed both the folded witness and system time",
             "Some(lo) if floor < lo => Some(lo),", "Some(lo) if floor <= lo => Some(lo),"),
            ("the continuing record takes the outstanding reading at its own position or releases it for the next record",
             "generation.segment(), outstanding, &write.entry,", "generation.segment(), &[], &write.entry,"),
            ("the continuing record takes the outstanding reading at its own position or releases it for the next record",
             "if capture.witnessed().is_empty() { self.seat.witnessed.uncarry(write.at); }", ""),
            ("The ordered reader append checkpoints the Beacon before replying",
             "self.publish_head(epoch).await?;\n        let committed_lo =", "let committed_lo ="),
            ("The ordered reader append checkpoints the Beacon before replying",
             "beacon_step::idle_mark(committed_lo.map(|lo| lo.0), floor.0)", "self.pending_bound()"),
            ("the asked stamps authenticate the nonce with the selected trust and widening floor",
             "stamps.offline_bounds_kept(segment, nonce, verifier, keeper_bounds(floor))",
             "stamps.offline_bounds_kept(segment, nonce, verifier, keeper_bounds(ClockBounds::EXACT))"),
            ("append stamps authenticate the segment under the same trust and floor",
             "stamps.append_lower_bound_kept(segment, verifier, keeper_bounds(floor))",
             "stamps.append_lower_bound_kept(segment, verifier, keeper_bounds(ClockBounds::EXACT))"),
            ("the widening floor passes to Logkeeper field by field and a signed bound comes back through its one conversion",
             "logkeeper_law::ClockBounds { max_behind_us: bounds.max_behind_us, max_ahead_us: bounds.max_ahead_us,",
             "logkeeper_law::ClockBounds { max_behind_us: bounds.max_ahead_us, max_ahead_us: bounds.max_behind_us,"),
            ("the widening floor passes to Logkeeper field by field and a signed bound comes back through its one conversion",
             "rtdb_bounds(bound.clock_bounds())", "ClockBounds::EXACT"),
            ("the signed bounds pass from Logkeeper to RTDB field by field",
             "fn rtdb_bounds(bounds: logkeeper_law::ClockBounds) -> ClockBounds {\n    ClockBounds { max_behind_us: bounds.max_behind_us,",
             "fn rtdb_bounds(bounds: logkeeper_law::ClockBounds) -> ClockBounds {\n    ClockBounds { max_behind_us: bounds.max_ahead_us,"),
            ("the Beacon verifies its fresh segment round and the maximum of the signed minima",
             "!header.log_ref.same_log(&genesis.log_ref)", "false"),
            ("the Beacon verifies its fresh segment round and the maximum of the signed minima",
             " || !idle_bound::is_whole(rounds, at)", ""),
            ("an idle Beacon proves the latest time of its rounds",
             "if low > proven { proven = low; }", "proven = low;"),
            ("a fresh idle round proves keepers have yet to accept the Beacon position",
             "if votes[i].accepted.0 >= at.0 {", "if votes[i].accepted.0 > at.0 {"),
            ("An idle time witness comes from a committed checkpointed Beacon",
             "home_step::time_folded(header.idle_witness()",
             "home_step::time_folded(sample.lower()"),
            ("An idle time witness comes from a committed checkpointed Beacon",
             "shows_time_alone(partial, after.0",
             "shows_time_alone(false, after.0"),
            ("A timed witness has its own time or a checkpointed Beacon and lies outside undone history",
             "at.0, idle_through.map(|end| end.0)",
             "0, idle_through.map(|end| end.0)"),
            ("A timed witness has its own time or a checkpointed Beacon and lies outside undone history",
             "undone: home.meta.undone_restore(version.0).is_some(),", "undone: false,"),
            ("A time witness is sought only within the incarnation of the page",
             "restored: home.meta.incarnation_at(version.0),", "restored: 0,"),
            ("A later grant includes the durable folded HeadWitness",
             "super::clock::grant_predecessor(decision, erased, self.witnessed_lo(), self.last_restore_commit())", "super::clock::grant_predecessor(decision, erased, None, self.last_restore_commit())"),
            ("A later grant includes the durable folded HeadWitness",
             "super::clock::grant_predecessor(decision, erased, self.witnessed_lo(), self.last_restore_commit())", "super::clock::grant_predecessor(decision, erased, self.witnessed_lo(), None)"),
            ("Publication adds the census to every ordered clock",
             "known(self.census_fold().moment_time()),", "None,"),
            ("A grant uses the current decision above the durable control clocks",
             "self.durable.head().meta.grant_predecessor(self.predecessor().predecessor_time(), self.erasures.latest_inherited())", "self.predecessor().predecessor_time()"),
            ("A fork child carries the source HeadWitness",
             "witness: *witness,", "witness: fresh.witness,"),
            ("The checked archive gates idle time before requesting a remote Beacon",
             "if !matches!(observed.log, LogPlace::Writing(_)) {", "if false {"),
            ("The checked archive gates idle time before requesting a remote Beacon",
             "let (_, observed) = self.observe(&Pool::new(pool), database).await?;",
             "let (_, observed) = self.observe(&Pool::new(pool), Uuid::nil()).await?;"),
            ("The checked archive gates idle time before requesting a remote Beacon",
             "idle_advance(archive.applied.0, mark.map(|mark| mark.at.0))", "idle_advance(after.0, mark.map(|mark| mark.at.0))"),
            ("The checked archive gates idle time before requesting a remote Beacon",
             "after.0, archive.applied.0, through.0,", "after.0, after.0, through.0,"),
            ("The Mark transport sends the requested version and preserves in-band errors",
             "MarkRequest { through: through.0 }",
             "MarkRequest { through: 0 }"),
            ("The idle requester uses the authenticated Home route and Mark-only request",
             "dialer.open_idle_owner(&member, database, budget).await", "dialer.open_idle_owner(&member, DatabaseId::from_log_number(1), budget).await"),
            ("The idle requester uses the authenticated Home route and Mark-only request",
             "route.peer_of(database, budget).await", "route.peer_of(database, &DispatchBudget::standard()).await"),
            ("The owner-time call makes at most five attempts and retries only PeerIo",
             "const HOME_ATTEMPTS: usize = 5;", "const HOME_ATTEMPTS: usize = 6;"),
            ("The Mark transport sends the requested version and preserves in-band errors",
             "mark_result(reply.w, reply.time_micros, reply.error)", "mark_result(reply.w, reply.time_micros, None)"),
            ("The idle requester uses the authenticated Home route and Mark-only request",
             "self.transport.mark(stream, through)", "self.transport.mark(stream, Version(0))"),
            ("The owner-time call makes at most five attempts and retries only PeerIo",
             "idle_retry(peer_io, tried, HOME_ATTEMPTS)", "idle_retry(true, tried, HOME_ATTEMPTS)"),
            ("the reply binds a complete position and timestamp or reports the missing field",
             'time.ok_or("missing mark.time_micros")', 'Ok(0)'),
            ("the reply binds a complete position and timestamp or reports the missing field",
             "IdleMark { at: Version(position), time: Timestamp(time) }", "IdleMark { at: Version(position), time: Timestamp(0) }"),
            ("peer permission and protocol errors cannot enter the transport retry path",
             "call_step::CallFault::Forbidden => Anomaly::from_code(FORBIDDEN,", "call_step::CallFault::Forbidden => Anomaly::from_code(HOME_UNREACHABLE,"),
            ("peer permission and protocol errors cannot enter the transport retry path",
             "call_step::CallFault::Unknown => Anomaly::from_code(UNKNOWN_CALL,", "call_step::CallFault::Unknown => Anomaly::from_code(HOME_UNREACHABLE,"),
            ("the idle peer refuses permission denied and both protocol errors without retry",
             "7 => CallFault::Forbidden,", "7 => CallFault::Lost,"),
            ("the idle peer refuses permission denied and both protocol errors without retry",
             "3 | 12 => CallFault::Unknown,", "12 => CallFault::Unknown,"),
            ("The authenticated opening binds the idle-owner ALPN and database identity",
             'const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";', 'const IDLE_OWNER_ALPN: &str = "rtdb-owner/1";'),
            ("The authenticated opening binds the idle-owner ALPN and database identity",
             "OwnerOpen { db_id, owner: None }", "OwnerOpen { db_id, owner: Some(0) }"),
            ("The authenticated opening binds the idle-owner ALPN and database identity",
             "if !member.authenticates(channel.peer(), rtdb_cell_registers::timing::wall_millis(self.wall())) {", "if false {"),
            ("The authenticated opening binds the idle-owner ALPN and database identity",
             "owner: Option<u32>,", "shard: Option<u32>,"),
            ("An unseated same-pool caller must find a held seat after the live member check",
             "super::Opens::OwnerTime { retired: opening.owner.is_some() }",
             "super::Opens::OwnerTime { retired: false }"),
            ("The base peer session refuses non-Mark paths and encodes the seat reply in-band",
             "if !call_step::mark_path(request.uri().path().as_bytes(), IDLE_OWNER_TIME_PATH.as_bytes()) {", "if false {"),
            ("The base peer session refuses non-Mark paths and encodes the seat reply in-band",
             "MarkReply { w, time_micros, error }",
             "MarkReply { w, time_micros, error: None }"),
            ("The node installs the owner-time client and protocol",
             "SealedChangesReader::new(views.clone(), Arc::clone(&settings.log_identities))",
             "SealedChangesReader::new(views.clone(), Arc::new(other_identities))"),
            ("The node installs the owner-time client and protocol",
             "Arc::new(IdleOwnerProtocol::new(Arc::clone(&agent), rtdb_adapter_services::idle_owner::MarkTransport::new(server.node().memory()))),", ""),
            ("The shared listener admits the TLS certificate before expiry-bound negotiated dispatch",
             "let mut channel = admission.admit(stream, Usage::Client)?;",
             "let mut channel = unchecked_channel(stream);"),
            ("The shared listener admits the TLS certificate before expiry-bound negotiated dispatch",
             "() = monotonic.sleep_until(expires) => Err(unauthenticated()),", ""),
            ("The shared listener admits the TLS certificate before expiry-bound negotiated dispatch",
             ".find(|protocol| protocol.alpn() == alpn)", ".next()"),
            ("The listener verifies the presented chain and installs its certificate expiry",
             "let peer = self.identity.peer(chain, now, usage)?;", "let peer = unchecked_certificate(chain);"),
            ("The shared listener writes the typed opening result before returning the admission",
             "rtdb_cell_membership::peer_protocol::write_frame(stream, alpn, &reply).await?;", ""),
            ("The Mark session opens only after the typed admission reply",
             "let session = super::answer_open(&mut channel, self.alpn(), admitted).await?;",
             "let session = admitted?;"),
            ("The idle-owner messages keep the Mark request and reply fields",
             "rtdb.error.v1.Error error = 15;", "rtdb.error.v1.Error error = 16;"),
            ("The idle-owner service exposes PeerPort.Mark",
             '"/rtdb.peer.v1.PeerPort/Mark"', '"/rtdb.peer.v1.PeerPort/IdleOwnerTime"'),
            ("A live owner refreshes its archive only on eligible idle advance",
             "if !partial\n            && self.heads.access.advance_idle_owner_time", "if self.heads.access.advance_idle_owner_time"),
            ("A unary owner refreshes its archive after eligible idle advance",
             "\n            archive = self.heads.access.open_owner_archive(reader, pool, admitted).await.map_err(sealed_error())?;",
             "\n            let _ = &archive;"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        # The required live-reader call must be the only call, on either side of dispatch.
        self.check_forbidden_replacements(shell, "A timer cannot append an idle Beacon while nobody reads",
            "Submission::Park(reply) => {",
            ("Submission::Park(reply) => {\n"
             "                    let _ = database.writes().advance_idle_owner_time(Version(0), Version(u64::MAX)).await;",))
        self.check_forbidden_replacements(shell, "A timer cannot append an idle Beacon while nobody reads",
            "PageUpkeep::Expiry => Box::pin(self.database.sweep_row_expiry_page()).await",
            ("PageUpkeep::Expiry => {\n"
             "                let _ = self.database.writes().advance_idle_owner_time(Version(0), Version(u64::MAX)).await;\n"
             "                Box::pin(self.database.sweep_row_expiry_page()).await\n"
             "            }",))

    def test_restore_chain_and_floor_require_the_observed_boundary(self):
        for original, mutant in (
            ("packet.database().uuid().as_u128(), self.database.as_u128()", "self.database.as_u128(), self.database.as_u128()"),
            ("packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)", "Ok(())"),
            ("step::search_end(range.last.0, through.0)", "range.last.0"),
            ("self.cut_in(range, &key, middle).await?", "self.cut_in(range, &key, middle).await.ok().flatten()"),
            ("packet.frame(middle).ok_or_else(malformed)?.cut.version() < version", "middle.0 < version.0"),
            ("step::home_candidate(made.0, version.0, at.0, range.first.0)", "step::home_candidate(made.0, made.0, at.0, range.first.0)"),
            ("if exact { found = Some((at, packet)); }", "found = Some((at, packet));"),
            ("if !look_earlier { break; }", "break;"),
        ):
            self.check_rejected_replacements(
                "floor-evidence", "verified floor search binds the archive to the same database and signed version",
                original, (mutant,),
            )

    def test_raised_floor_uses_the_standing_version_and_the_committed_raise_as_its_limit(self):
        for shell, law, original, mutant in (
            ("restore-scales", "Heads resolves its positive floor by version",
             "home(Version(floor.position), Lsn(raise))", "home(Version(raise), Lsn(floor.position))"),
            ("restore-scales", "Heads resolves its positive floor by version",
             "Lsn(raise)).await?.ok_or_else(floor_unavailable).map(Some)", "Lsn(raise)).await"),
            ("restorable-floor", "Heads verifies the positive floor against its observed head",
             "history.archive(log, observed.db).home", "history.archive(log, other).home"),
            ("restorable-floor", "Heads verifies the positive floor against its observed head",
             "floor: recorded_floor(observed), at, packet", "floor: recorded_floor(observed), at: packet.last(), packet"),
            ("restorable-floor", "Heads verifies the floor from that same observation",
             "restorable_floor(&log, &observed, birth.as_ref(), history)", "restorable_floor(&log, &observed, None, history)"),
            ("restorable-floor", "Heads verifies the floor from that same observation",
             "ConfirmedKind::Awake { restorable_floor }", "ConfirmedKind::Awake { restorable_floor: FloorEvidence::Genesis(None) }"),
            ("restorable-floor", "Heads verifies the floor from that same observation",
             "kept_seal(records, cell, log, observed, *through).await?, restorable_floor,", "None, restorable_floor,"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_an_imported_root_opens_only_at_its_own_aligned_birth(self):
        for law, original, mutants in (
            ("an imported root is opened only from an aligned birth at the frame's own position",
             ("require_aligned(header)?;\n"
              "        Ok(header.birth())"),
             ("Ok(header.birth())",)),
            ("an imported root is opened only from an aligned birth at the frame's own position",
             "Ok(birth.open_import(frame.at().0, frame.opening().header.coordinates()?.place()))",
             ("Ok(birth.open_import(1, frame.opening().header.coordinates()?.place()))", "Ok(birth.open_import(frame.at().0, crate::frame_header::FrameCoordinates::default().place()))",)),
            ("an imported root is opened only from an aligned birth at the frame's own position",
             "self.birth(frame)?.and_then(rtdb_history::lineage::Birth::forked)",
             ("frame.opening().header.birth().and_then(rtdb_history::lineage::Birth::forked)",)),
            ("a birth that names an import cut is refused unless the interpreter opens it",
             "step::import_opened(birth.import_cut().is_some(), || facts.imported(opening).map(|root| root.is_some()))",
             ("step::import_opened(false, || facts.imported(opening).map(|root| root.is_some()))", "Ok(true)",)),
            ("an authenticated fork birth keeps a missing fork apart from a misplaced one",
             "Birth::forked).ok_or(ForkRefused::Birth(Invalid::Malformed))?;",
             ("Birth::forked).ok_or(ForkRefused::Birth(Invalid::Seal))?;",)),
            ("an authenticated fork birth keeps a missing fork apart from a misplaced one",
             "    begins_segment(genesis, seal, rtdb_history::lineage::Birth::Forked(birth)).map_err(ForkRefused::Birth)?;\n", ("",)),
            ("an authenticated fork birth keeps a missing fork apart from a misplaced one",
             "ForkRefused::Birth(invalid) => invalid.anomaly(),", ("ForkRefused::Birth(_) => Invalid::Seal.anomaly(),",)),
            ("a shown fork birth is judged on its own authenticated frame",
             "opened.sealed.forked_birth(&AlignedFacts)?", ("opened.sealed.birth(&AlignedFacts)?.forked().ok_or_else(malformed)?",)),
        ):
            self.check_rejected_replacements("frame-facts", law, original, mutants)

    def test_the_section_audit_reads_the_subjects_of_its_source_cut(self):
        for law, original, mutants in (
            ("the data and section audits cache content under the authenticated source cut",
             "content.index_sections(self.storage.store().as_ref(), table, descriptor, source, &subjects).await?",
             ("content.index_sections(self.storage.store().as_ref(), table, descriptor, source, &erased.subjects).await?",)),
        ):
            self.check_rejected_replacements("segment-unit-filter", law, original, mutants)

    def test_a_collected_object_is_told_by_the_provider(self):
        for law, original, mutants in (
            ("a punctured page is told from a collected object by the provider, never by a copy on this node",
             "match self.store.head_fresh(object).await {",
             ("match self.store.head(object).await {",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, mutants)

    def test_a_patched_leaf_is_reused_by_a_later_edit(self):
        for law, original, mutants in (
            ("the patch writes only the resolved leaf and reuses an existing edit to that leaf",
             "leaves.insert(leaf.clone(), (source, values, digest, target));",
             ("",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, mutants)

    def test_every_rewrite_planner_skips_tainted_and_taken_files(self):
        for law, original, mutants in (
            ("a tainted file is rewritten for its closed units only under the erase witness (K11)",
             "files_in_turn(tries, turn, RECEIPT_RECLAMATION_REWRITES_PER_PLAN, taken, witness.is_some(), expired)",
             ("files_in_turn(tries, turn, RECEIPT_RECLAMATION_REWRITES_PER_PLAN, taken, true, expired)",)),
            ("a tainted file is rewritten for its closed units only under the erase witness (K11)",
             "files_in_turn(tries, turn, COLD_GRADUATION_REWRITES_PER_PLAN, taken, witness.is_some(), aged)",
             ("files_in_turn(tries, turn, COLD_GRADUATION_REWRITES_PER_PLAN, taken, true, aged)",)),
            ("a file in a compaction job inherits that job's removal deadline instead of a rewrite of its own (K11)",
             ("let taken = taken(&planned, &idle);\n"
              "                planned.extend(plan_receipt_reclamation_jobs("),
             (("let taken = BTreeSet::new();\n"
               "                planned.extend(plan_receipt_reclamation_jobs("),)),
            ("a file in a compaction job inherits that job's removal deadline instead of a rewrite of its own (K11)",
             ("let taken = taken(planned, &idle);\n"
              "            planned.extend(plan_cold_graduation_jobs("),
             (("let taken = BTreeSet::new();\n"
               "            planned.extend(plan_cold_graduation_jobs("),)),
        ):
            self.check_rejected_replacements("erasure-removal", law, original, mutants)

    def test_every_projected_reader_loads_the_unit_columns_its_mask_needs(self):
        for law, original, mutants in (
            ("projected histories read needed unit attachments and return the requested projection",
             ("let source_columns = with_units.as_deref().or(put_columns);\n"
              "\n"
              "        let cold_tries"),
             (("let source_columns = put_columns;\n"
               "\n"
               "        let cold_tries"),)),
            ("projected histories read needed unit attachments and return the requested projection",
             "[named, extra.as_slice()].concat()", ("named.to_vec()",)),
            ("projected histories read needed unit attachments and return the requested projection",
             ("iids,\n"
              "            source_columns,\n"
              "            &mut decoded,"),
             (("iids,\n"
               "            put_columns,\n"
               "            &mut decoded,"),)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, mutants)

    def test_history_window_policy(self):
        for law, original, mutant in (
            ("the installed root replays through the served position and propagates refusal",
             "receipt_retention, self.through, None).await", "receipt_retention, Lsn(0), None).await"),
            ("the installed root replays through the served position and propagates refusal",
             ".map_err(super::ReplayError::into_anomaly)?", ".unwrap_or_default()"),
            ("the comparison checks both heads and every table in either snapshot",
             "self.head.snapshot().tables().union(&other.head.snapshot().tables())", "self.head.snapshot().tables().iter()"),
            ("the comparison checks both heads and every table in either snapshot",
             "row_difference(table, &own, &replay)", "row_difference(table, &own, &own)"),
            ("the two compared heads supply their own positions and erase sets",
             "erases(&self.head) == erases(&other.head)", "true"),
            ("replay compares the union of section families before expanding changed holds",
             "chain(other.sections())", "chain(own.sections())"),
            ("replay compares the union of section families before expanding changed holds",
             "family == Retention::NAME", "family == HeadCut::NAME"),
            ("window comparison takes one duration from each head",
             "self.window_micros, replayed.window_micros", "self.window_micros, self.window_micros"),
            ("hold differences include keys unique to either map",
             "own.keys().chain(other.keys())", "own.keys()"),
            ('a requested history window is refused exactly where the verified bounds refuse it',
             "if !history_window::window_admitted(", "if history_window::window_admitted("),
            ('a fork takes no window that the policy did not check',
             "self.check(window)?;\n        }\n        Ok(asked)", "}\n        Ok(asked)"),
            ('a new database takes a checked window or the default',
             "None => Ok(self.default_window),", "None => Ok(self.max_window),"),
            ('a new database takes a checked window or the default',
             "self.check(window)?;\n                Ok(window)", "Ok(window)"),
            ('a new database keeps the resolved window',
             "self.policy.resolve(*history_window)?", "history_window.unwrap_or_default()"),
            ('an edited history window is checked before its act',
             "self.policy.check(*window)?;\n", ""),
        ):
            self.check_rejected_replacements("history-window-policy", law, original, (mutant,))
