"""Mutation controls for the reclamation shells (spec/reclamation.allium, spec/compaction.allium): erasure, reclaim and maintenance."""

from shell_tests.base import ShellCase


class ReclamationShellTests(ShellCase):
    def test_loss_waits_keep_the_kernel_refusal_and_any_storage_anomaly(self):
        law = "a loss refusal preserves storage anomalies and keeps distinct waits for successor roots and certified coverage"
        for original, mutant in (
            ("Self::Anomaly(error) => error,", "Self::Anomaly(_) => await_anomaly(lost, AwaitReason::UncertifiedCoverage),"),
            ("crate::errors::SUCCESSOR_UNROOTED,", "crate::errors::DISPOSAL_AWAIT,"),
            ("crate::errors::UNCERTIFIED_COVERAGE,", "crate::errors::SUCCESSOR_UNROOTED,"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (mutant,))

    def test_an_ended_log_is_retired_after_its_successor_and_its_recorded_end(self):
        law = "an ended log is retired only once its successor no longer reads it and its end is recorded"
        for original, mutant in (
            ("self.require_independent_child(child).await?;", "let _ = child;"),
            ("let row = self.edit_log_retirement(database, |row| row.end_at(end)).await?;", "let row = self.edit_log_retirement(database, |row| row.end_at(end)).await.unwrap_or_default();"),
            ("log.admin().retire_log(DatabaseId::from(database)).await.map_err(MutationError::anomaly)?;",
             "log.admin().retire_log(DatabaseId::from(database)).await.ok();"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (mutant,))

    def test_a_failed_birth_probe_never_caches_a_miss(self):
        law = "birth sharing remembers only a successful reading of the requested root and object set"
        for original, mutant in (
            ("edges.shares(root, wanted).await?", "edges.shares(root, wanted).await.unwrap_or(false)"),
            ("cache.insert(root, shared);", "cache.insert(root, false);"),
            ("return Ok(shared);", "return Ok(false);"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (mutant,))

    def test_retained_job_roots_keep_home_coordinates(self):
        self.check_rejected_replacements(
            "owner-catalog-maintenance", "a job root rejects the retired owner field and every unknown field",
            "#[serde(deny_unknown_fields)]\npub struct JobRoot {",
            ("pub struct JobRoot {", "#[serde(deny_unknown_fields)]\npub struct JobRoot {\n    pub owner: Option<u32>,"),
        )

    def test_index_stage_time_excludes_process_time_and_raw_deadlines(self):
        shell = "ordered-stage-time"
        self.check_forbidden_replacements(
            shell, "stage planning reads process time",
            "self.derived_kinds.sections().maintained(head, storage, table).await",
            ("let now = self.stage_clock.0.now();\n        self.derived_kinds.sections().maintained(head, storage, table).await",),
        )
        self.check_forbidden_replacements(
            shell, "raw index stage deadline comparison",
            "defined.staged.first()",
            ("defined.staged.first().filter(|stage| stage.expires_at_micros > cut.system_time.0)",
             "defined.staged.first().filter(|stage| cut.system_time.0 < stage.expires_at_micros)"),
        )
        self.check_forbidden_replacements(
            shell, "stage derivation reads census time",
            "let lower = head.witnessed_lo().unwrap_or(Timestamp::MIN);",
            ("let lower = head.census_fold().moment_time();",),
        )
        self.check_forbidden_replacements(
            shell, "index expiry invitations read census time",
            "if let Some(stage) = staged.first() {",
            ("if let Some(stage) = staged.first().filter(|stage| stage.is_live_at(tx.census_moment())) {",),
        )
        self.check_rejected_replacements(
            shell, "the next R127 instant uses the folded lower bound and the ordered head successor",
            "assign(None, Some(predecessor.0), TimeReq::Observed(lower.0)).map(Timestamp).map_err(time_refusal)",
            ("Ok(lower)", "Ok(predecessor.max(lower))"),
        )

    def test_retirement_requires_detachment_from_current_stages_and_retained_definitions(self):
        for original, mutant in (
            ("protected.extend(staged_projections(&current.def, stage).map(|p| p.identity()));",
             "let _ = stage;"),
            ("protected.extend(section_keys(&defined.def, 0).map(|(.., key)| key.identity));", ""),
            ("candidates.difference(&protected).copied().collect()", "candidates"),
        ):
            self.check_rejected_replacements(
                "ordered-stage-time", "retirement excludes current stages and every retained active definition",
                original, (mutant,),
            )

    def test_live_summary_keeps_the_two_clocks_separate(self):
        for law, original, mutant in (
            ("the live clocks take distinct coordinates from the same fold",
             "live_step::clocks(self.0.time().0, self.0.moment_time().0)", "live_step::clocks(self.0.time().0, self.0.time().0)"),
            ("each accessor selects its own clock",
             "Timestamp(live_step::moment_time(self.clocks()))", "Timestamp(live_step::time(self.clocks()))"),
            ("genesis starts with no totals at both origins",
             "time: Timestamp(time), moment_time: Timestamp(moment_time)", "time: Timestamp(0), moment_time: Timestamp(moment_time)"),
            ("the live summary stores both clocks and the encoded aggregate",
             "self.time().0, self.moment_time().0", "self.time().0, self.time().0"),
            ("the live summary restores only the three fields the reader returned",
             "snapshot.time, snapshot.moment_time", "snapshot.moment_time, snapshot.time"),
            ("the live summary restores only the three fields the reader returned",
             "moment_time: Timestamp(moment)", "moment_time: Timestamp(time)"),
            ("live equality compares the summaries before rows are installed",
             "self.0.summary() == other.0.summary()", "self.time() == other.time()"),
        ):
            self.check_rejected_replacements("adopted-census", law, original, (mutant,))

    def test_inherited_census_requires_the_exact_predecessor_and_issuer_bounds(self):
        for law, original, mutant in (
            ("a redacted operation deletes the version and only an erase removes its history",
             "StoredOperation::Redacted => Self::Delete,", "StoredOperation::Redacted => Self::Erase,"),
            ("the ordered suffix is between the represented prefix and the exact committed endpoint",
             "if mark.erase < Some(through)", "if false"),
            ("the ordered suffix is between the represented prefix and the exact committed endpoint",
             "if retirement::through(retired) > after", "if retirement::through(retired) > Some(through)"),
            ("the opened suffix starts after the head reflection or shared ancestor prefix",
             "self.meta.applied_erase_mask(database).max(self.meta.shared_ancestor_through(database))",
             "self.meta.shared_ancestor_through(database)"),
            ("replay compares a derived root after opening the snapshot pages",
             "BoundedCatalog::check_census_digest(&derived, digest)?;", ""),
            ("one prepared census is bound to the exact predecessor and entry before application",
             "prepared.predecessor != self.head || prepared.sections != entry.sections",
             "prepared.predecessor != self.head"),
            ("the Restore marker must cover the predecessor moment",
             "if Timestamp(marker_commit_micros) < head.meta.census_fold().moment_time()",
             "if Timestamp(marker_commit_micros) <= head.meta.census_fold().moment_time()"),
        ):
            self.check_rejected_replacements("adopted-census", law, original, (mutant,))

    def test_segment_unit_filters_cannot_omit_rows_or_claim_unproved_absence(self):
        shell = "segment-unit-filter"
        for law, original, mutant in (
            ("every flushed data page supplies its attached units",
             "units.observe_page(page, memory)?;", ""),
            ("a flushed descriptor carries the segment unit filter",
             "unit_filter: Some(evidence.filter),", "unit_filter: None,"),
            ("each compaction output collects units from its final data pages",
             "self.units.observe_page(batch, self.memory)?;", ""),
            ("a compaction descriptor carries its own output's filter",
             "unit_filter: Some(unit_filter),", "unit_filter: None,"),
            ("the segment probe answers directly or decodes the supplied filter",
             "Probe::Answer(hit) => return Ok(hit),", "Probe::Answer(hit) => return Ok(!hit),"),
            ("the filter hashes every binary attachment in each written put",
             "attached(first, KeyId::of).ok_or_else(unlisted_units)", "Ok(attached(first, KeyId::of).unwrap_or_default())"),
            ("a candidate is retained when any probed digest is positive",
             "std::iter::once(first).chain(units).any(|unit| {",
             "std::iter::once(first).chain(units).all(|unit| {"),
            ("only attachment searches can exclude a file by its unit filter",
             "if closed_units.is_empty() || !searched_by_attachment(table) {",
             "if closed_units.is_empty() {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_forbidden_replacements(shell, "exact data page lookup cannot use a unit filter",
            "let found = content.locate(erased).await?;", (
                "if !file.may_contain_units(segments.closed_units.iter().copied().map(KeyId))? { return Ok(Some(BTreeSet::new())); }\n"
                "        let found = content.locate(erased).await?;",
            ))

    def test_a_filter_finds_what_was_added_and_a_capped_unit_file_does_not_wait(self):
        for law, original, mutant in (
            ("a filter adds and seeks a value at the same places",
             "self.contains_positions(&hashes(hash1, hash2))", "self.contains_positions(&hashes(hash2, hash1))"),
            ("after a restore the files of unit index entries are rid of their caps before compaction",
             "self.index.lineage.undid_versions(), rtdb_domain::typed_tables::is_units(table)",
             "false, rtdb_domain::typed_tables::is_units(table)"),
            ("the planner and the writer order a cap rewrite by one answer",
             "if meta.uncaps_first(table) { CapRewrite::First }", "if meta.declares_accelerators(table) { CapRewrite::First }"),
        ):
            self.check_rejected_replacements("segment-unit-filter", law, original, (mutant,))

    def test_segment_purge_matches_are_shared_by_view_and_keep_section_evidence(self):
        shell = "segment-unit-filter"
        for law, original, mutants in (
            ("routed lookup inspects the exact matches through the selected metadata",
             "self.pages(subjects, true).await", ("self.pages(subjects, false).await",)),
            ("retained forks reuse exact matches only for the same table and physical data view",
             "let identity = (self.source, table.clone(), key);",
             ("let identity = table.clone();", "let identity = (self.source, table.clone(), trie.base_key());", "let identity = (table.clone(), key);")),
            ("retained forks reuse exact matches only for the same table and physical data view",
             "return Ok(Some(pages));", ("return Ok(Some(BTreeSet::new()));",)),
            ("one exact data view search is shared by the attempt's retained roots",
             "let index = pages.at(catalog, source);",
             ("let index = SegmentPages::new(&self.storage, erased.closed_units).at(catalog, source);",)),
            ("a clean data view does not skip independent section evidence",
             "&& content.index_sections(self.storage.store().as_ref(), table, descriptor, source, file_subjects).await? == Read::Clean",
             ("",)),
            ("a clean data view does not skip independent section evidence",
             "&& !retracted.named_beside(self.storage.store().as_ref(), descriptor, source).await?", ("",)),
            ("a clean data view does not skip independent section evidence",
             "if let Some(previous) = seen_metadata.get(metadata) {",
             ("if let Some(previous) = seen_metadata.get(&view) {",)),
            ("the rewrite uses the retained file source before locating and patching exact matches",
             "let subjects = source.subjects(erased.subjects);", ("let subjects = erased.subjects.clone();",)),
            ("the rewrite uses the retained file source before locating and patching exact matches",
             "sources.bind(file.source_catalog)?", ("sources.bind(catalog.database_id())?",)),
            ("the catalog source line selects the authenticated common prefix",
             "self.through.get(&line)", ("self.through.values().next()",)),
            ("an exact physical source only matches within the common version prefix",
             "marks.retain(|mark| mask_step::source_prefix_covers(mark.version, through));",
             ("marks.retain(|_| true);", "marks.retain(|mark| mark.version < through);",
              "marks.retain(|mark| mask_step::source_prefix_covers(through, mark.version));")),
            ("an exact physical source only matches within the common version prefix",
             ".all(|mark| mask_step::source_prefix_covers(mark.version, through))",
             (".any(|mark| mask_step::source_prefix_covers(mark.version, through))",)),
            ("the data and section audits cache content under the authenticated source cut",
             "let name = source.audit_name(table, &key);",
             ("let name = audited_name(table, &key);",)),
            ("the data and section audits cache content under the authenticated source cut",
             'let name = format!("section:{}", source.audit_name(table, &key));',
             ('let name = format!("section:{}", audited_name(table, &key));',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_purge_audit_checks_the_original_and_followed_file_sources(self):
        law = "the raw scan skips shared objects and the subtree scan checks each overlaid view"
        self.check_rejected_replacements(
            "page-successors", law,
            ("if scope.may_puncture(&key) {\n"
             "            let source = sources.bind(file.source_catalog)?;"),
            (("{\n"
              "            let source = sources.bind(file.source_catalog)?;"), ("if scope.may_puncture(&key) {\n"
              "            let source = sources.bind(catalog.database_id())?;"),),
        )
        self.check_rejected_replacements(
            "page-successors", law,
            "let descriptor = &file.descriptor;\n            let source = sources.bind(file.source_catalog)?;",
            ("let descriptor = &file.descriptor;\n            let source = sources.bind(catalog.database_id())?;",),
        )

    def test_unrooted_uploads_take_no_credit_for_a_failed_read_or_a_live_lease(self):
        wait = "only an ended uncovered writer upload waits for a root"
        unread = "unread root evidence never establishes upload coverage"
        evidence = "root coverage accumulates only evidence read for the published root and its log"
        revisit = "the keeper lower bound selects the earliest pending or reported upload check"
        for law, original, mutant in (
            (wait, "epoch.0, self.registered_epoch, lapsed(expires, lower)", "epoch.0, self.registered_epoch, true"),
            (wait, "(!self.reaches(claim)).then_some(expires)", "Some(expires)"),
            (unread, "        None\n    })\n}", '        panic!("no reading")\n    })\n}'),
            (evidence, "roots.published.last()", "roots.published.first()"),
            (evidence, 'read_cover(db, "version", self.version_at(db, at).await)', "Some(u64::MAX)"),
            (evidence, 'read_cover(db, "tenure", tenures_ended(self.time.as_ref(), db, cover.registered_epoch).await)', "None"),
            (evidence, "tenures_ended(self.time.as_ref(), db, cover.registered_epoch)", "tenures_ended(self.time.as_ref(), db, u64::MAX)"),
            (evidence, "(Some(fence), Some(ended))", "(Some(fence), None)"),
            (evidence, 'read_cover(db, "time", self.witnessed_through(db, at, digest).await)', "Some(u64::MAX)"),
            (revisit, "cover.waits(claim, Some(lower))).min()", "cover.waits(claim, Some(lower))).max()"),
            (revisit, "let told = lapsed(due, Some(lower));", "let told = true;"),
            (revisit, "unrooted_step::earliest(again,", "unrooted_step::earliest(None,"),
            (revisit, "unrooted_step::next_look(told, due.0, later)", "later"),
            (revisit, "again.map(Timestamp)", "None"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (mutant,))

    def test_only_a_matching_incident_can_excuse_missing_disposal_coverage(self):
        ending = "only a dropped ending names a position for an unread incident"
        lookup = "retirement is consulted only on an absent tombstone and read failures propagate"
        admission = "unknown stored coverage requires a durable incident matching the admitted drop"
        for law, original, mutant in (
            (ending, "DisposalEnd::DeclaredLoss => step::Ending::Other", "DisposalEnd::DeclaredLoss => step::Ending::Drop(0)"),
            (lookup, "records.tombstones(database).await?.first()", "records.tombstones(database).await.unwrap_or_default().first()"),
            (lookup, "step::after_tombstone(first)", "step::after_tombstone(None)"),
            (lookup, "records.final_retirement(database).await?", "records.final_retirement(database).await.unwrap_or(None)"),
            (admission, "admitted_end(&records, database).await?", "Some(0)"),
            (admission, "StoredGenerations::read(store, domain, database, log, rooted).await?",
             "StoredGenerations::read(store, domain, database, log, None).await?"),
            (admission, "unread::of(store, database).await?.map(|incident| incident.end)", "Some(end)"),
            (admission, "step::incident_matches(end, incident)", "incident.is_some()"),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, original, (mutant,))

    def test_only_the_destroyed_loss_predecessor_can_stand_in_for_settled_disposal(self):
        self.check_rejected_replacements(
            "shared-reach", "only a declared loss birth names a lost predecessor",
            "parent.birth == rtdb_lineage::Birth::DeclaredLoss", ("true",),
        )
        law = "the word includes each open line and the settlement of each named relative"
        for original, mutant in (
            ("self.lost_predecessor(issuer).await?", "None"),
            ("ledger.disposal_settled(database).await?.is_some()", "true"),
            ("lost_predecessor == Some(database)", "lost_predecessor.is_some()"),
            ("self.predecessor_destroyed(database).await?", "true"),
            ("word::include_relative(destroyed, relative_gone)", "relative_gone"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))
        law = "a lost predecessor requires a recorded cut, no remaining row data and an expired log lease"
        for original, mutant in (
            ("ledger.lost_cut(database).await?.is_none()", "false"),
            ("for key in final_record.retired_keys() {", "for key in final_record.retired_keys().take(0) {"),
            ("Err(rtdb_unit_contract::error::Error::MissingObject(_))", "Err(_)"),
            ("if !collection_w50_step::retired_row_gone(missing, settled) {", "if !missing {"),
            ("if !collection_w50_step::retired_row_gone(missing, settled) {", "if !settled {"),
            ("for key in &inv.objects_and_claims {", "for key in inv.objects_and_claims.iter().take(0) {"),
            ("if !holds_rows(&key)? {", "if true {"),
            ("if holds_rows(key)? {", "if false {"),
            ("if !self.predecessor_rows_gone(&final_record).await? {", "if false {"),
            ("self.lost_log_settled(database).await? else { return Ok(false) };", "self.lost_log_settled(database).await? else { return Ok(true) };"),
            ("self.lost_log_settled(database).await? else { return Ok(false) };\n        Ok(leased_until.judge(self.time.observe().await?) == Verdict::Past)",
             "self.lost_log_settled(database).await? else { return Ok(false) };\n        Ok(true)"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_no_claim_is_admitted_beside_a_closed_disposal(self):
        ask = "        ending::require_open(store, self.database, self.claimant.kind()).await?;\n"
        put = "        store.put(&claim_key, Bytes::from_static(&[1])).await?;\n"
        close = "        records.close_claims(db_id, ending).await?;\n"
        for law, original, mutant in (
            ("durable claim precedes admission and ticket release", ask, ""),
            ("durable claim precedes admission and ticket release", put + ask, ask + put),
            ("each claimant is of its own kind of writer",
             "Self::EraseJob { .. } => WriterKind::EraseJob,", "Self::EraseJob { .. } => WriterKind::Rewrite,"),
            ("a writer asks the provider for the mark that the disposal wrote, and an unread mark refuses",
             "found(store.read_object(&mark.record().of(database)?.into_key(), ObjectRead::Fresh)",
             "found(store.read_object(&mark.record().of(database)?.into_key(), ObjectRead::Whole)"),
            ("a writer asks the provider for the mark that the disposal wrote, and an unread mark refuses",
             "ObjectRead::Fresh).await)?.is_some())", "ObjectRead::Fresh).await).is_ok_and(|mark| mark.is_some()))"),
            # A name is announced and the mark is never asked for.
            ("an admitted name whose admission announces a write asks for the mark",
             "Announcement::Name(kind) => require_open(store, owner(object)?, kind).await,", "Announcement::Name(_) => Ok(()),"),
            ("only the provider's word that it has no such object reads as none",
             "unless(read, |error| matches!(error, Error::MissingObject(_)))", "unless(read, |_| true)"),
            ("only a copy that its bucket gave up for good counts as withdrawn",
             "{ matches!(error, Error::ErasedUnderView) }", "{ matches!(error, Error::ErasedUnderView | Error::ReadQueueFull) }"),
            ("only another content under the name reads as occupied",
             "unless(written, |error| matches!(error, Error::ConflictingObject(_)))", "unless(written, |_| true)"),
            ("only another content under the name reads as occupied",
             "None => UnitCreate::Occupied(unit.layout),",
             "None => { self.keep_sealed(key, &unit.body); UnitCreate::Occupied(unit.layout) },"),
            ("each mark has a record of its own", "Self::Erases => CollectionKind::ErasesClosed,", "Self::Erases => CollectionKind::ClaimsClosed,"),
            ("each act of a send is the one that its plan asked for",
             "Ask::Admit => require_open_name_owner(self, object).await.map(|()| Told::Done),", "Ask::Admit => Ok(Told::Done),"),
            ("each act of a send is the one that its plan asked for",
             "Told::NotStored { unknown: error.is_unknown_write(), error }", "Told::NotStored { unknown: false, error }"),
            ("each act of a send is the one that its plan asked for",
             "Ask::Announce => self.change_admission(object, Change::Send)", "Ask::Announce => self.change_admission(object, Change::Admit)"),
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "end_run::begin(ledger_kept)", "end_run::begin(false)"),
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "end_run::begin(ledger_kept)", "end_run::begin(linked)"),
            ("a pass over the relatives of an ended issuer leaves out the issuer alone",
             "filter(|database| !issuer_ended || *database != issuer)", "filter(|database| !issuer_ended)"),
            ("a pass over the relatives of an ended issuer leaves out the issuer alone",
             "if issuer_ended { earlier.remove(issuer.as_bytes()); }", "if issuer_ended { earlier.clear(); }"),
            ("each act that ends the erases of a database is the one that its plan names",
             "                ending::close(store, db_id, EndMark::Erases).await?;\n                Told::Marked\n", "                Told::Marked\n"),
            ("each act that ends the erases of a database is the one that its plan names",
             "Told::Closed(\n                crate::progress::EraseProgressRecords::new(store, self.storage.domain_name()).close_issuer_swaps(db_id).await?,\n            )", "Told::Closed(true)"),
            ("an attempt sends no swap before its intent stands and the erases of its issuer are found open",
             "self.erase_ended(store).await.map(Told::Ended)", "Ok(Told::Ended(false))"),
            ("an intent counts as announced once its record and the names of it are stored",
             "&intent).await?;\n        self.marks.publish().await?;\n", "&intent).await?;\n"),
            ("a disposal lists the intents of every erase before it closes one, and one that it cannot read is not closed",
             "closed = closing_step::with(closed, done);", "if done.is_ok() { closed = closing_step::with(closed, done); }"),
            ("a disposal lists the intents of every erase before it closes one, and one that it cannot read is not closed",
             "self.evidence(issuer, position).await?.close_swaps(self.store, u64::MAX).await", "self.evidence(issuer, position).await?.close_swaps(self.store, 0).await"),
            # An attempt that began before its erase was retired can still put a patch into a file of a relative.
            ("an attempt sends no swap before its intent stands and the erases of its issuer are found open",
             "\n            || rtdb_erase_ledger::retirement::is_retired(store, self.domain, self.issuer, self.position).await?)", ")"),
            ("each act that ends the erases of a database is the one that its plan names",
             "Told::Read(self.unread_patches(family, db_id, stored).await?.read)", "Told::Read(false)"),
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "self.sweep_inventory(family, db_id, inventory, outstanding, linked, !marked).await", "self.sweep_inventory(family, db_id, inventory, outstanding, linked, false).await"),
            ("an attempt sends no swap before its intent stands and the erases of its issuer are found open",
             "self.record(send_until, rings.clone()).await.map(|()| Told::Announced)", "Ok(Told::Announced)"),
            ("an attempt sends no swap before its intent stands and the erases of its issuer are found open",
             "        let Ok(end) = drive(send_run::begin(), port).await;\n        end.map_err(", "        let _ = drive(send_run::begin(), port).await;\n        Ok(()).map_err("),
            # A fork beside a declared loss is not linked, and a new fork of it still writes into the ledger.
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "        let mut ledger_kept = linked || {\n            let stored = disposal_evidence::patches(store, self.storage.domain_name(), db_id).await?;\n            self.unread_patches(family, db_id, stored).await?.read\n        };\n",
             "        let mut ledger_kept = linked;\n"),
            # The records that a receipt is made from go while an erase has no last word.
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "        ledger_kept |= self.erases_wait(db_id, ledger_kept).await?;\n", ""),
            ("the erases of a disposed database end once nothing is linked to it and nobody reads a patch of it, and before the sweep lists anything",
             "self.erases_wait(db_id, ledger_kept)", "self.erases_wait(db_id, false)"),
            ("an erase of an ended issuer is judged only after a receipt that could be published was",
             "Ok(if records.publish_settled(&committed).await? { None } else { Some(committed) })", "Ok(Some(committed))"),
            ("the wait for a decision about a loss counts as a hold, and so does an ending that is not recorded",
             "            None => true,\n        };\n        let gone", "            None => false,\n        };\n        let gone"),
            ("the wait for a decision about a loss counts as a hold, and so does an ending that is not recorded",
             "CollectionRecords::new(store).awaits_lost_cut(&ended).await?", "false"),
            ("only a lost lineage bypasses the review of outstanding erases",
             "self.remains(issuer).await?", "(false, true)"),
            ("only a lost lineage bypasses the review of outstanding erases",
             "step::unless_absent(founder, lost)?", "step::unless_absent(founder, true)?"),
            ("only a lost lineage bypasses the review of outstanding erases",
             "if owing.is_empty() { return Ok(waits(&words)); }", "if owing.is_empty() { return Ok(false); }"),
            ("only a lost lineage bypasses the review of outstanding erases",
             "Err(error) => words.push(self.set_aside(issuer, position, error)?),", "Err(_) => continue,"),
            ("the word includes each open line and the settlement of each named relative",
             "step::joined(open, step::Open {", "step::joined(step::nothing_open(), step::Open {"),
            ("the word includes each open line and the settlement of each named relative",
             "let others = relatives(&missing, issuer);", "let others = BTreeSet::new();"),
            ("the word includes each open line and the settlement of each named relative",
             "Remains { held, destroyed, read }", "Remains { held, destroyed: true, read }"),
            ("the word includes each open line and the settlement of each named relative",
             "open_elsewhere: open.elsewhere,", "open_elsewhere: false,"),
            ("a settled lost log pairs the end that was given up with its retired key deadline",
             "self.read_loss(database).await?", "self.read_loss(database).await.ok().flatten()"),
            ("a settled lost log pairs the end that was given up with its retired key deadline",
             "self.lost_retirement_pending(lost).await?;", ""),
            ("a settled lost log pairs the end that was given up with its retired key deadline",
             "row.unreadable_from(end)", "row.unreadable_from(rtdb_storage_encoding::coord::Lsn(0))"),
            ("a settled lost log pairs the end that was given up with its retired key deadline",
             "step::settled_end(end.0, row.unreadable_from(end))", "step::settled_end(0, row.unreadable_from(end))"),
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "        if !word::may_judge(held, gone) { return Ok(Word::Wait); }\n", ""),
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "word::may_judge(held, gone)", "word::may_judge(false, gone)"),
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "Self::recorded_word(records.record_unproven(committed, missing, judged).await?)", "Word::Unproven"),
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "            Some(GaveUp::OwedSince) => Word::Wait,\n", "            Some(GaveUp::OwedSince) => Word::Unproven,\n"),
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "        let judged = records.debts(committed).await?;\n        let missing = records.missing_lines(committed).await?;\n",
             "        let missing = records.missing_lines(committed).await?;\n        let judged = records.debts(committed).await?;\n"),
            # A lost region keeps its copies until its storage is stated destroyed.
            ("nothing is concluded before the content is gone, and the record names what was missing then",
             "let mut destroyed = word::issuer_destroyed(gone, missing.iter().any(|line| matches!(line, MissingLine::LostRegion { .. })));", "let mut destroyed = gone;"),
            ("content is gone once no object is stored and the last lease on a key of the log is past",
             "DisposalEnd::DeclaredLoss => self.lost_log_settled(issuer).await?.map(|(_, deadline)| deadline),",
             "DisposalEnd::DeclaredLoss => return Ok(true),"),
            ("content is gone once no object is stored and the last lease on a key of the log is past",
             "let Some(leased_until) = leased_until else { return Ok(false) };", "let Some(leased_until) = leased_until else { return Ok(true) };"),
            ("content is gone once no object is stored and the last lease on a key of the log is past",
             "let Some(leased_until) = leased_until else { return Ok(false) };\n        Ok(leased_until.judge(self.time.observe().await?) == Verdict::Past)",
             "let Some(leased_until) = leased_until else { return Ok(false) };\n        Ok(true)"),
            ("a patch with a reader counts as read, and so does one that cannot be judged",
             "                Ok(Reader::Found(_)) => { found.read = true; }\n                Ok(Reader::Absent(_)) => { found.unread.insert(patch); }\n",
             "                Ok(Reader::Found(_)) => {}\n                Ok(Reader::Absent(_)) => { found.unread.insert(patch); }\n"),
            ("a patch with a reader counts as read, and so does one that cannot be judged",
             "                    found.read = true;\n                }\n            }\n        }\n        Ok(found)\n", "                }\n            }\n        }\n        Ok(found)\n"),
            ("a puncture whose record the ended issuer refuses is not logged, and no marker of it is read",
             "            if ending::is_closed(store.as_ref(), issuer, EndMark::Erases).await? { continue; }\n", ""),
            # A marker whose key the disposal punctured does not open.
            ("a puncture whose record the ended issuer refuses is not logged, and no marker of it is read",
             "            if ending::is_closed(store.as_ref(), issuer, EndMark::Erases).await? { continue; }\n            for erase in rtdb_erase_ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, logging).await? {\n",
             "            let unlogged = rtdb_erase_ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, logging).await?;\n            if ending::is_closed(store.as_ref(), issuer, EndMark::Erases).await? { continue; }\n            for erase in unlogged {\n"),
            ("only a puncture refusal asks whether its own family has retired",
             "StorageError::KeyPunctured { .. } => Some(self.store.keys().lineages()?.retired(ring.lineage).await",
             "_ => Some(self.store.keys().lineages()?.retired(ring.lineage).await"),
            ("only a puncture refusal asks whether its own family has retired",
             "after_failed_cut(error, retired)", "after_failed_cut(error, Some(true))"),
            ("each late name supplies its own probe and opening to the ring inventory",
             "name_step(probe, inventory.opens(listed))", "name_step(probe, false)"),
            ("each late name supplies its own probe and opening to the ring inventory",
             "Err(StorageError::MissingObject(_)) => Probe::Missing", "Err(StorageError::MissingObject(_)) => Probe::Punctured"),
            ("an exhausted purge register never acknowledges another owed root",
             'Exchanged::Refused(receipt_step::DebtExhausted) => Err(Anomaly::from_code(\n'
             '                Kind::Fault(FaultKind::UnrecordableDecision).code(), "The purge archive cannot count another owed root",\n'
             '            )),',
             "Exchanged::Refused(receipt_step::DebtExhausted) => Ok(()),"),
            ("an exhausted purge register never acknowledges another owed root",
             "owing(held, late_with(held, database, at))", "owing(None, late_with(held, database, at))"),
            ("the late sweep forgets each staged payload only after its own successful cut",
             "crate::deadline_step::witnessed_past_step(verdict)", "true"),
            ("the late sweep forgets each staged payload only after its own successful cut",
             "settled.lease_deadline.after_late_writes().map(|end| end.judge(now))", "Some(settled.lease_deadline.judge(now))"),
            ("the late sweep forgets each staged payload only after its own successful cut",
             "if record_cut(&object, cut, &mut damaged, &mut failed) {", "if true {"),
            ("the late sweep uses one listing before the erase mark",
             "Claimant::WriterEpoch { .. } | Claimant::Rewrite(_) => By::Writer,", "Claimant::WriterEpoch { .. } | Claimant::Rewrite(_) => By::LogTail,"),
            ("a writer ring releases only its own claims after settlement and every failure reaches the report",
             "RingClaims::read(others.contains(&ring), answered)", "RingClaims::read(false, answered)"),
            ("a writer ring releases only its own claims after settlement and every failure reaches the report",
             "if record_cut(object, cut, &mut damaged, &mut failed) {", "if true {"),
            ("a staged payload needs the second regional answer after a live puncture",
             "is_gone(Cut::Object, regions(keys.settle(ring).await?))", "true"),
            ("a staged payload needs the second regional answer after a live puncture",
             "BeforeCut::Retry => return Err(unsettled(object)),", "BeforeCut::Retry => return Ok(()),"),
            ("a late upload waits for every name and both copies of the tombstone",
             "inventory.condemn(others, &shown)", "inventory.condemn(others, &BTreeMap::new())"),
            ("a late upload waits for every name and both copies of the tombstone",
             "is_gone(Cut::Nothing, regions(keys.settle(ring).await?))", "true"),
            ("the claim of an erase job is released after a disposal only under the mark that refused it",
             "late_claim::step(by, claim.ring, erases_ended)",
             "late_claim::step(by, claim.ring, true)"),
            ("the claim of an erase job is released after a disposal only under the mark that refused it",
             "Step::Keep(ring) => others.extend(ring)", "Step::Keep(_) => {}"),
            ("the claim of an erase job is released after a disposal only under the mark that refused it",
             "late_claim::told(failed, !damaged.is_empty())", "late_claim::told(None, !damaged.is_empty())"),
            ("the custody of a staged payload is written before it asks whether claims are closed",
             "        self.store.put(&key, payload.encode()).await?;\n        Ok(require_open(self.store, database, WriterKind::StagedPayload).await?)",
             "        require_open(self.store, database, WriterKind::StagedPayload).await?;\n        Ok(self.store.put(&key, payload.encode()).await?)"),
            ("a disposal asks for the closing of the claims before it reads one", close, ""),
            # The release of a loss without a recorded cut must not close: a writer can still store what the cut has to name.
            ("a disposal asks for the closing of the claims before it reads one", close,
             "        ending::close(self.storage.store().as_ref(), db_id, EndMark::Writers).await?;\n"),
            ("the claims of a lost database close only once its cut is recorded",
             "if !self.awaits_cut_of(database, ending == DisposalEnd::DeclaredLoss).await? {", "if true {"),
            ("the claims of a lost database close only once its cut is recorded",
             "let recorded = lost && self.lost_cut(database).await?.is_some();", "let recorded = true;"),
            ("who may delete what a loss left closed the claims first",
             "        if lost && !awaits { ending::close(self.store, ended.database(), EndMark::Writers).await?; }\n", ""),
            ("a disposal asks for the closing of the claims before it reads one",
             close + "        if !records.has_final_retirement(db_id).await? {\n",
             "        if !records.has_final_retirement(db_id).await? {\n"),
            ("the marks that end the writers stay for ever",
             'ErasesClosed = "erases-closed" => Kept { because: "an erase job that wakes after the disposal has to find it" }',
             'ErasesClosed = "erases-closed" => Swept'),
            ("the marks that end the writers stay for ever",
             'ClaimsClosed = "claims-closed" => Kept { because: "a writer that wakes after the disposal has to find it" }',
             'ClaimsClosed = "claims-closed" => Swept'),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_unit_publication_cannot_resend_under_one_permit(self):
        self.check_rejected_replacements(
            "shared-reach", "one unit permit authorizes exactly one content send",
            "&self.qualify(key)?, bytes, digest, 1).await",
            ("&self.qualify(key)?, bytes, digest, 2).await", "key, bytes, digest, 1).await"),
        )
        law = "content creation charges the first send and stops on exhausted attempts"
        self.check_rejected_replacements(
            "shared-reach", law, "step::Resend { sent: 1, pause_ms: FIRST_RESEND_PAUSE_MS }",
            ("step::Resend { sent: 0, pause_ms: FIRST_RESEND_PAUSE_MS }",),
        )
        self.check_rejected_replacements(
            "shared-reach", law, "step::next_resend(turn, sends_limit)",
            ("step::next_resend(turn, PUBLISH_SENDS)",),
        )

    def test_disposal_cannot_write_its_tombstone_before_its_record(self):
        record = "reclamation.record_disposal(plan.database, log_end, plan.include_root_objects).await?;"
        mark = "records.write_tombstone(plan.database, parent, log_end).await?;"
        self.check_rejected_replacements(
            "disposal-tombstone", "the disposal writes the retirement record before its tombstone",
            record, ("", mark),
        )

    def test_every_change_of_a_keeper_or_a_key_has_one_hand(self):
        shell = "disposal-tombstone"
        self.check_forbidden_replacements(
            shell, "no other module builds a request that changes a keeper",
            "        let row = self.request_trim(basis, accounted).await?;",
            ("        self.port.call_member(member, SegRequest::Drop { segment: segment.id }, progress).await?;",
             "        self.port.call_member(member, SegRequest::Fence { segment: segment.id }, progress).await?;"),
        )
        self.check_forbidden_replacements(
            shell, "no shipped line of the pool heads builds a request that changes a keeper",
            "        Ok(LossSuccessorStatus::Superseded)\n",
            ("        drop(SegRequest::Fence { segment });\n        Ok(LossSuccessorStatus::Superseded)\n",),
        )
        self.check_forbidden_replacements(
            shell, "no RTDB crate deletes a segment key",
            "        let row = self.request_trim(basis, accounted).await?;",
            ("        self.segment_keys.delete(&key).await?;", "        self.view.segment_keys().delete(&key).await?;"),
        )

    def test_a_named_child_keeps_its_tombstone(self):
        law = "a child tombstone stays while the parent names the child"
        children = " || lineage::has_child(self.store, parent, child).await?"
        self.check_rejected_replacements("disposal-tombstone", law, children, ("",))
        ready = "disposal_step::child_tombstone_step(ready.is_some(), tombstone.parent().map(|id| id.as_u128()), parent.as_u128())"
        self.check_rejected_replacements("disposal-tombstone", law, ready, (
            "disposal_step::child_tombstone_step(true, tombstone.parent().map(|id| id.as_u128()), parent.as_u128())",
            "disposal_step::child_tombstone_step(ready.is_some(), Some(parent.as_u128()), parent.as_u128())",
        ))

    def test_disposal_preserves_the_child_manifest_and_retries_the_tombstone(self):
        for law, original, replacement in (
            ("the child retains the tombstone's parent through unlink and collection",
             "let parent = tombstone.parent();", "let parent = lineage.parent();"),
            ("the child retains the tombstone's parent through unlink and collection",
             "if !lineage::forget_child(store, parent, db_id).await? {", "if lineage::forget_child(store, parent, db_id).await? && false {"),
            ("the child retains the tombstone's parent through unlink and collection",
             "lineage::spend(store, db_id).await", "Ok(true)"),
            ("the child retains the tombstone's parent through unlink and collection",
             "deleted += Box::pin(self.collect_after_head(parent, true, None)).await?.deleted;\n            if !lineage::lineage",
             "if !lineage::lineage"),
            ("the child retains the tombstone's parent through unlink and collection",
             "return Ok((deleted, true));", "return Ok((deleted, false));"),
            ("a child tombstone stays while the parent names the child",
             " || lineage::exists(self.store, child).await?", ""),
            ("a parent hears of a child by its reference or its list entry, and the register of the child decides",
             "for &child in references.union(&children) {", "for &child in references.iter() {"),
            ("a parent hears of a child by its reference or its list entry, and the register of the child decides",
             "birth_edge::below(told, linked, written, listed)", "birth_edge::below(told, linked, written, false)"),
            ("only the observed immutable tombstone version is deleted",
             "delete_missing_ok(self.store, &tombstone.key).await", "Ok(())"),
            ("only the observed immutable tombstone version is deleted",
             "CreateOutcome::Occupied => Err(StorageError::ConflictingObject(key.to_string()).into()),",
             "CreateOutcome::Occupied => Ok(()),"),
            ("only the observed immutable tombstone version is deleted",
             "        match self.store.create(&key, bytes).await? {",
             "        match self.store.replace(&key, &rtdb_blob::Tag::new(\"\"), bytes).await? {"),
            ("a still marked disposal leaves its timer armed",
             "if self.databases.opener().disposed(ending.db.0).await? {", "if false {"),
        ):
            self.check_rejected_replacements("disposal-tombstone", law, original, (replacement,))

    def test_reverse_birth_catalogs_gate_collection_and_outside_reads(self):
        for law, original, replacement in (
            ("collection follows both directions only through a sharing birth catalog",
             "let Some(root) = probe else { return Ok(true); };",
             "let Some(root) = probe else { return Ok(false); };"),
            ("outside reach follows the same birth catalog tests for the original and its successors",
             "self.probes.shares(root, wanted).await", "Ok(false)"),
            ("an outside database without a root stops the erase unless nothing can bear it",
             "{ OutsideMember::ReadsNothing } else { OutsideMember::Unborn }", "{ OutsideMember::ReadsNothing } else { OutsideMember::ReadsNothing }"),
            ("a disposed ancestor is skipped only with every child of its open edges",
             "if !lineage(store, child).await?.birth_refused() { open.insert(child); }", ""),
            ("an erase reads the register again before it takes a database for rootless",
             "if image.is_some() || collection::read_cut(store, database).await?.published.is_empty() {", "{"),
            ("an erase reads the register again before it takes a database for rootless",
             "return Ok(Some(protected));", "return Ok(image);"),
            ("each visited database answers for its open edges or its roots before its births are followed",
             "visit.inside(Dated::read(reads.under_way(database)).await?)", "visit.inside(BTreeSet::new())"),
            ("only a walk that ended makes a puncture scope",
             "    outside_reached: BTreeSet<ObjectKey>,", "    pub outside_reached: BTreeSet<ObjectKey>,"),
            ("only a walk that ended makes a puncture scope",
             "Ok(Again::List(owners)) => self.relist = owners,", "Ok(Again::List(_)) => break,"),
            ("only a walk that ended makes a puncture scope",
             "Err(changing) => return OutsideStep::StillChanging(changing),", "Err(_) => break,"),
            ("a birth that is open ends the walk without a scope",
             "OutsideMember::Unborn => Found::Unborn,", "OutsideMember::Unborn => Found::Ended,"),
            ("a birth that is open ends the walk without a scope",
             "under_way: outside.is_some()", "under_way: false"),
            ("a sharing probe uses the birth catalog and historical erasure successors",
             "Ok(self.catalog_matches(root, true, |object| wanted.contains(object)).await?.may_hold())",
             "Ok(*self.catalog_matches(root, true, |object| wanted.contains(object)).await?.seen())"),
            ("an unflushed loss keeps the selected projection when it changes the birth cause",
             "..self.after_loss(lost)", "..self"),
            ("an unflushed loss keeps the selected projection when it changes the birth cause",
             "if fork_catalog::hands_on_cut(self.catalog_facts()) { self.cut.exact() } else { None }", "self.cut.exact()"),
            ("an unflushed loss keeps the selected projection when it changes the birth cause",
             "ColdRoot::Fork(fork.after_loss(lost))", "ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost, inherited: None }, ..fork })"),
            ("the birth root of a loss successor keeps no ciphertext under a record key of the lost database",
             "pub shared: Option<CappedFork>,", "pub shared: Option<CappedFork>, pub sealed_filter: Bytes,"),
            ("a sharing birth registers under its actual catalog owner, and is refused once nothing else keeps the catalog, before publishing the root",
             "match (borrows(files, child.as_u128()), root) {", "match (borrows(Files::None, child.as_u128()), root) {"),
            ("disposal forgets the birth reference only after child and open edges leave",
             "DisposalVerdict::Gone(condemned) => condemned,", "DisposalVerdict::Gone(_) => todo!(),"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

    def test_an_imported_birth_requires_its_empty_basis_for_loss_succession(self):
        self.check_rejected_replacements(
            "shard-lifecycle-guard", "a loss successor accepts only empty, inherited fork or imported births on their own basis",
            "(ColdRoot::Imported(imported), RootBasis::Empty) => {", ("(ColdRoot::Imported(imported), _) => {",),
        )

    def test_two_phase_leaf_birth_release_guards_pending_disposal(self):
        self.check_rejected_replacements(
            "reverse-birth", "a member without a root owes nothing only once its end is recorded",
            "return Ok(!self.end_recorded(reader, &recorded).await?);", ("return Ok(false);",),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "two-phase leaf birth release needs the owner's answer for every kept object",
            "kept.iter().all(|key| answered.contains(key))",
            ("true", "kept.iter().any(|key| answered.contains(key))"),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "a birth catalog without its page is a gap, and a current root without it refuses",
            "Err(error) if passes(follow, &error)",
            ("Err(error) if birth_page_went(&error)", "Err(error) if follow != Names::Current"),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "a birth catalog without its page is a gap, and a current root without it refuses",
            "pass_step::page_gap(follow, is_damaged(error), birth_page_went(error))",
            ("pass_step::page_gap(Names::Birth, is_damaged(error), birth_page_went(error))",
             "pass_step::page_gap(Names::Own, is_damaged(error), birth_page_went(error))",
             "pass_step::page_gap(follow, birth_page_went(error), is_damaged(error))"),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "a birth catalog without its page is a gap, and a current root without it refuses",
            "error.code == rtdb_unit_contract::error::UNIT_UNREADABLE",
            ("true", "error.code == rtdb_unit_contract::error::MISSING_OBJECT", "error.code == rtdb_unit_contract::error::MALFORMED_UNIT"),
        )
        self.check_rejected_replacements(
            "reclaim-wiring",
            "the owner answers by its roots, read first, and then by its open records",
            "Ok(rtdb_reclaim::kept_answered_by_owner(&answered, kept))",
            ("Ok(rtdb_reclaim::kept_answered_by_owner(&answered, &[]))", "Ok(true)"),
        )
        for original, replacement in (
            ("&& !self.certified_leaf_birth_release(&mut family, db_id, &mut collected).await?", "&& false"),
            ("let certified_disposal = collection.is_disposed(db_id).await?", "let certified_disposal = true"),
            ("&& disposing_coverage(store, self.storage.domain_name(), self.time.as_ref(), db_id).await? == Coverage::Known;",
             "&& true;"),
            ("&& disposing_coverage(store, self.storage.domain_name(), self.time.as_ref(), db_id).await? == Coverage::Known)",
             "&& true)"),
            ("has_lineage_holds: self.has_lineage_holds(db_id).await?,", "has_lineage_holds: false,"),
            ("has_pending_registry: self.disposal_pending(db_id).await?.is_some(),", "has_pending_registry: false,"),
            ("family.answered_by_owner(owner, &kept).await?", "true"),
            ("collection.retirements(db_id).await? == records", "true"),
            ("lineage::incoming_birth_catalog(store, db_id).await? == incoming", "true"),
            ("if !missing_birth_object_released(store, &key).await?", "if false"),
        ):
            self.check_rejected_replacements(
                "reverse-birth",
                "disposal enters phase two only for a certified leaf whose kept objects its birth's owner answers for",
                original,
                (replacement,),
            )

        self.check_rejected_replacements(
            "reverse-birth", "a missing admitted object requires settlement",
            "store.retirement_state(key).await? == RetirementState::Settled",
            ("true", "store.retirement_state(key).await? != RetirementState::Open"),
        )

    def test_collection_requires_fresh_reach_before_deletion_or_puncture(self):
        retired = "match family.decide(db, key, at, no_claims, false, readers).await? {"
        disposed = "let decision = match family.decide(db_id, key, None, no_claims, true, ReachReaders::Any).await {"
        alias = "if family.reader(db, &named, ReachReaders::Any).await?.is_some() {"
        current = "if let Some(roots) = roots && evidence.roots_reach(roots, key)? {"
        for law, original, replacement in (
            ("puncture checks reach for an alias to the same keyring entry", alias, "if false {"),
            ("reclaim propagates errors from both current reach and the birth graph", current,
             current.replace("roots_reach(roots, key)?", "roots_reach(roots, key).unwrap_or(false)")),
            ("decide_object_removal deletes only when no kept root reaches the object and aborts on missing evidence",
             "reach(reach_evidence, database, key, readers)? } else { None };\n"
             "    let unrooted_tail = claims.unrooted_tail.contains(key);\n"
             "    // A claim is released only once a root holds its object. Roots read first could miss both.\n"
             "    let live_claim = !roots.since().follows(claims.answered()) || ",
             "reach(reach_evidence, database, key, readers)? } else { None };\n"
             "    let unrooted_tail = claims.unrooted_tail.contains(key);\n"
             "    // A claim is released only once a root holds its object. Roots read first could miss both.\n"
             "    let live_claim = "),
            ("root object retirement aborts on missing or unreadable evidence and keeps protected roots",
             "        let claims = records.claims_listing(db).await?;\n        if claims.contains_key(&key) { continue; }\n        let current = Dated::read(records.read_root_register(db)).await?;\n        if current.as_ref() != Some(&registry) { break; }\n",
             "        let current = Dated::read(records.read_root_register(db)).await?;\n        if current.as_ref() != Some(&registry) { break; }\n        let claims = records.claims_listing(db).await?;\n        if claims.contains_key(&key) { continue; }\n"),
            ("a member without a root is read after every visited member that has one",
             "Again::Visit(due) | Again::List(due) | Again::Read(due) => Err(",
             "Again::Read(_) => Ok(None),\n        Again::Visit(due) | Again::List(due) => Err("),
            ("a member without a root is read after every visited member that has one",
             "if self.unborn.contains(&member) { Word::Rootless } else if", "if"),
            ("the paged walk ends only when nobody is left to read and the order holds",
             "Again::Visit(members) | Again::List(members) | Again::Read(members) => due = members,",
             "Again::Read(_) => return Ok(None),\n                Again::Visit(members) | Again::List(members) => due = members,"),
            ("births are listed again after one of them was read and found ended",
             "relatives.children.push(child.database);", ""),
            ("births are listed again after one of them was read and found ended",
             "readings.record(member, Reading::of(evidence.word(member), read_roots, outgoing), relatives);",
             "readings.record(member, Reading::of(evidence.word(member), read_roots, outgoing), Relatives::default());"),
            ("the paged walk ends only when nobody is left to read and the order holds",
             "readings.record(member, Reading::of(word, &roots, &births), births.into_value());",
             "readings.record(member, Reading::of(word, &roots, &births), Relatives::default());"),
            ("a member without a published root has ended by its disposal or its final retirement",
             "ended = disposed || cut.published.is_empty();", "ended = disposed;"),
            ("the paged walk tells a member without a root from one that ended",
             "if self.unborn { Word::Rootless } else if", "if"),
            ("a member has no root only when its register names none after the birth object was not found",
             "if !read_cut(store, member).await?.published.is_empty() { return Ok(None); }", ""),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

        for law, call in (
            ("retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner", retired),
            ("the disposal sweep deletes only on the kernel Delete", disposed),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, call, ("match Ok::<_, Anomaly>(RemovalDecision::Keep(KeepReason::LiveClaim)) {",))

        law = "orphan collection deletes only on the kernel Delete"
        for original, replacement in (
            ("        let expired_claims = claims.with(Claims::default());\n        family.refresh(db).await?;", "        let expired_claims = claims.with(Claims::default());\n        "),
            ("        let claims = self.project_claims(&rechecked_claims, rooted_through, covers).await?;\n", ""),
            ("            unneeded = unneeded.earliest(withdrawn.since);\n", ""),
            ("Ok(Reader::Absent(since)) => unneeded = unneeded.earliest(since),\n                Err(error) => {\n                    erase_err.get_or_insert(error);", "Ok(Reader::Absent(_)) => {}\n                Err(error) => {\n                    erase_err.get_or_insert(error);"),
            ("let decision = match family.decide(db, key, None, evidence, ended, ReachReaders::Any).await {", "let decision = RemovalDecision::Keep(KeepReason::LiveClaim);"),
            ("RemovalDecision::Keep(_) => Ok(None),", "RemovalDecision::Keep(_) => Ok(Some(unneeded)),"),
            ("if !pass.deleted.is_empty() && rtdb_effects::act::stops() {\n                pass.pending += 1;\n", "if !pass.deleted.is_empty() && rtdb_effects::act::stops() {\n"),
            ("match self.root_custody(family, db, key).await? {", "match RootCustody::Unheld(None) {"),
            ("                if let Some(held) = family.takes_custody(reader, key).await? {",
             "                if let Some(held) = Some(Rooted::assumed(key.clone())) {"),
            ("if let Some(since) = since { unneeded = unneeded.earliest(since); }", ""),
            ("RootCustody::Held => return Ok(None),", "RootCustody::Held => {},"),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, original, (replacement,))

        for law, original, replacement in (
            (law, "        probed.sort_by_key(|(key, ..)| durable_roots::root_key_position(db, key).is_none());\n", ""),
            (law, "self.report_unsettled(db, [key]);\n                pass.pending += 1;\n                return Ok(());\n", "self.report_unsettled(db, [key]);\n                pass.pending += 1;\n"),
            (law, "if withdrawn.hold(&family.probes, key).await {\n                pass.pending += 1;\n                return Ok(());\n", "if withdrawn.hold(&family.probes, key).await {\n                pass.pending += 1;\n"),
            (law, "if pass_step::needs_withdrawn_roots(pass.withdrawn.is_some(), names_root) {", "if false {"),
            ("no file goes before the object of a released root", "            RemovalDecision::Delete(_) if withdrawn.hold(&family.probes, key).await => ProbeDecision::Wait,\n", ""),
            ("no file goes before the object of a released root",
             "                if withdrawn.hold(&family.probes, &key).await { continue; }\n", ""),
            ("no file goes before the object of a released root",
             "is_some_and(|register| register.supplies(root)) {", "is_some_and(|_| true) {"),
            ("no file goes before the object of a released root",
             "                    self.unreadable.insert(root);\n                    return true;\n", "                    self.unreadable.insert(root);\n"),
            ("no file goes before the object of a released root",
             "&& matches!(store.retirement_state(&key).await, Ok(RetirementState::Settled))", ""),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, original, (replacement,))

    def test_a_deletion_rests_on_whole_listings_read_after_its_probe(self):
        after = "a name closes for an absence only where every reading began after the probe"
        ended = "an abandoned name closes only for its own evidence, read after the probe"
        whole = "a listing is made only from its last page"
        for law, original, mutant in (
            (after, "unneeded.follows(self.at), None, family)", "true, None, family)"),
            (after, "judged(self.is_named(store, &unneeded), unneeded", "judged(true, unneeded"),
            (ended, "= (self.is_named(store, &unneeded), unneeded.follows(self.at));", "= (true, unneeded.follows(self.at));"),
            (ended, "= (self.is_named(store, &unneeded), unneeded.follows(self.at));", "= (self.is_named(store, &unneeded), true);"),
            (ended, "Some(decide_abandoned(unneeded, ended).is_some())", "Some(true)"),
            ("the evidence of a deletion forms only where the kernel step deletes", "if !matches!(step, Removal::Delete) { return Err(step); }", ""),
            (after, "let at = rtdb_blob::Observed::now();\n        Ok(Self", "Ok(Self"),
            (whole, "if !is_whole(self.progress) {", "if false {"),
            (whole, "page.as_ref().ok().map(|page| page.next.is_some())", "Some(page.as_ref().is_ok_and(|page| page.next.is_some()))"),
            (whole, "Self { since: ReadSince(draw()), walk: ListingWalk::begin()", "Self { since: ReadSince(u64::MAX), walk: ListingWalk::begin()"),
            ("a listed directory has a known family", "if KeyFamily::directory_space(directory).is_none() || KeyFamily::archive_manifest_in(directory)?.is_some() {", "if false {"),
            ("the birth index is whole or refused", "while let Some(after) = pages.asks() {", "if let Some(after) = pages.asks() {"),
            ("a page of register keys says that more follow only because another key was found, after the provider named the end",
             "self.collect_names(prefix, size.ask(), |key| {\n            (key", "self.collect_names(prefix, size.most(), |key| {\n            (key"),
            ("a page of register keys says that more follow only because another key was found, after the provider named the end",
             "while let Some(after) = walk.asks() {", "if let Some(after) = walk.asks() {"),
        ):
            self.check_rejected_replacements("complete-listing", law, original, (mutant,))
        damaged = ("a root object that does not open is ranked at the bound of a later root that opens, and among a copy "
                   "of the listing")
        for original, mutant in (
            ("info.through.0 >= through && info.coord()", "info.coord()"),
            (".is_some_and(|root| input.roots.published.contains(&root)))\n            .min_by_key", ".is_some())\n            .min_by_key"),
            ("digest: named.map(|(_, digest)| digest),", "digest: None,"),
        ):
            self.check_rejected_replacements("reverse-birth", damaged, original, (mutant,))
        superseded = ("only a root that the kernel ranking gives up is superseded, and its deletion asks the claims, "
                      "the register and the lineage again")
        for original, mutant in (
            ("        .filter_map(kernel_step::root_deletion_key)\n        .map(|object| {", "        .map(|(object, _)| {"),
            ("edges.contains(root) || births.contains(root)", "edges.contains(root)"),
            ("***claimed || !register_kept.since().follows(claimed.answered())", "***claimed"),
            (".earliest(claimed.since()).earliest(lineage.since());\n        Unneeded", ".earliest(claimed.since());\n        Unneeded"),
        ):
            self.check_rejected_replacements("reverse-birth", superseded, original, (mutant,))
        # A family read before the probes, and a deletion with no closed name and no ended database, are refused.
        for original, mutant in (
            ("        family.refresh(db_id).await?;\n        let ended = Dated::read", "        let ended = Dated::read"),
            ("None => match decide_abandoned(unneeded, ended) {", "None => match Some(unneeded) {"),
        ):
            self.check_rejected_replacements(
                "reclaim-wiring", "the disposal sweep deletes only on the kernel Delete", original, (mutant,))
        self.check_rejected_replacements(
            "reclaim-wiring", "the disposal sweep deletes only on the kernel Delete",
            "if work.patches.contains(key) {", ("if false {",),
        )
        self.check_forbidden_replacements(
            "complete-listing", "collection closes no name without its readings",
            "for (key, probe, unneeded) in decided {\n            if !probe.close_after(store, unneeded).await?",
            ("for (key, probe, unneeded) in decided {\n            if !probe.close(store).await?",),
        )

    def test_root_sweep_while_final_retirement_is_pending(self):
        law = "the disposal sweep deletes only on the kernel Delete"
        for original, mutant in (
            ("collected.deleted += self.sweep_unpinned_disposed_roots(family, db_id).await?;", "collected.deleted += 0;"),
            ("!collection_w50_step::roots_unpinned(fork_edges.len(), birth_roots.len())", "!fork_edges.is_empty()"),
            ("!collection_w50_step::roots_unpinned(fork_edges.len(), birth_roots.len())", "!birth_roots.is_empty()"),
            ("family.refresh(db_id).await?;\n        if !collection.is_disposed(db_id).await?", "if !collection.is_disposed(db_id).await?"),
            ("if !collection.is_disposed(db_id).await? {", "if false {"),
            ("if current_claims.contains_key(&key) {", "if false {"),
            ("family.decide(db_id, &key, None, &no_claims, true, ReachReaders::Any)",
             "family.decide(db_id, &key, None, &no_claims, true, ReachReaders::Live)"),
            ("if probe.close_after(store, unneeded).await? {", "if true {"),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, original, (mutant,))

    def test_retained_custody_and_republication(self):
        custody = "writer claims transfer only with root, retirement chain or archive evidence"
        rooted = "a claimed object is rooted by the published roots alone"
        revision = "republication preserves captured seals and invalidates stale completion"
        for law, original, mutant in (
            (custody,
             'self.storage.object_names(db).await.inspect_err(|error| {\n'
             '                tracing::warn!(database = %db, code = error.code.name, "Retirement chain page evidence is unavailable");\n'
             '            }).ok()', "self.storage.object_names(db).await.ok()"),
            ("checkout refuses the wrong claim mount before tagging", "if !tag.covers(self) {", "if false {"),
            ("transfer registers its original bucket before send and refuses a different mount at retirement",
             "self.register_transfer(key, history.bucket_name()).await?;", ""),
            ("transfer registers its original bucket before send and refuses a different mount at retirement",
             "history.bucket_name() == bucket", "true"),
            ("a settled retry erases what arrived at the name again and answers for its fresh absence",
             "store.forget(key).await?;\n                return Ok(pay_run::observation(", "return Ok(pay_run::observation("),
            ("a settled retry erases what arrived at the name again and answers for its fresh absence",
             "pay_run::observation(is_absent(store.head_fresh(key).await)?)", "pay_run::observation(true)"),
            ("root resumption uses the selecting target and tag",
             "self.require(Job::Resume, store, key, family)?;", ""),
            ("root resumption uses the selecting target and tag",
             "Admission::read(store, register).await?, request)", "Admission::read(store, register).await?, Request::Retire)"),
            ("payment follows fresh absence on the same closed name",
             "Ok(crate::unit_store::found(read)?.is_none())", "Ok(read.is_err())"),
            ("payment follows fresh absence on the same closed name",
             "pay_run::settlement(outcome == ReplaceOutcome::Conflict)", "pay_run::settlement(false)"),
            ("payment follows fresh absence on the same closed name",
             "EraseOutcome::Held { until } => Err(Anomaly::from_code(", "EraseOutcome::Held { until } => Ok(Anomaly::from_code("),
            ("sealed deletion requires the closed register before recovery and primary erase",
             "self.require(Job::Unfenced, store, key, family)?;", ""),
            ("a close compares the observed revision and passes over a send only where no reader takes its bytes",
             "unneeded.names(&self.object) && store.shares_admission_mount(&self.mount)", "unneeded.names(&self.object)"),
            ("a close compares the observed revision and passes over a send only where no reader takes its bytes",
             "mount.replace(register, &tag, stored(bytes))", "mount.create(register, stored(bytes))"),
            ("physical admission validates the family before creating or reading any register",
             "match permanent::gated(object) {", "match Some(true) {"),
            ("all admission consumers read validated counters and targets",
             "Self::restore(bytes, |raw| std::str::from_utf8(raw).ok().map(str::to_owned))", "Some(Self::initial())"),
            ("only validated permanent refusals permit choosing a new name",
             "if Admission::retired(&Admission::read(self, &key).await?) {", "if Admission::read(self, &key).await?.is_some() {"),
            ("ordinary tagged mutations and deletion reject protected names before routing",
             "let family = mutation_family(key)?;\n        if PageView::parse(key)?",
             "let family = KeyFamily::of(key)?;\n        if PageView::parse(key)?"),
            ("retirement and raw writes share the permanent register refusal",
             "permanent::mutation(key)", "Ok(Some(KeyFamily::of(key)?))"),
            ("an unknown upload keeps its outstanding send",
             "self.store_announced(key, self.inner.put_sealed(key, unit.body.clone())).await",
             "self.inner.put_sealed(key, unit.body.clone()).await"),
            ("an unknown upload keeps its outstanding send",
             "self.store_announced(key, self.inner.immutable.create(key, bytes)).await",
             "self.store_announced(key, self.inner.immutable.publish(key, bytes)).await"),
            ("admissions and exact provider sends invalidate the sampled revision",
             "Admission::admitted(sample, change)", "Admission::admitted(None, change)"),
            ("a close compares the observed revision and passes over a send only where no reader takes its bytes",
             "Ok(ReplaceOutcome::Conflict) => Told::Changed,", "Ok(ReplaceOutcome::Conflict) => Told::Replaced,"),
            (rooted, "for &(at, digest) in family.root_set.published.iter().rev() {", "for &(_, at, digest) in family.root_set.live.iter().rev() {"),
            (rooted, "if candidates.remove(&key) { rooted.push(Rooted(key)); }", "rooted.push(Rooted(key));"),
            (custody, "if collection_w50_step::writer_transfer_work(rooted.len()) {", "if false {"),
            (custody, "self.rooted_writers(family, db, records, &claims).await?", "self.rooted_writers(family, db, &[], &claims).await?"),
            (custody, "self.rooted_writers(family, db, &records, &claims).await?", "self.rooted_writers(family, db, &[], &claims).await?"),
            (custody, "let mut landed: BTreeSet<RegisteredRoot> = family.root_set.published.clone();",
             "let mut landed: BTreeSet<RegisteredRoot> = BTreeSet::new();"),
            (custody, "landed_retired.extend(final_record.retired_keys());", ""),
            (custody, "if collection_w50_step::landed_root(by_root, by_page) {", "if true {"),
            (custody, "landed_retired.contains(page)", "landed_added.contains(page)"),
            (custody, "if !changed { break; }", "break;"),
            (custody, "collection_w50_step::landed_root(landed.contains(&root), by_page)", "true"),
            (custody, "if collection_w50_step::landed_object(landed_added.contains(key), landed_retired.contains(key)) {", "if true {"),
            (custody, "self.append_indexed_packs(db, archive_candidates, &mut rooted).await?;", ""),
            (custody, "let transferred = !rooted.is_empty();", "let transferred = false;"),
            (custody, "let claims = if transferred { collection.claims(db).await? } else { claims };", ""),
            (custody, "if indexed.contains(&key) {", "if true {"),
            (custody, "archive_candidates.push(key.clone());", "candidates.insert(key.clone());"),
            (custody, "for (held, _, claims) in rooted { require_claims_of(held.object(), claims)?; }", ""),
            ("a reader takes custody through a birth, a pinned fork root or its own published root",
             "roots.cut.published.contains(&(root.1, root.2)),", "true,"),
            ("a reader takes custody through a birth, a pinned fork root or its own published root",
             "root.0.as_u128(), reader.as_u128(),", "reader.as_u128(), reader.as_u128(),"),
            ("a reader takes custody through a birth, a pinned fork root or its own published root",
             "&& self.probes.catalog_contains(root, key).await?", ""),
            ("the name and decoded root consult the same publication, live, fork and birth evidence",
             "birth_roots.contains(&(at, catalog)),", "false,"),
            ("the name and decoded root consult the same publication, live, fork and birth evidence",
             "Standing::Hold => RootCustody::Held,", "Standing::Hold => RootCustody::Unheld(None),"),
            ("missing roots use a fresh register in the observed epoch and the same catalog identity",
             "register.epoch, family.root_set.registered_epoch,", "register.epoch, register.epoch,"),
            ("missing roots use a fresh register in the observed epoch and the same catalog identity",
             "register.root_published().any(|published| published == root)", "true"),
            (custody, "self.storage.units().keys().cover(&sealed).await?;", ""),
            ("an exact object the same record adds stays out of collection", "if !revision.reserve_objects(&keys).await? {", "if false {"),
            ("a settlement reserves only the retired names of its own record revision",
             "row.1 == self.tag, row", "true, row"),
            ("a settlement reserves only the retired names of its own record revision",
             "drop_step::reservation_write_step(changed, record, tag)", "drop_step::reservation_write_step(Some(true), record, tag)"),
            ("a settlement reserves only the retired names of its own record revision",
             "ReservationWrite::Complete(accepted) => return Ok(accepted),", "ReservationWrite::Complete(_) => return Ok(true),"),
            (revision, "object_names::join(one.side(), more.side(), RetiredObject::key)?", "object_names::join(one.side(), one.side(), RetiredObject::key)?"),
            (revision, "store.head_fresh(object.key()).await?;", ""),
            (revision, "&row == observed, (row, tag)", "true, (row, tag)"),
            (revision, "store.delete_tagged(&self.key, &self.tag).await?", "store.delete(&self.key).await?"),
            ("retirement finishes only after settling the captured revision",
             "if let Some(settlement) = settlement && !left {", "if let Some(settlement) = settlement {"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_an_erase_near_its_deadline_withdraws_a_point_before_it_takes_an_object(self):
        order = "an erase near its deadline takes objects only once no complete point needs them"
        custody = "no superseded object is released while no custodian of holds can decide"
        point = "the point of the newest root and of a kept root is never withdrawn"
        bound = "a pass over an incomplete point takes no retirement past the oldest kept root"
        unread = "a point whose names are not all read counts as one that needs the objects"
        for law, original, mutant in (
            (order, "            self.withdraw_points(db, &roots).await?;\n", ""),
            (order, "if next == Step::Collect {", "if next != Step::Hold {"),
            (order, "            next = step(late, !going.is_empty(), released, self.point_needs(db, &roots, &going).await?);\n", "            next = Step::Collect;\n"),
            (order, "self.reach(&walked, &mut reached).await?;", ""),
            (order, "superseded(reached.contains(key), durable_roots::root_key_position(db, key).is_some())", "true"),
            (order, "let released = released_by_custody(db.as_u128());", "let released = true;"),
            (custody, "fn released_by_custody(_db: u128) -> bool { false }", "fn released_by_custody(_db: u128) -> bool { true }"),
            (point, "*root == self.newest", "false"),
            (point, "self.kept.contains(root)", "false"),
            (point, "store.withdraw_recovery_point(key).await?;", "store.withdraw_recovery_point(key).await.ok();"),
            (bound, "        due.retain(|(_, record)| falls_under(record.at, oldest));\n", ""),
            (bound, "self.storage.head_codec(), Some(oldest),", "self.storage.head_codec(), None,"),
            (unread, "if !withdrawable(root == roots.newest, roots.kept.contains(&root)) { continue; }", ""),
            (unread, "if may_need(whole, ", "if may_need(true, "),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_a_relatives_complete_point_keeps_what_it_names(self):
        hold = "an object that a relative's complete point names goes only after a late erase withdrew that point"
        copy = "a complete copy is credited only for the fresh stored root and a whole recovery copy"
        unread = "a relative's point that cannot say what it names claims every object"
        lost = "the member that loses its point is the one the incident names"
        again = "the claims of a member are read again once a decision rests on a newer root"
        noted = "each reading behind a decision notes the newest root of its member"
        announced = "the announcements are read after the register and count until a newer point is complete"
        for law, original, mutant in (
            (hold, "if step(late, true, released, true) != Step::Withdraw || ", "if "),
            (hold, "let released = released_by_custody(member.as_u128());", "let released = true;"),
            (hold, "                self.withdraw_member_points(member, key).await?;\n", ""),
            (hold, "                self.withdraw_member_points(member, key).await?;\n", "                self.withdraw_member_points(member, key).await.ok();\n"),
            (hold, "waits == Some(true)", "waits.is_some()"),
            (unread, "points.unread.insert(root);\n                        None", "points.unread.insert(root);\n                        Some(false)"),
            (unread, "points.unread.contains(&root) {\n                None", "points.unread.contains(&root) {\n                Some(false)"),
            (unread, "answer => Some(answer?),", "answer => Some(answer.unwrap_or(false)),"),
            (unread, "if point_holds(named) { return Ok(true); }", "if point_holds(named) { continue; }"),
            (copy, "family_points_step::read_bytes(read, missing)?", "family_points_step::read_bytes(read, true)?"),
            (copy, "family_points_step::validated_bytes(bytes, checked)", "Some(bytes)"),
            (copy, "family_points_step::history_answer(object, whole)?", "Some(object)"),
            (announced, "if claims.complete.is_none() { self.whole_root_copy", "if true { self.whole_root_copy"),
            (lost, "RecoveryPointLost { database: member, ", "RecoveryPointLost { database: db, "),
            (again, "answer_holds(read_for.0, read_for == newest, newest.0)", "answer_holds(read_for.0, true, newest.0)"),
            (again, "claims.newest.map_or(newest, |read| read.max(newest))", "newest"),
            (noted, "        self.probes.decides_over(member, disposed, &roots);\n", ""),
            (noted, "        self.probes.decides_over(database, disposed, &roots);\n", ""),
            (announced, "if !store.recovery_point_may_stand(&key).await? { continue; }", ""),
            (announced, "None => { claims.arriving.insert(root); }", "None => {}"),
            (announced, "claims.complete.as_ref().map(|point| point.root.0)", "claims.arriving.last().map(|root| root.0)"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))
        settles = "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner"
        orphans = "orphan collection deletes only on the kernel Delete"
        disposal = "the disposal sweep deletes only on the kernel Delete"
        for law, original, mutant in (
            (settles, "RemovalDecision::Delete(unneeded) if self.outlives_points(family, db, key).await? =>", "RemovalDecision::Delete(unneeded) =>"),
            (orphans, "if !self.outlives_points(family, db, key).await? {", "if false {"),
            (disposal, "if !self.outlives_points(family, db_id, key).await? {", "if false {"),
        ):
            self.check_rejected_replacements("reclaim-wiring", law, original, (mutant,))

    def test_closed_root_attempts_resume_before_the_database_observation(self):
        law = "closed root attempts precede recovery selection"
        for original, mutant in (
            ("store.unsettled_names(&directory).await?", "Vec::new()"),
            ("root_objects::resume_closed(store, self.storage.object_retirement(), &names).await?;", ""),
            ("let Some(seen) = self.look(db).await?", "let Some(seen) = self.look(Uuid::nil()).await?"),
            ("self.time.state(id)", "self.time.state(DatabaseId::from(Uuid::nil()))"),
            ("let root = self.time.durable_root(id).await.map_err(StorageRefusal::anomaly)?;", "let root = None;"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_a_root_object_is_announced_before_its_pass_reads_that_the_root_is_the_newest(self):
        law = "recovery shipping uses the selected registered body after the dependency walk"
        announce = "        store.announce_recovery_point(key).await?;\n"
        for original, mutant in (
            ("register.published_image(identity, &image.basis.own()?.digest)", "register.published_image(identity, &[0; 32])"),
            ("inventory.unopened(db, Some(newest)).is_some()", "false"),
            ("cut.database == db, cut.digest == image.digest()", "true, cut.digest == image.digest()"),
            ("cut.database == db, cut.digest == image.digest()", "cut.database == db, true"),
            ("self.ship_reached(db, (through, digest), cut.through, &held, &cache).await?;", ""),
            ("if let Some(gap) = walk_gap(walked)? { misses(gap); }", "let _ = walked;"),
            ("missing.into_inner().unwrap_or_else(PoisonError::into_inner).none(db, end)?;", ""),
            (announce, ""),
            (announce, "        store.announce_recovery_point(key).await.ok();\n"),
            ("if records.read_root_register(db).await?.as_ref() == Some(&register)\n            && let", "if let"),
        ):
            self.check_rejected_replacements("shared-reach", law, original, (mutant,))

    def test_the_erase_job_plans_each_retained_family_member_catalog(self):
        for law, original, replacement in (
            ("outside reach protects files named by another reader's retained roots",
             "member.chain.iter().any(|ancestor| self.subtree.contains(ancestor))", "self.subtree.contains(&database)"),
            ("outside reach protects files named by another reader's retained roots",
             "member.chain.iter().any(|ancestor| self.subtree.contains(ancestor))", "true"),
            ("outside reach protects files named by another reader's retained roots",
             "for catalog in self.plan.retained_catalogs(&member).await? {", "for catalog in [Arc::clone(&member.catalog)] {"),
            ("only a passed audit names the roots it judged, and only those each of its readings opened",
             "joins::audit_judged(read.opened.contains(root), root.0, read.newest)", "joins::audit_judged(true, root.0, read.newest)"),
            ("only a passed audit names the roots it judged, and only those each of its readings opened",
             "audit.passed().then_some(AuditedRoots(read))", "Some(AuditedRoots(read))"),
            ("only a passed audit names the roots it judged, and only those each of its readings opened",
             "read.retain(|database, _| subtree.contains(database));", ""),
            ("a root that one reading of the register lacks was not opened",
             "self.opened.retain(|root| reading.opened.contains(root));", "self.opened.extend(&reading.opened);"),
            ("the independent audit walks every member's retained catalogs",
             "for catalog in plan.retained_catalogs(member).await? {", "for catalog in [Arc::clone(&member.catalog)] {"),
            ("the audit holds the rows of every root of the issuer against its ledgers",
             "findings.unnamed_files.extend(self.unnamed_files(erased, &catalog, &search.sources, content, &mut ledgers).await?);", ""),
            ("what the unit index missed counts in the verdict", "audit.unnamed_files = unnamed_files.len();", ""),
            ("the search by unit names a root only once each of its files was asked",
             "searched_step::read_through(content.searched, basis.version().0, erased.position)", "Some(erased.position)"),
            ("a relative without an entry of its own is searched only over roots that hold the erase, and to the end",
             "if !head.contains_origin(Basis::new(erased.issuer.into_bytes(), erased.position))", "if false"),
            ("a relative without an entry of its own is searched only over roots that hold the erase, and to the end",
             "return Ok(searched_step::shared_findings(missed.len(), true));", "return Ok(None);"),
            ("a relative without an entry of its own is searched only over roots that hold the erase, and to the end",
             "return Ok(searched_step::shared_findings(missed.len(), true));", "return Ok(Some(missed.len()));"),
            ("a relative without an entry of its own is searched only over roots that hold the erase, and to the end",
             "searched_step::shared_findings(missed.len(), content.budget.unfinished)", "Some(missed.len())"),
            ("the erase walk follows historical edges and opens each unsettled member catalog",
             "members.extend(member);", ""),
            ("a disposed member uses a checked protected image",
             "return self.newest_protected_image(database).await;", "return newest_cold(store.as_ref(), database).await;"),
            ("a disposed member uses a checked protected image",
             "Lsn(at) <= root.identity().0) => {\n                let (_, root) = root.recheck_published(store).await?",
             "Lsn(at) <= root.identity().0) => {\n                let (_, root) = root"),
            ("a disposed member uses a checked protected image",
             "if let Some(root) = published {\n                    let (_, root) = root.recheck_published(store).await?",
             "if let Some(root) = published {\n                    let (_, root) = root"),
            ("a disposed member uses a checked protected image",
             "if let Some(root) = published {", "if let Some(root) = published.filter(|_| false) {"),
            ("a disposed member uses a checked protected image",
             "Err(error) if error.code == rtdb_unit_contract::error::MISSING_OBJECT => {", "Err(error) if true => {"),
            ("a disposed member uses a checked protected image",
             "matches!(image, None | Some(ColdRoot::Empty { .. }))", "image.is_none()"),
            ("a disposed member uses a checked protected image",
             "return Ok(Some(protected));", "return Ok(image);"),
            ("a disposed member uses a checked protected image",
             "edge_pin.max(birth_pin)", "edge_pin"),
            ("a disposed member uses a checked protected image",
             "Self::pinned_image(store, database, pin, published).await", "Self::pinned_image(store, database, pin, None).await"),
            ("a disposed member uses a checked protected image",
             "edge_pin.max(birth_pin)", "birth_pin"),
            ("a disposed member uses a checked protected image",
             "edge_pin.max(birth_pin)", "edge_pin.min(birth_pin)"),
            ("a disposed member uses a checked protected image",
             "Lsn(at) <= root.identity().0", "Lsn(at) < root.identity().0"),
            ("a disposed member uses a checked protected image",
             "store, database, rtdb_storage_encoding::coord::Lsn(at),", "store, database, Lsn(0),"),
            ("a disposed member uses a checked protected image",
             "RootNamed::Catalog(digest)", "RootNamed::Catalog([0; 32])"),
            ("a disposed member uses a checked protected image",
             "Ok(image) => Ok(Some(image.decode()?)),", "Ok(image) => Ok(image.decode().ok()),"),
            ("a disposed member uses a checked protected image",
             "Err(error) => Err(error),", "Err(_) => Ok(None),"),
            ("the purge plans objects through each retained root of the member",
             "for (owner, through, digest) in retained.cut.live {", "for (owner, through, digest) in [] {"),
        ):
            self.check_rejected_replacements("erase-shards", law, original, (replacement,))

    def test_fork_retention_precedes_the_live_link_and_preserves_its_predecessor(self):
        for law, original, replacement in (
            ("custody precedes both live indexes",
             "fork_retention::admit(store, parent, child, born.source_through).await?;", ""),
            ("the disposal hold registers before unlink",
             "fork_retention::register(store, parent, child).await?;", ""),
            ("the writer and worker use the validated inventory",
             "fork_retention::scope(store, database).await", "Ok(Vec::new())"),
            ("rollover freezes the prior page before replacing the head",
             "block(parent, self.ordinal)?.write(store, bytes.clone()).await?;", ""),
            ("rollover freezes the prior page before replacing the head",
             "previous: sha256(&bytes), children: Vec::new()", "previous: [0; 32], children: Vec::new()"),
        ):
            self.check_rejected_replacements("erase-shards", law, original, (replacement,))
        self.check_rejected_replacements(
            "erase-retirement", "a new link checks the recorded birth before admitting its inherited cut",
            "may_link(born.database == parent, recorded.joins(born))", ("may_link(born.database == parent, true)",),
        )

    def test_collection_refuses_a_stored_owner_reference(self):
        shell = "reclaim-wiring"
        for law, original, replacement in (
            ("each member refuses owner references before projecting birth reach",
             "        refuse_owner_references(store, member).await?;\n        let incoming = self.probes.incoming(member).await?;", "        \n        let incoming = self.probes.incoming(member).await?;"),
            ("a stored owner reference causes the typed owner-reference refusal",
             "if lineage::has_owner_references(store, owner).await? {", "if false {"),
            ("disposal checks owner references before deregistering roots",
             "refuse_owner_references(store, db_id).await?;\n        self.delete_root_register_with_leases(db_id).await?;",
             "self.delete_root_register_with_leases(db_id).await?;\n        refuse_owner_references(store, db_id).await?;"),
            ("the owner-reference probe reads the retired lineage directory and treats a listed entry as present",
             'format!("{}/{}/references", Register::Lineage.root(), owner.simple())',
             'format!("{}/{}/children", Register::Lineage.root(), owner.simple())'),
            ("the owner-reference probe reads the retired lineage directory and treats a listed entry as present",
             'owner.simple()))?;\n    let mut walk = ListingWalk::begin();\n    while let Some(after) = walk.asks() {\n        let page = store.list_page(&directory, after, 1).await?;\n        if !page.entries.is_empty() { return Ok(true); }',
             'owner.simple()))?;\n    let mut walk = ListingWalk::begin();\n    while let Some(after) = walk.asks() {\n        let page = store.list_page(&directory, after, 1).await?;\n        if !page.entries.is_empty() { return Ok(false); }'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_birth_position_and_verified_packet_replay(self):
        for law, original, replacement in (
            ("every database uses log position 1 for its birth record",
             "pub const BIRTH: u64 = 1;", "pub const BIRTH: u64 = 2;"),
            ("a fork opening uses the birth frame at the same position in memory and in the archive",
             "packet.frame(BIRTH).ok_or_else(invalid_evidence)?", "packet.frame(packet.last()).ok_or_else(invalid_evidence)?"),
            ("a fork opening uses the birth frame at the same position in memory and in the archive",
             "self.kept.holding(BIRTH)", "self.kept.holding(Lsn(2))"),
            ("a pack of a batch signed again resolves to the verified pack kept first",
             "for packet in packets { self.verified(packet)?; }", ""),
            ("a pack of a batch signed again resolves to the verified pack kept first",
             "packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)", "Ok(())"),
            ("a pack of a batch signed again resolves to the verified pack kept first",
             "if !kept.iter().flat_map(CommittedPacket::frames).eq(offered.iter().flat_map(CommittedPacket::frames)) {", "if false {"),
            ("a pack of a batch signed again resolves to the verified pack kept first",
             "for packet in &kept { self.verified(packet)?; }", ""),
            ("birth replay reads the packet that starts the birth pack and requires its genesis header",
             "self.cut_in(pack.range, &self.key(pack.range)?, pack.range.first)", "self.cut_in(pack.range, &self.key(pack.range)?, pack.range.last)"),
            ("birth replay reads the packet that starts the birth pack and requires its genesis header",
             "is_some_and(|header| header.is_genesis()) { return Err(malformed()); }", "is_some() { return Err(malformed()); }"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

    def test_catalog_membership_keeps_root_pages_files_and_successors_with_staging(self):
        self.check_rejected_replacements(
            "reverse-birth", "catalog membership includes the pages, cold archives, files and successors of the named root",
            ("while let Some(page) = pages.next().await {\n        if !visit(page?).await? { return Ok(false); }"),
            ("while let Some(page) = pages.next().await {",),
        )

    def test_retired_images_require_settlement_or_a_stored_key_with_a_live_relative(self):
        review = "the image review checks final and older retirements against the kept roots and propagates every hold"
        shared = "only a stored row object read by a live relative can bypass settled removal"
        reader = "shared retirement requires a live reader other than the retiring member for each key"
        missing = "a page that is gone passes the review only where its removal is settled"
        for law, original, mutants in (
            (review, "ended.into_iter().flat_map(FinalRetirement::retired_keys).collect()", ("Vec::new()",)),
            (review, "if !bounds.follows(record.at) {", ("if bounds.follows(record.at) {",)),
            (review, "self.review_retired_keys(member, retired_keys, superseded).await", ("Ok(Ok(superseded))",)),
            (shared, "self.shared_retired_rows(member, &retired_keys).await?", ("retired_keys.iter().cloned().collect()",)),
            (review, "retired_keys.extend(record.retired_keys());", ("", "superseded.extend(record.retired_keys());")),
            (review, "self.superseded(member, &kept.bounds, ended.as_ref())", ("self.superseded(member, &kept.bounds, None)",)),
            (review, "Err(held) => Ok(Err(held)),", ("Err(_) => self.kept_images(asked, &stored, &kept, &BTreeSet::new()).await,",)),
            (shared, "KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch",
             ("KeyFamily::Object | KeyFamily::CatalogPage", "KeyFamily::Object | KeyFamily::ErasurePatch")),
            (shared, "shared.contains(&key) && self.stores(&key).await?", ("shared.contains(&key)", "self.stores(&key).await?")),
            (shared, "self.stores(&key).await? || !self.removal_settled(&key).await?",
             ("self.stores(&key).await?", "!self.removal_settled(&key).await?")),
            (shared, "self.storage.store().head_fresh(key).await", ("self.storage.store().head(key).await",)),
            (reader, "family.reader(member, key, ReachReaders::Live)", ("family.reader(member, key, ReachReaders::Any)",)),
            (reader, "collection_w50_step::relative_reads(reader.map(|db| db == member))", ("reader.is_some()", "reader.is_some_and(|db| db == member)")),
            (missing, "state == rtdb_unit_store::retirement::RetirementState::Settled", ("true",)),
            (missing, "// Nobody ever closed the name.\n            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(false),",
             ("Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(true),",)),
            (missing, "return self.removal_settled(key).await,", ("return Ok(true),",)),
        ):
            self.check_rejected_replacements("purge-receipt", law, original, mutants)

    def test_a_purge_receipt_settles_from_durable_records_alone_and_attributes_a_rewrite_once_per_covered_erase(self):
        shell = "purge-receipt"
        attributed = "a receipt is attributed the erase's own position and each later one whose erase closes every unit it closes (SHARD-v2 R53)"
        retired = "every retired database of the window is discharged only by its recorded disposal (SHARD-v2 R53)"
        named = "every holding or clear database of the window is discharged by a completed attributed claim naming it, or by its disposal (SHARD-v2 R53)"
        window = "the window is every database a claim at the erase names, a retired one being retired (SHARD-v2 R53)"
        shredded = "the keys of the erase and of every position whose rewrite discharged it are shredded in both regions (SHARD-v2 R53)"
        once = "a rewrite is attributed once per covered erase (SHARD-v2 R53)"
        settles = "an originating erase by unit settles only through its family window's receipt (SHARD-v2 R53)"
        reads = "the receipt reads every later committed position that closes the erase's units, with its progress records (SHARD-v2 R53)"
        for law, original, mutants in (
            ("the archive must preserve the standing erase time and ordinals",
             "entry.t_e, &entry.erase_ordinals)", ("entry.t_e, &self.erase_ordinals)", "self.erased.system_time, &entry.erase_ordinals)")),
            (attributed, "own.units.is_subset(later.units)", ("later.units.is_subset(own.units)", "true")),
            (attributed, "window::attributed(erase, **at,", ("window::attributed(erase, erase,", "window::attributed(**at, erase,")),
            (attributed, "!own.units.is_empty()", ("true", "!later.units.is_empty()")),
            ("a disposal must contribute the source position before regional settlement",
             "receipt.positions.insert(discharge.at());", ("", "receipt.positions.insert(erase);")),
            (retired, "disposed: payment.disposed.is_some(),", ("disposed: true,",)),
            (retired, "(*database, true))", ("(*database, false))",)),
            (named, "evidence.swept_by_pass.get(*pass).map(|work| work.lost)", ("Some(false)",)),
            (named, "owners.contains(database)", ("true",)),
            (named, "clear.contains(database)", ("true",)),
            ("only recorded lossless unstaged work supports a completed claim",
             "Some(lost) => !lost && !staged,\n        None => false,",
             ("Some(lost) => !lost,\n        None => false,", "Some(lost) => !lost && !staged,\n        None => true,",
              "Some(_) => !staged,\n        None => false,")),
            ("a claim that found a database's staging holding the erase's units never discharges it (SHARD-v2 R53, R37)",
             "evidence.rewrite_staged.get(*pass).is_some_and(|staged| staged.contains(database))", ("false",)),
            (named, "claimed: payment.claimed.is_some(),", ("claimed: true,",)),
            (named, "window::discharge(&members)", ("window::discharge(&[])",)),
            (window, ".filter(|database| !retired.contains(*database)).copied().collect();", (".filter(|_| false).copied().collect();",)),
            (window, "window.rewrite_claims.values().chain(window.rewrite_clear.values())", ("window.rewrite_claims.values().take(1).chain(window.rewrite_clear.values())",)),
            (shredded, "(*at, positions.get(at).ok_or(Owed::Unread)?.evidence.recovery_settled())", ("(*at, true)",)),
            (shredded, "receipt.positions.insert(discharge.at());", ("",)),
            (once, "receipt.passes.insert((at, pass));", ("let _ = pass;",)),
            (once, "for (at, pass) in &receipt.passes {", ("for (at, pass) in receipt.passes.iter().chain(receipt.passes.iter()) {",)),
            (once, "receipt.passes = window.swept_by_pass.keys().map(|pass| (erase, *pass)).collect();", ("receipt.passes = BTreeSet::new();",)),
            (settles, "match self.family_receipt(position, entry, &evidence).await? {", ("match Ok(Default::default()) {",)),
            (settles, "let receipt = if settlement_step::originates(units.len(), entry.resolves.len()) {", ("let receipt = if false {",)),
            (reads, "if !units.is_subset(&closes) { continue; }", ("if !closes.is_subset(&units) { continue; }",)),
            (reads, "match settle(position, &positions) {", ("match settle(position, &BTreeMap::new()) {",)),
            (reads, "let covered = positions.get(&discharge.at())", ("let covered = positions.get(&position)",)),
            (reads, "settlement_step::borrowed_job(position, at, source)", ("settlement_step::borrowed_job(at, position, source)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        never = "a receipt never reads a wake or a peer reply (SHARD-v2 R53)"
        self.check_forbidden_replacements(shell, never, "    let Some(own) = positions.get(&erase) else { return Err(Owed::Unread) };", (
            "    let Some(own) = positions.get(&erase) else { return Err(Owed::Unread) };\n    let _ = DueKind::ResolveFamily;",
            "    let Some(own) = positions.get(&erase) else { return Err(Owed::Unread) };\n    let _ = crate::peer::Answer::Done;",
        ))
        self.check_forbidden_replacements(shell, never, "        let units: BTreeSet<[u8; 32]> = entry.units.iter().copied().collect();", (
            "        let units: BTreeSet<[u8; 32]> = entry.units.iter().copied().collect();\n        let _ = erase_ledger::family_resolutions(self.store, self.domain, self.issuer, position).await?;",
        ))

    def test_erasure_certificate_checks_the_requested_identity_time_and_status(self):
        law = "An erasure certificate must name the requested database and erasure and state a time and known status"
        for original, mutant in (
            ("crate::reply_step::same_database(&reply.database_id, &self.database)", "true"),
            ("certificate.erasure_id.as_ref() != erasure", "false"),
            ("certificate.erased_at_micros.ok_or_else(malformed)?;", ""),
            ("certificate.status.ok_or_else(malformed)?", "certificate.status.unwrap_or_default()"),
        ):
            self.check_rejected_replacements("purge-receipt", law, original, (mutant,))

    def test_an_unsettled_staging_claim_reports_its_own_receipt_refusal(self):
        self.check_rejected_replacements(
            "purge-receipt", "an unsettled staging claim holds the family receipt (SHARD-v2 R53, R37)",
            "Debt::StagingHeld => Owed::StagingHeld { database },", ("Debt::StagingHeld => Owed::Rewrite { database },",),
        )
        law = "an unsettled staging claim holds the receipt and is refused distinctly (SHARD-v2 R53, R37)"
        for original, mutant in (
            ("Err(Owed::StagingHeld { .. }) => return Ok(Settlement::StagingHeld),",
             "Err(Owed::StagingHeld { .. }) => return Ok(Settlement::Pending),"),
            ("Settlement::StagingHeld => return Err(Anomaly::from_code(crate::errors::ERASE_STAGING_HELD,",
             "Settlement::StagingHeld => return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND,"),
        ):
            self.check_rejected_replacements("purge-receipt", law, original, (mutant,))

    def test_the_family_wake_is_deleted_outright_with_no_reserved_decode_shim(self):
        shell = "purge-receipt"
        law = "the family wake due, its DueKind and its reserved decode shims are deleted outright (a hard cutover, no reader of pre-cutover state), and the peer ResolveFamily: nothing arms, routes or runs a member's resolution for a receipt (SHARD-v2 R53)"
        self.check_forbidden_replacements(shell, law,
            "    /// The pool's due owner reports a superseded upstream lease that it released.", (
                "    ResolveFamily { member: DatabaseId, issuer: DatabaseId, position: u64 },\n    /// The pool's due owner reports a superseded upstream lease that it released.",
            ))
        self.check_forbidden_replacements(shell, law,
            "        let publisher = Publisher { ledger: &ledger, epoch: self.seated_epoch()?, wakes: false };\n",
            ("        self.arm_family_resolution(position).await?;\n        let publisher = Publisher { ledger: &ledger, epoch: self.seated_epoch()?, wakes: false };\n",))
        self.check_forbidden_replacements(shell, law,
            "    Erasure,\n    /// Collection of retired files (GC by reachability).\n    Collect,", (
                "    Erasure,\n    ResolveFamily,\n    /// Collection of retired files (GC by reachability).\n    Collect,",
            ))
        self.check_forbidden_replacements(shell, law,
            "pub struct DueSet {\n    pub entries: Vec<DuePurpose>,\n}\n", (
                "pub struct DueSet {\n    #[serde(deserialize_with = \"live_entries\")]\n    pub entries: Vec<DuePurpose>,\n}\nenum RetiredPurpose {}\n",
            ))
        self.check_forbidden_replacements(shell, law,
            "            DueKind::Erasure => DuePurpose::Erase { due_at_micros: Some(at_micros) },\n",
            ("            DueKind::Erasure => DuePurpose::Erase { due_at_micros: Some(at_micros) },\n            DueKind::ResolveFamily => return Ok(FireOutcome::Superseded),\n",))

    def test_an_admitted_file_keeps_its_whole_descriptor_and_so_its_unit_filter(self):
        law = "a publication admits each file with its whole descriptor, so a segment's unit filter stays with it"
        for original, replacement in (
            ("leaf.live.insert(name, file);", "leaf.live.insert(name, LiveFile::new(Default::default()).unwrap());"),
            ("leaf.live.insert(name, file);", ""),
            ("next.leaves.admit(file.clone(), Life { admitted: at,",
             "next.leaves.admit(LiveFile::new(Default::default()).unwrap(), Life { admitted: at,"),
        ):
            self.check_rejected_replacements("segment-unit-filter", law, original, (replacement,))

    def test_scoped_birth_proof_survives_archive_collection(self):
        retired = "manifest.packs[..manifest.seek(floor)].iter().map(|pack| self.key(pack.range))"
        for law, original, replacement in (
            ("closing the first fork edge leaves the separate reverse reference",
             "drop_edge(store, birth, None).await?;",
             "release_birth_root(store, parent, child).await?;"),
            ("the birth behind an edge is settled in the child's register before the edge goes",
             "if !lineage_step::may_settle(rooted, over) { return Ok(None); }", ""),
            ("the birth behind an edge is settled in the child's register before the edge goes",
             "settle_birth(rooted, over) else { return Ok(false) };\n        lineage.decide(next);",
             "settle_birth(rooted, over) else { return Ok(false) };"),
            ("only the deadline of its edge refuses a birth, and never that of a declared loss",
             "witnessed_lower.is_some_and(|lower| edge.is_expired_birth(lower))", "true"),
            ("only the deadline of its edge refuses a birth, and never that of a declared loss", "attempt_over(edge.loss,", "attempt_over(false,"),
            ("a birth is recorded only where no refusal came first",
             "if lineage.birth_refused() { return Err(unlinked()); }\n        if lineage.born_of", "if lineage.born_of"),
            ("an attempt is born only once the register of its child says so after the put",
             "rtdb_unit_store::lineage::confirm_birth(store, child).await).await?;", "Ok(())).await?;"),
            # The mark of the child's disposal refuses the put too, and the attempt then takes its birth record back.
            ("an attempt is born only once the register of its child says so after the put",
             "ADMISSION_CLOSED, rtdb_unit_contract::errors::CLAIMS_CLOSED]", "ADMISSION_CLOSED]"),
            ("a stored birth object is reported only after the register of its child confirms it",
             "    rtdb_unit_store::lineage::confirm_birth(store, child).await?;\n    Ok(Some(birth))", "    Ok(Some(birth))"),
            ("the register of an admitted child says which root its reference names, and takes no second one",
             "borrowed: self.born_of.and_then(|born| born.born_on.borrowed)", "borrowed: None"),
            ("the register of an admitted child says which root its reference names, and takes no second one",
             "lineage.born_of.is_some_and(|recorded| recorded.is_birth(born))", "lineage.born_of.is_some()"),
            ("a birth retry compares the recorded source and borrowed root even when its witness time changes",
             "born_on == other.born_on", "true"),
            ("a birth records the root that it has its rows from and the catalog that it borrows",
             "digest: fork.catalog_root().digest })\n", "digest: fork.root })\n"),
            ("a birth reference goes only where the child's own register lets it go",
             "recorded.membership().settles_reference(owned, founded)", "true"),
            ("a birth reference goes only where the child's own register lets it go",
             "recorded.born_of.is_none() && is_founder(store, child).await?;", "recorded.born_of.is_none();"),
            ("an archived opening selects its birth flag and the exact batch bounds",
             "seal.last.0, index, birth.is_some(),", "seal.last.0, index, false,"),
            ("a birth can only occupy the first singleton of its segment",
             " || (birth && last != base)", ""),
            ('the log is given up only through a position that its archive accounts for',
             'AccountedHistory::read(store, &options.domain, options.database, through).await?', 'AccountedHistory::read(store, &options.domain, options.database, Lsn(0)).await?'),
            ('the log is given up only through a position that its archive accounts for',
             'if !evidence_step::trim_owner(basis.cursor().database().uuid().as_u128(), options.database.as_u128()) { return Err(invalid_evidence()); }\n'
             '        let store', 'let store'),
            ("archive retirement applies to birth packs", retired,
             "manifest.packs[..manifest.seek(floor)].iter().filter(|pack| !pack.birth).map(|pack| self.key(pack.range))"),
            ("disposal sweeps the archive under the tombstone, after every leased swap claim of it is closed", "claims.iter().any(leased_swap_claim).then_some(key)",
             "false.then_some(key)"),
            ("orphan collection uses the committed archive floor or disposal", "probe_upload(expired.contains(*key), disposed,",
             "probe_upload(false, disposed,"),
            ("orphan collection uses the committed archive floor or disposal",
             "let archive_floor = archive_floor_bound(seen).unwrap_or(Lsn(0));",
             "let archive_floor = Lsn(u64::MAX);"),
            ("orphan collection uses the committed archive floor or disposal",
             "let evidence = if expired.contains(key) { &expired_claims } else { &claims };", "let evidence = &claims;"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

    def test_absence_cannot_ignore_existing_roots_or_a_loss_release(self):
        guard = "lineage::has_root(store, db_id).await? || records.has_final_retirement(db_id).await?"
        self.check_rejected_replacements(
            "disposal-tombstone", "absence checks the tombstone, the open root names and the loss release",
            guard, ("lineage::has_root(store, db_id).await?", "records.has_final_retirement(db_id).await?"),
        )

    def test_erasure_rejects_stale_or_misdirected_page_edits(self):
        leaf = "patch_w50_step::resolve_leaf(site.original, page, overlay)"
        compare = "edit_step::successor_step(landed, keyring.successors(leaf).eq(over.iter()))"
        for law, original, replacements in (
            ("the patch writes only the resolved leaf and reuses an existing edit to that leaf",
             leaf, ("patch_w50_step::resolve_leaf(site.original, page, None)",)),
            ("the slot lock cannot refresh the generation and installed successors precede conflict refusal",
             compare, ("edit_step::successor_step(landed, true)",
                       "edit_step::successor_step(landed, !keyring.successors(leaf).eq(over.iter()))")),
            ("the expected leaf links are the primary's and exclude links visible in the selected view",
             "if over.iter().any(|successor| follows.contains(&successor.scope)) {", ("if false {",)),
            ("the collector and audit resolve the primary's view", "read: ChainRead::Primary,",
             ("read: ChainRead::Serving(KeyringRead::Leased),", "read: ChainRead::Serving(KeyringRead::Fresh),")),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_erasure_follows_each_page_and_protects_shared_objects(self):
        follow = "Some(next) => at = patch_page(&next)?,"
        puncture = "puncture(scope, &leaf.object, BTreeSet::from([leaf.page]), false)"
        for law, original, changed in (
            ("the view follows every page through its last applicable successor", follow, "Some(_) => break,"),
            ("data leaf punctures share the successor edit and respect outside reach",
             puncture, "Some(LeafPuncture::page(leaf.page))"),
            ("none cannot cancel the accumulated puncture",
             "(None, other) | (other, None) => other,",
             "(None, _) | (_, None) => None,"),
            ("lost reached pages are refused unless the view already overlays them",
             ".filter(|page| swap_step::patch_original_page(reached_pages.contains(page), overlay.contains_key(page)))",
             ".filter(|page| swap_step::patch_original_page(!reached_pages.contains(page), overlay.contains_key(page)))"),
            ("collection traverses the primary's page patches and replacement metadata", "PatchKind::Pages => self.pending.push(patch),",
             "PatchKind::Pages => (),"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))

    def test_puncture_judgement_uses_both_keeper_bounds(self):
        witness = "let witness = sample.map(|now| Witness { lower: now.lower(), upper: now.upper() });"
        self.check_rejected_replacements(
            "page-successors", "puncture judgement classifies the keeper interval in the reclaim kernel",
            witness, (witness.replace("lower: now.lower()", "lower: now.upper()"),),
        )

    def test_erasure_metadata_covers_only_the_patched_blocks_and_dropped_objects(self):
        patched = "let digests = blocks.iter().map(|(block, (_, digest))| (*block, *digest));"
        sketches = "file.write_slot_overlay(&directory, &point.directory, &bytes, &mut sink, memory)"
        drops = "file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().map_or(OwnerView::Stored, |record| record.typed_owner_view()) == replaced_view)"
        for law, original, replacements in (
            ("metadata adopts the patched block digests without reusing sketches",
             patched, ("let digests = std::iter::empty();",)),
            ("metadata adopts the patched block digests without reusing sketches",
             sketches, (sketches.replace("&mut sink", "old_sketches"), sketches.replace("&bytes,", "&[],"))),
            ("metadata adopts the patched block digests without reusing sketches",
             ("let mut sink = rtdb_ipc::ArrowFileBuffer::new(memory)?;\n"
              "    let digests"), (("let mut sink = previous_sketches;\n"
                                                                                  "    let digests"),)),
            ("the patch rebuilds metadata over the same blocks and stores only the replacing file",
             "Replacement { file: replacement, overlay }", ("Replacement { file: unfollowed, overlay }",)),
            ("a view replaces metadata and run index from each metadata patch without a dropped list",
             "replaced.run_index = patch.run_index;", ("replaced.artefacts.clear();",)),
            ("a view replaces metadata and run index from each metadata patch without a dropped list",
             "replaced.sections = patch.sections;", ("", "replaced.sections.clear();")),
            ("each metadata successor advances the overlay for the same data object",
             "step::overlay_after(patch_overlay, patch.overlay, patch.file.data.is_some())",
             ("patch_overlay", "step::overlay_after(patch_overlay, patch.overlay, false)")),
            ("the final metadata owns its artefacts and the resolved overlay applies only to its data",
             "step::attach_overlay(overlay.len())", ("true", "false")),
            ("the final metadata owns its artefacts and the resolved overlay applies only to its data",
             "record.typed_owner_view() == view", ("true",)),
            ("the final metadata owns its artefacts and the resolved overlay applies only to its data",
             "None => self.overlay(&key, seal, pages, read).await?,", ("None => BTreeMap::new(),",)),
            ("a leased successor requires the whole file to be read fresh",
             "self.follow_with(file, ChainRead::Serving(KeyringRead::Fresh)).await?", ("followed",)),
            ("unsealed replacement metadata cannot terminate a valid chain",
             "if metadata.is_none() { return Err(corrupt(format!", ("if false { return Err(corrupt(format!",)),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             drops, ("std::iter::empty()", "file.artefacts.iter()")),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             "content_step::own_patch(issuer.as_u128(), author)", ("true",)),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             "condemned_by(&successor.patch).map(|(by, _)| by.as_u128())", ("Some(issuer.as_u128())",)),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             "content_step::prior_data(next.is_some(), data.as_ref())",
             ("content_step::prior_data(false, data.as_ref())", "content_step::prior_data(next.is_some(), next.as_ref())")),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             "replaced.objects.extend(prior.cloned());", ("",)),
            ("the metadata audit walks every link the primary holds and checks catalog derived objects over the replaced view",
             "pending.extend(sealed_object(patch.file.metadata.as_ref())?.map(|(key, seal, _)| (key, seal, next.or_else(|| data.clone()), next_sections)));", ("",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_old_artefacts_cannot_escape_the_mark_or_the_union_of_subtree_views(self):
        final_check = "Told::Overtaken(self.writer.database.ledger_overtaken(descent, &self.judged()?.planned).await?)"
        for law, original, replacements in (
            ("one confirmed head supplies the builder view and its planned ledger mark",
             "                    seat.confirmed_head(read)\n",
             ("                    seat.confirmed_head(read).map(|(head, _)| (head, mark_after_build))\n",)),
            ("the final check reads the whole lineage including declared loss links",
             "let chain = self.chain_of(descent).await?;\n        rtdb_erase_ledger::erase_ledger::overtaken",
             ("let chain = [self.options.database];\n        rtdb_erase_ledger::erase_ledger::overtaken",)),
            ("the final check reads the whole lineage including declared loss links",
             "&self.options.domain, self.options.masking_marks.as_ref(), &chain, planned,",
             ("&self.options.domain, None, &chain, planned,",)),
            ("only fresh punctured leaves without a successor are lost",
             "self.keyring.is_punctured(self.leaf(*page)) && self.successors(*page).next().is_none()",
             ("self.keyring.is_punctured(self.leaf(*page))",)),
            ("only fresh punctured leaves without a successor are lost",
             "let keyring = self.home()?.read_primary(seal.lineage, &keyring_name(seal.keyring)).await",
             ("let keyring = self.home()?.read(seal.lineage, &keyring_name(seal.keyring)).await",)),
            ("the domain's lineage chain is the maintenance chain over the domain store",
             "rtdb_maintenance::jobs::lineage_chain(self.options.domain_objects.as_ref(), self.options.database, descent).await",
             ("Ok(vec![self.options.database])", "rtdb_maintenance::jobs::lineage_chain(self.store.as_ref(), self.options.database, descent).await")),
            ("a lineage chain follows every declared loss link",
             "rtdb_unit_store::lineage::chain_of(store, db_id, descent).await",
             ("Ok(vec![db_id])", "rtdb_unit_store::lineage::chain_of(store, db_id, rtdb_unit_store::lineage::Descent::unfolded(Vec::new())).await")),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "Loss::Broken => return Err(unrecorded()),", ("Loss::Broken => {}",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "ancestors.iter().map(|&ancestor| (ancestor, true))", ("ancestors.iter().map(|&ancestor| (ancestor, false))",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "pending.push((child, true));", ("",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "at + 1 < descent.ancestors.len()", ("false",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "Some(Visit::Pending(check)) => (None, Some(check)),", ("Some(Visit::Pending(_)) => (None, None),",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "Some(descent) => descent.require(store, from, &own).await?,", ("Some(_) => {}",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "None if needed => BirthCheck::above(false).require(store, from, &own).await?,", ("",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "Word::Above => chain::is_born_above(ancestors, origin == Some(Origin::Founder), abroad),", ("Word::Above => false,",)),
            ("a chain walks from the database and every ancestor, refuses a lost register, and is the closure of the links",
             "let recorded = own.born_of.is_some() || own.unlinked;", ("let recorded = true;",)),
            ("a fold tells of its ancestors and of the loss it succeeds",
             "self.succeeds_loss().map(uuid::Uuid::from_bytes),", ("None,",)),
            ("an erase pass refuses a relative whose register lost its birth",
             "lineage::require_recorded(store, root).await?;", ("",)),
            ("an erase pass refuses a relative whose register lost its birth",
             "lineage::Descent::folded(ancestors, own.succeeds_loss().map(Uuid::from_bytes))", ("lineage::Descent::folded(ancestors, None)",)),
            ("successor retries exclude prior delivery doubt",
             "moved.prior_use_unknown(), rebuilds, MOVED_REBUILDS", ("false, rebuilds, MOVED_REBUILDS",)),
            ("a review of frames reads each database's birth record",
             "rtdb_unit_store::lineage::recorded_links(store, seeds)", ("rtdb_unit_store::lineage::loss_links(store, seeds)",)),
            ("a publication stamps the record with the held planning mark before releasing both to the writer",
             "record.planned_under(&planned.0)?", ("record",)),
            ("a publication stamps the record with the held planning mark before releasing both to the writer",
             "(self.record, self.planned)", ("(self.record, LedgerMark::default())",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "self.writer.database.flush_read().publishable(files).await?",
             ("files.outlasting(-1)",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "claim_log_tail(database.options.database, Lsn(at), &self.judged()?.keys)",
             ("claim_log_tail(database.options.database, Lsn(at + 1), &self.judged()?.keys)", "claim_log_tail(database.options.database, Lsn(at), &[])")),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             final_check, (final_check.replace(".await?)", ".await? && later.await?)"), "Told::Overtaken(false)")),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "request.witnessing_erase(erase)?", ("request",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "let keys = published_keys(&record)?;", ("let keys = Vec::new();",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "InStore::find(self.store.as_ref(), &self.memory, &record).await", ("Ok::<_, Anomaly>(InStore::default())",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "        database.seat.phase.ready_mut().ok_or_else(no_writer)?.transactions.rebase(resident)?;",
             ("        later.await?;\n        database.seat.phase.ready_mut().ok_or_else(no_writer)?.transactions.rebase(resident)?;",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "public::MISSING_OBJECT) => return Ok(false),", ("public::MISSING_OBJECT) => return Ok(true),",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             "Told::Judged { applied: decision == Decision::Applied,", ("Told::Judged { applied: true,",)),
            ("each refusal of a derived publication is told as what it was",
             'derived_run::Refusal::Late => rtdb_maintenance::late_publication(),', ('derived_run::Refusal::Late => misplaced_derived_step(),',)),
            ("each refusal of a derived publication is told as what it was",
             'if decision == Decision::Applied {', ('if decision != Decision::Applied {',)),
            ("the prepared verdict needs the same predecessor and current horizon",
             "flush_step::publication_epoch(self.epoch.epoch.0, epoch.epoch.0)", ("flush_step::publication_epoch(epoch.epoch.0, epoch.epoch.0)",)),
            ("the prepared verdict needs the same predecessor and current horizon",
             "keeps_judgement(exact, horizon.0, compaction_horizon.0)", ("exact", "horizon.0 == compaction_horizon.0")),
            ("the prepared verdict needs the same predecessor and current horizon",
             "self.catalog.ptr_eq(&Arc::downgrade(head.catalog()))", ("true",)),
            ("the prepared verdict needs the same predecessor and current horizon",
             'if publication_step::must_reprepare(exact, matches!(self.dependency, PublicationDependency::OrderedSections)) {', ('if false {',)),
            ("a clean read can skip only without a held derived object",
             "swap_w50_step::check_sections(no_data, routed) && erased.held(descriptor, reached)?.is_empty()",
             ("swap_w50_step::check_sections(no_data, routed)", "no_data && erased.held(descriptor, reached)?.is_empty()", "true")),
            ("the audit fails when the overlaid view still carries a stale derived artefact",
             "held.extend(erased.held_artefacts(table, descriptor).await?);", ("",)),
            ("the writer overrides every artefact mark and missing marks count as old",
             "artefact.planned = Some(planned.clone());", ("artefact.planned.get_or_insert(planned.clone());",)),
            ("the writer overrides every artefact mark and missing marks count as old",
             "newest.is_none_or(|newest| newest < position)", ("newest.is_some_and(|newest| newest < position)",)),
            ("the shared view patch carries the union of artefacts from all subtree members",
             "let carried = self.carried(&reading, tables).await?;", ("let carried = self.carried(&reading[..1], tables).await?;",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_a_failed_erase_pages_when_in_margin_or_unreadable_without_changing_its_error(self):
        for original, replacements in (
            ("            Err(error) => {\n                self.resume_after_failure(issuer, &mut pass).await;", ("            Err(error) if !error.is(&rtdb_reclaim::physical::ERASURE_INCIDENT.kind) => {\n                self.resume_after_failure(issuer, &mut pass).await;",)),
            ("if reason == Some(rtdb_reclaim::physical::ERASURE_INCIDENT.name) { continue; }", ("if reason.is_some() { continue; }",)),
            ("code: reason.unwrap_or(error.code.name).to_owned()", ("code: error.code.name.to_owned()",)),
            ("let owed = pass.into_iter().filter_map(|(at, state)| state.outstanding(at));",
             ("let owed = pass.into_iter().take(1);",)),
            ("Some(by) => Some(within_margin(&self.time, by).await),\n            None => None,",
             ("Some(_) => Some(true),\n            None => None,", "Some(by) => Some(within_margin(&self.time, by).await),\n            None => Some(false),")),
            ("if !erasure_w29_step::pages(near) { return; }", ("if near != Some(true) { return; }",)),
            ("self.page_failed_pass(issuer, pass, &error).await;\n                Err(error)", ("self.page_failed_pass(issuer, pass, &error).await;\n                Ok(BTreeMap::new())",)),
        ):
            self.check_rejected_replacements(
                "page-successors", "the incident path checks every owed deadline, gives each erase its own reason and returns the original error",
                original, replacements,
            )

    def test_a_failed_erase_retains_prior_unresolved_current_and_later_positions(self):
        law = "a refused pass offers every unread position independent recovery without issuing later patches"
        for original, changed in (
            ("for (&position, state) in pass {", "for (&position, state) in pass.iter_mut().take(1) {"),
            ("if self.settle_archived(&receipt, 0).await? {", "if true {"),
            ("self.settle_recovery(issuer, position).await?;", "state.finish();"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))
        law = "a failing pass retains previous unresolved erases and every unprocessed position"
        for original, changed in (
            ("positions.into_iter().map(|at| (at, PassState::Unread))", "positions.into_iter().skip(1)"),
            ("let (entry, subjects) = erase_ledger::subjects(self.storage.store().as_ref(), domain, issuer, position).await?;\n        *state = PassState::Loaded(entry.erase_by);",
             "*state = PassState::Complete;"),
            ("in inventory.iter_mut() {", "in inventory.iter_mut().take(1) {"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))
        law = "the final owed set retains failed, unfinished, recovery, retirement and staging work"
        for reason in ("failed", "unfinished", "behind", "retired_pending", "staged_pending"):
            self.check_rejected_replacements("page-successors", law, f"{reason}.push(position);", ("",),
                                             occurrences=2 if reason == "behind" else 1)
        self.check_rejected_replacements(
            "page-successors", law, "type PassState = pass_state::PassState<Timestamp, &'static str>;",
            ("type PassState = Option<Timestamp>;",),
        )
        self.check_rejected_replacements(
            "page-successors", law, "if settled_one && rtdb_effects::act::stops() { break; }", ("if rtdb_effects::act::stops() { break; }",),
        )

    def test_absence_cannot_end_erasure_work(self):
        for law, original, changed in (
            ("a parent drops a child hold only on that child's settled receipt",
             "if !records.release_disposed_child(parent, child, self.storage.object_retirement()).await? { pending += 1; }",
             "lineage::release_disposing_child(store, parent, child).await?;"),
            ("a disposing child leaves the family only on its settled receipt",
             "        if self.finish_disposal(child, retirement).await?.is_none() { return Ok(false); }\n", ""),
            ("a rootless issuer needs its own settled disposal past the lease",
             "disposed.lease_deadline.judge(time.observe().await?) == rtdb_reclaim_ledger::deadline::Verdict::Past", "true"),
            ("a missing entry alone cannot settle a member review",
             "CollectionRecords::new(store).disposal_settled(issuer).await?", "records.disposal_settled(member).await?"),
        ):
            self.check_rejected_replacements("erase-retirement", law, original, (changed,))

    def test_an_erase_is_settled_only_once_every_recorded_keyring_settles_in_both_regions(self):
        law = "the two leading slots are drawn from this and the preceding wrapping turn"
        self.check_rejected_replacements("page-successors", law, "    let prior = (turn.wrapping_sub(1) % width", ("    let prior = (turn % width",))
        self.check_rejected_replacements("page-successors", law, "if prior == 0 { current } else { prior }", ("prior",))
        law = "every ring confirms after the entire cohort closes"
        for original, changed in (
            ("if !floors.keys().eq(self.keyrings.iter()) {", "if false {"),
            ("for pair in floors.chunks(2) {", "for pair in floors.chunks(2).take(1) {"),
            ("prioritize_review(&mut floors, turn);", ""),
            ("bijection_effects::join_all(closes).await", "futures::future::try_join_all(closes).await?"),
            ("Ok(Some(closure)) => receipts.push(closure),", "Ok(Some(_)) => (),"),
            ("if !closing_step::closure_barrier(floors.len(), receipts.len(), failure)? { return Ok(false); }", ""),
            ("closing_step::closure_barrier(floors.len(), receipts.len(), failure)?", "closing_step::closure_barrier(floors.len(), floors.len(), failure)?"),
            ("closing_step::closure_barrier(floors.len(), receipts.len(), failure)?", "closing_step::closure_barrier(floors.len(), receipts.len(), None)?"),
            ("Ok(None) => {}", "Ok(None) => return Ok(false),"),
            ("for closure in receipts {", "for closure in receipts.into_iter().take(1) {"),
            ("store.keys().confirm_swaps(&closure).await", "Ok(true)"),
            ("confirmed = closing_step::with(confirmed, current);", "confirmed = current;"),
            ("confirmed = closing_step::with(confirmed, current);", "confirmed = closing_step::with(current, confirmed);"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))
        law = "only successful confirmation counts and missing keyrings refuse"
        self.check_rejected_replacements("page-successors", law, "Self::closure_result(ring, result)?.is_some()", ("true",))
        self.check_rejected_replacements("page-successors", law,
                                         ("Err(error) if swap_answer::leaves_closure_owed(home_refusal(&error)) => Ok(None),\n"
                                          "            Err(error) => Err(keyring_error(ring, error)),"), (("Err(error) if swap_answer::leaves_closure_owed(home_refusal(&error)) => Ok(None),\n"
                                                                                                            "            Err(_) => Ok(None),"),))
        law = "closing and confirmation bind the same keyring path and generation"
        self.check_rejected_replacements(
            "page-successors", law,
            "let held = self.lineages.home().commit(&path(lineage, name), Change::Keep).await?.held;",
            ("let held = self.lineages.home().commit(&other, Change::Keep).await?.held;",),
        )
        self.check_rejected_replacements(
            "page-successors", law,
            "commit_step::floor_step(through.get(), floor, attempt, RETRIES)",
            ("commit_step::floor_step(1, floor, attempt, RETRIES)",),
        )
        for original, replacements in (
            ("!evidence.settle_keyrings(self.storage.units(), turn).await?", ("false",)),
            ("after_key_lease(self.time.observe().await?)", ("after(now, L_KEY)",)),
        ):
            self.check_rejected_replacements(
                "page-successors", "recovery fences all attempts before the regional walk and samples the reader deadline afterwards",
                original, replacements,
            )

    def test_cross_ring_publication_precedes_retirement_and_audit(self):
        for law, original, changed in (
            ("metadata dependency names come from a digest matched published descriptor",
             "patch_step::readback(self.key, self.digest, rtdb_store::sha256(&bytes), bytes)",
             "patch_step::readback(self.key, self.digest, self.digest, bytes)"),
            ("metadata dependency names come from a digest matched published descriptor",
             "WrittenMetadata::from_bytes(record_key, &record)", "WrittenMetadata::from_bytes(record_key, &[])"),
            ("readback precedes registration and a serving only publisher must follow before retirement",
             "replacements.insert(record.clone(), dependencies)", "replacements.insert(metadata.clone(), dependencies)"),
            ("readback precedes registration and a serving only publisher must follow before retirement",
             "published.successor(&record, 0)", "published.successor(&metadata, 0)"),
            ("a merged link publishes before its deferred puncture and consumes its record once",
             "written.remove(&key)", "written.get(&key)"),
            ("a merged link publishes before its deferred puncture and consumes its record once",
             "puncture.take()", "puncture.clone()"),
            ("readback precedes registration and a serving only publisher must follow before retirement",
             "if swap_step::requires_publisher(after_metadata.len(), swap.dependencies.len()) {\n                    self.require_publisher(ring).await?;", "if false {"),
            ("unknown sends retain even shared dependencies and stop the ordered walk",
             "fate(landed_objects.contains(&claim.object), ambiguous_objects.contains(&claim.object))",
             "fate(landed_objects.contains(&claim.object), false)"),
            ("unknown sends retain even shared dependencies and stop the ordered walk",
             "uploads.release_landed(landed, ambiguous_objects)", "uploads.release_landed(landed, &BTreeSet::new())"),
            ("incomplete recovery withholds audit and settlement",
             "report.outcomes.insert(position, outcome);\n            return Ok(false);", "state.finish();"),
            ("recovery fences all attempts before the regional walk and samples the reader deadline afterwards",
             "current.keyrings_digest() == evidence.keyrings_digest()", "true"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))

    def test_a_lost_compare_cannot_restore_an_old_erase_generation(self):
        law = "each new base checks the fixed generation and submits only a guarded swap"
        for original, replacement in (
            ("commit_step::swap_closed(generation, closed_through)", "false"),
            ("doubt.check_base(current.closed_through, mutation, attempt)?", "doubt.check_base(0, mutation, attempt)?"),
            ("Some(sealed) => (Change::Replace { base: stored, payload: sealed }, sealed),", "Some(sealed) => (Change::Create(sealed), sealed),"),
            ("if commit_step::wait_before_retry(attempt, RETRIES) {\n                self.back_off(attempt)", "if true {\n                self.back_off(attempt)"),
            ("Unanswered::Unsettled => return Err(Error::Unsettled(doubt.reason.clone())),", "Unanswered::Unsettled => {},"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (replacement,))

    def test_lapsed_erase_claims_need_the_fence_before_negative_reach(self):
        law = "orphan collection witnesses before inventory and fences before fresh family reach"
        self.check_rejected_replacements("page-successors", law,
                                         "if evidence.close_swaps(self.storage.units(), lower).await? {", ("if true {",))
        self.check_rejected_replacements("page-successors", law,
                                         "swap_claim_closed(claim, &closed)", ("true",))

    def test_a_keyring_retired_only_in_the_serving_region_fails_the_collection_pass(self):
        for original, replacements in (
            ("require_regional_collection(ring, KeyringCollection::UploadClaim, keys.settle(ring).await?)?;",
             ("require_regional_collection(ring, KeyringCollection::UploadClaim, KeyringRegions::Retired)?;",)),
            ("(_, KeyringRegions::Behind) => Err(StorageError::KeyHomeBusy {",
             ("(_, KeyringRegions::Behind) => Ok(()), _ if false => Err(StorageError::KeyHomeBusy {",)),
            ("(_, KeyringRegions::Absent) => Err(StorageError::UnitKeyMissing",
             ("(_, KeyringRegions::Absent) => Ok(()), _ if false => Err(StorageError::UnitKeyMissing",)),
            ("require_regional_collection(ring, KeyringCollection::UploadClaim, keys.settle(ring).await?)?;",
             ("require_regional_collection(ring, KeyringCollection::UploadClaim, KeyringRegions::Live)?;",)),
        ):
            self.check_rejected_replacements(
                "reverse-birth", "a keyring the serving region holds retired is destroying until settle finds its tombstone in both regions",
                original, replacements,
            )
        law = "puncture_retired aborts on unreadable keyring, claim or head evidence before retiring a keyring"
        for original, mutant in (
            ("recorded, has_other_claims, late.len()", "recorded, false, late.len()"),
            ("let mut recorded = false;", "let mut recorded = true;"),
            ("recorded = true;\n                leases.prepare(self, scopes).await?;", "leases.prepare(self, scopes).await?;"),
            ("let answered = claims.answered();", "let answered = Observed::now();"),
            ("RingClaims::read(false, claims_answered)", "RingClaims::read(false, Observed::now())"),
            ("let Some(inventory) = keys.inventory(ring).await? else {", "let Some(inventory) = None else {"),
            ("if let Puncture::Recorded(seal) = puncture {", "if false {"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (mutant,))
        self.check_rejected_replacements("reverse-birth", law, "other_rings.contains(&ring), claims_answered", (("collection.claims(db).await?.into_values().flatten().any(|claim| claim.ring == Some(ring)), claims_answered"),))

    def test_retirement_evidence_precedes_mutation_and_claim_release(self):
        self.check_rejected_replacements(
            "reverse-birth", "puncture_then_delete aborts on unreadable unshared or puncture evidence before deleting",
            "CollectionRecords::new(self.storage.store().as_ref()).witness_retirement(db, scopes, &self.time).await?;",
            ("",),
        )
        opening = "    pub async fn request_trim(&self, basis: &TrimBasis, accounted: &AccountedHistory) -> Result<LogRetirement> {\n"
        self.check_forbidden_replacements(
            "keyring-lease", "no RTDB crate takes a segment key", opening,
            (opening + "        let _ = self.segment_keys.get(&self.db, SegmentId(0)).await;\n",))
        self.check_rejected_replacements(
            "keyring-lease", "each retirement boundary uses a fresh witnessed deadline",
            "let lease_deadline = crate::deadline::Deadline::after_key_lease(now)?;",
            ("let lease_deadline = old;",),
        )
        for law, original, mutant in (
            ("retirement remembers only successful witnessed scope writes",
             "Self::write(owner, self.db, &missing).await?;", "let _ = Self::write(owner, self.db, &missing).await;"),
            ("retirement remembers only successful witnessed scope writes",
             "Self::write(owner, self.db, &self.recorded).await", "Ok(())"),
            ("claim release follows refresh and leaves each claim whose keyring may still open the object",
             "if settled.len() != claims.len() || ", "if "),
            ("claim release follows refresh and leaves each claim whose keyring may still open the object",
             "leases.finish(self).await?;\n        self.release_retired(db, releases, &result).await?;", "self.release_retired(db, releases, &result).await?;"),
            ("claim release follows refresh and leaves each claim whose keyring may still open the object",
             "collection_w50_step::release_ring(retired.contains(&ring), unopened.contains(&(ring, claim.object.clone())))", "true"),
            ("claim release follows refresh and leaves each claim whose keyring may still open the object",
             "                require_claims_of(gone.object(), claims)?;\n", ""),
            ("retirement settlement prepares before deleting a sealed object",
             "batch.leases.prepare(self, &[lease_scope]).await?;", ""),
            ("orphan collection hands every claim to the retirement batch",
             "batch.orphan(Release::Missing(claims_of_key), &scopes);", ""),
        ):
            self.check_rejected_replacements("keyring-lease", law, original, (mutant,))
        self.check_rejected_replacements(
            "reverse-birth", "retirement punctures only after the keyring reach check returns",
            "self.unshared(family, db, pending).await?", ("pending",),
        )

    def test_the_keyring_cannot_ignore_nearest_scope_order_on_a_page(self):
        order = "lineage.iter().find_map(|database| {"
        self.check_rejected_replacements(
            "page-successors", "the keyring takes the first matching scope from the reader's lineage",
            order, (order.replace(".iter().find_map", ".iter().rev().find_map"),),
        )
        self.check_rejected_replacements(
            "page-successors", "the keyring takes the first matching scope from the reader's lineage",
            "u128::from_be_bytes(*database)", ("u128::from_be_bytes(successor.scope)",),
        )

    def test_a_leaf_replacement_cannot_erase_siblings_or_skip_validation(self):
        law = "replacement removes only the named leaf and validates the whole incoming set"
        self.check_rejected_replacements(
            "page-successors", law, "keyring.successors.remove(&leaf);", ("keyring.successors.clear();",),
        )
        self.check_rejected_replacements(
            "page-successors", law, "next.iter().enumerate().find_map", ("next.iter().take(1).enumerate().find_map",),
        )
        self.check_rejected_replacements(
            "page-successors", law, "next.iter().take(count).cloned().collect()", ("next.clone()",),
        )
        self.check_rejected_replacements(
            "page-successors", law, "rotation_step::replacement(next.len(), bad)", ("rotation_step::replacement(next.len(), None)",),
        )
        self.check_rejected_replacements(
            "page-successors", "one successor is inserted only with a valid leaf and patch",
            "rotation_step::admit_one(successor.patch.len())", ("rotation_step::admit_one(1)",),
        )

    def test_an_invalid_leaf_does_not_count_as_punctured(self):
        self.check_rejected_replacements(
            "page-successors", "only a missing cover punctures a valid leaf",
            "matches!(error, super::super::LeafError::Punctured)", ("true",),
        )

    def test_restored_timers_obey_the_current_head(self):
        for original, replacement in (
            ("HeadFireState::EndDropped => HeadStateDecision::EndDropped,", "HeadFireState::EndDropped => HeadStateDecision::Cold,"),
            ("HeadFireState::EndMoved => HeadStateDecision::EndMoved,", "HeadFireState::EndMoved => HeadStateDecision::Hot,"),
            ("HeadFireState::OtherEnd => HeadStateDecision::OtherEnd,", "HeadFireState::OtherEnd => HeadStateDecision::Hot,"),
            ("Self::head_state_decision(self.classify_head(db).await?)", "HeadStateDecision::Cold"),
            ("DuePurpose::RowExpiry { .. } => self.fire_row_expiry(db).await,",
             "DuePurpose::RowExpiry { .. } => Ok(FireOutcome::Done),"),
            ("Self::classify_maintenance(self.classify_head(db).await?, work)",
             "Self::classify_maintenance(self.classify_head(db).await.unwrap_or(HeadFireState::Hot), work)"),
            ("RowExpiryAction::Superseded => Ok(FireOutcome::Superseded),",
             "RowExpiryAction::Superseded => self.work.maintain(db, &MaintenanceWork::RowExpiry).await,"),
            ("MaintenanceAction::Rerouted => Ok(FireOutcome::Rerouted),", "MaintenanceAction::Rerouted => Ok(FireOutcome::Done),"),
            ("MaintenanceAction::Superseded => Ok(FireOutcome::Superseded),",
             "MaintenanceAction::Superseded => self.work.maintain(db, work).await,"),
        ):
            with self.subTest(original=original):
                self.check_rejected_replacements(
                    "inherited-restore", "restored row expiry and index work use the current head and respect every terminal decision",
                    original, (replacement,),
                )

    def test_cell_refusals_raise_their_owner_declared_codes(self):
        for shell, law, original, replacement in (
            ("predicate-erasure", "delivery judges the recorded deadline on a fresh keeper witness's upper bound and refuses without one",
             "let witnessed = keeper_time.time_window().await;",
             "let witnessed = keeper_time.time_window().await.or_else(|_| Ok(cached));"),
            ("predicate-erasure", "delivery judges the recorded deadline on a fresh keeper witness's upper bound and refuses without one",
             "Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,",
             "Err(error) => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED,"),
            ("suspension", "the cold restore checks suspension against the head it will replace",
             'current.require_not_resuming()?;',
             ''),
            ("suspension", "the cold restore checks suspension against the head it will replace",
             'expected_version: version, target_position: Version(target.position),', 'expected_version: version + 1, target_position: Version(target.position),'),
            ("suspension", "the cold restore checks suspension against the head it will replace",
             'let _turn = tenancy.lock_turn().await;\n        let target = order.target.position;',
             'let target = order.target.position;'),
            ("terminal-successor", "a quarantined Drop preserves its observed revision and ordinary local writers park",
             "    Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD,",
             "    Anomaly::from_code(crate::errors::WRITER_MOVING,"),
            ("terminal-successor", "an unrecorded fork refuses retryably",
             "Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_SUCCESSOR_UNRECORDED, format!(",
             "Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, format!("),
        ):
            with self.subTest(shell=shell, law=law, original=original):
                self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_collection_checks_database_at_decode_and_before_deletion(self):
        self.check_rejected_replacements(
            "collector",
            "an object deleted by collection belongs to the database being collected",
            "if record_database != db {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "collector",
            "an object deleted by collection belongs to the database being collected",
            "if rtdb_unit_contract::unit_name::exclusive_database(key).is_some_and(|owner| owner != db) {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "collector",
            "collection key decode refuses keys of another database",
            'if !key_step::belongs_to_database(parsed.database().as_u128(), expected_database.as_u128()) {\n            return Err(bad_key(key, "collection key belongs to another database"));\n        }',
            (
                'if false {\n            return Err(bad_key(key, "collection key belongs to another database"));\n        }',
                "",
            ),
        )

    def test_erase_progress_refuses_unknown_fact_kinds_and_fields(self):
        self.check_rejected_replacements(
            "purge-receipt", "authenticated erase progress rejects unknown fact kinds and fields",
            "#[serde(deny_unknown_fields)]\npub enum EraseProgress {",
            ("pub enum EraseProgress {",),
        )

    def test_transferred_objects_preserve_outstanding_retirement_work(self):
        for shell, law in (
            ("shared-reach", "an exact object the same record adds stays out of collection"),
            ("reclaim-wiring", "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner"),
        ):
            self.check_rejected_replacements(
                shell, law, "collection_w50_step::transfer_keeps_record(at.is_some(), reader == db, own_page)",
                ("collection_w50_step::transfer_keeps_record(true, reader == db, own_page)",
                 "collection_w50_step::transfer_keeps_record(at.is_some(), false, own_page)",
                 "collection_w50_step::transfer_keeps_record(at.is_some(), reader == db, false)", "true"),
            )
            self.check_rejected_replacements(
                shell, law, "key.as_str().starts_with(page_directory(database_id(db))?.as_str())",
                ("key.as_str().starts_with(page_directory(database_id(reader))?.as_str())",),
            )
            self.check_rejected_replacements(shell, law, "*left |= keeps_record", ("*left = keeps_record", "*left |= false"))
        self.check_rejected_replacements(
            "reclaim-wiring", "no file goes before the object of a released root",
            "*left |= keeps_record", ("*left = keeps_record",),
        )

    def test_reclaim_wiring_decides_every_removal_in_the_kernel_over_projected_coverage(self):
        shell = "reclaim-wiring"
        self.check_rejected_replacements(
            shell, "admission and sweep evidence are read from storage",
            "has_pending_child_edit: manifest.has_pending_child_edit(),",
            ("has_pending_child_edit: false,", "has_pending_child_edit: manifest.has_live_children(),"),
        )
        for law, original, replacement in (
            ("admission and sweep evidence are read from storage",
             "step::inventory_empty(self.objects_and_claims.len(), self.progress.len(), self.ledger.len())",
             "step::inventory_empty(self.objects_and_claims.len(), 0, self.ledger.len())"),
            ("admission and sweep evidence are read from storage",
             "for key in admitted.into_iter().chain(stored) {", "for key in stored {"),
            ("every production removal decides through decide_object_removal over the projected coverage",
             ("Ok(decision) => return Ok(decision),\n"
              "                Err(missing) => match self.supply(missing, key).await {"),
             ("Ok(decision) => return Ok(decision),\n"
              "                Err(_) => return Ok(RemovalDecision::Keep(KeepReason::LiveClaim)),\n"
              "                Err(missing) => match self.supply(missing, key).await {")),
            ("every production removal decides through decide_object_removal over the projected coverage",
             "                db, key, self.coverage, retirement_at,", "                db, key, Coverage::Known, retirement_at,"),
            ("missing evidence is read from storage and never decides a reach",
             "Ok(None) => return Ok(Reader::Absent(self.evidence.since().ok_or_else(reach_limit)?)),\n                Err(missing) => match self.supply(missing, key).await {",
             "_ => return Ok(Reader::Absent(self.root_set.since())),"),
            ("retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
             ("RemovalDecision::Delete(_) | RemovalDecision::Keep(KeepReason::LiveClaim) => ProbeDecision::Wait,"),
             "RemovalDecision::Delete(_) | RemovalDecision::Keep(KeepReason::LiveClaim) => ProbeDecision::Transferred { keeps_record: false },"),
            ("retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
             ("            if originals.holds(&key) {\n                left = true;\n                continue;\n            }\n"), ""),
            ("retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
             "if originals.leads_to_unfollowed(&key) {", "if false {"),
            ("retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
             "RemovalDecision::Keep(KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => ProbeDecision::Stop,",
             "RemovalDecision::Keep(KeepReason::UnsettledRetirement) => ProbeDecision::Stop,"),
            ("orphan collection deletes only on the kernel Delete",
             "RemovalDecision::Keep(_) => Ok(None),", "RemovalDecision::Keep(_) => Ok(Some(unneeded)),"),
            ("the disposal sweep deletes only on the kernel Delete",
             "RemovalDecision::Delete(_) | RemovalDecision::Keep(_) => {\n                work.kept = true;\n                work.root_remains |= is_root;\n                return Ok(None);\n            }",
             "RemovalDecision::Delete(_) | RemovalDecision::Keep(_) => {\n                work.kept = true;\n                return Ok(None);\n            }"),
            ("the disposal sweep deletes only on the kernel Delete",
             "RemovalDecision::Delete(unneeded) if pass_step::may_delete_before_roots(is_root, work.root_remains) => unneeded,", "RemovalDecision::Delete(unneeded) => unneeded,"),
            ("each decision reads the database protections and coverage again",
             "let coverage = disposing_coverage(store, storage.domain_name(), reclamation.time.as_ref(), db).await?;",
             "let coverage = Coverage::Known;"),
            ("each decision reads the database protections and coverage again",
             "self.evidence.member_roots.clear();\n", ""),
            ("a member is projected with its birth references both ways before its roots",
             "self.evidence.outgoing_births.insert(member, outgoing.map(|births| births.into_iter()",
             "let _: Listing<Vec<BirthReference>> = (outgoing.map(|births| births.into_iter()"),
            ("a member is projected with its birth references both ways before its roots",
             "self.evidence.incoming_birth.insert(member, BirthReference { database: owner, root });",
             "let _ = (owner, root);"),
            ("birth sharing evidence reads the birth catalog with historical erasure successors",
             ("let reached = self.probes.birth_names(root, key).await?;\n"
              "                self.evidence.birth_historical_objects"), ("let reached = Walked::Whole(self.probes.catalog_contains(root, key).await?);\n"
                                                                             "                self.evidence.birth_historical_objects")),
            ("a swept database forgets its lineage and key series only over certified stored generations",
             "DisposalVerdict::Gone(condemned) => condemned,", "DisposalVerdict::Gone(_) => todo!(),"),
            ("an ended head never raises its archive floor, so cert-compact stays pinned through any retention hold",
             "let Some(root) = seen.parked_root() else { return Ok(seen) };",
             "let Some(root) = seen.root.as_ref() else { return Ok(seen) };"),
            ("an ended head never raises its archive floor, so cert-compact stays pinned through any retention hold",
             "let Some(witnessed) = self.witnessed_lower(db).await else { return Ok(None) };",
             "let Some(witnessed) = self.witnessed_lower(Uuid::nil()).await else { return Ok(None) };"),
            ("disposal projects coverage through the checked end before its tombstone and over what is stored after",
             "let stored = generations.through_end(end);", "let stored = generations.stored();"),
            ("disposal projects coverage through the checked end before its tombstone and over what is stored after",
             "held_from = uncertified::held_from(self.reclamation.time.as_ref(), ended, end, &generations).await?;",
             "held_from = Some(1);"),
            ("disposal projects coverage through the checked end before its tombstone and over what is stored after",
             "held_from.map_or(stored, |first| generations.through_held_end(first, end))",
             "held_from.map_or(stored, |_| generations.through_held_end(1, end))"),
            ("the disposal verdict judges the drop retention hold from the checked ending",
             "DisposalEnd::Dropped { end } => Ok(CheckedEnding::dropped(db, end, ended.retain_until())),",
             "DisposalEnd::Dropped { end } => Ok(CheckedEnding::dropped(db, end, None)),"),
            ("loss release projects coverage through the durable point its checked loss evidence names",
             ".through_loss(Some(lost.end().0), lost.end().0);", ".through_loss(None, lost.end().0);"),
            ("loss release projects coverage through the durable point its checked loss evidence names",
             ".through_loss(Some(lost.end().0), lost.end().0);", ".through_loss(Some(lost.end().0), u64::MAX);"),
            ("a declared loss certifies its range above the durable point as dead, from its checked loss evidence only",
             "let live_through = rtdb_reclaim::kernel_step::loss_live_through(durable, end);", "let live_through = end;"),
            ("a declared loss certifies its range above the durable point as dead, from its checked loss evidence only",
             "            None => LossCoverage { coverage: self.through_end(end), leftover: None },\n", "            None => self.through_loss(Some(0), end),\n"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             "rank_inventory(store, domain, names, cache, db, witnessed, seen, log, codec,",
             "rank_inventory(store, domain, names, cache, db, witnessed, other, log, codec,"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             ".stored() != Coverage::Known {\n        return Ok(0);\n    }", ".stored() != Coverage::Known {}"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             "for superseded in superseded_roots(&ranking).into_iter().chain(damaged) {", "for superseded in every_root(&ranking).into_iter().chain(damaged) {"),
            ("coverage is judged by Certified over the stored roots and the sealed packs",
             "Archive::new(store, domain, database, log).certified_ranges().await?;",
             "Archive::new(store, domain, other, log).certified_ranges().await?;"),
            ("coverage is judged by Certified over the stored roots and the sealed packs",
             "packs.into_iter().map(|(first, last)| (first.0, last.0))",
             "packs.into_iter().map(|(_, last)| (1, last.0))"),
            ("coverage is judged by Certified over the stored roots and the sealed packs",
             "Self(certified::Certified { root: rooted, retired: retired_through,", "Self(certified::Certified { root: rooted, retired: u64::MAX,"),
            ("coverage is judged by Certified over the stored roots and the sealed packs",
             "Coverage::certified(self.0.through_end(end))",
             "Coverage::certified(self.0.stored())"),
            ("the newest readable root gives the position that coverage starts from, and a root that does not open certifies nothing",
             "Ok(ColdRoot::Root(root)) => Some(root.through.0),", "Ok(ColdRoot::Root(_)) => Some(u64::MAX),"),
            ("the newest readable root gives the position that coverage starts from, and a root that does not open certifies nothing",
             "Ok(ColdRoot::Fork(_) | ColdRoot::Empty { .. } | ColdRoot::Imported(_)) | Err(_) => None,",
             "Ok(ColdRoot::Fork(_) | ColdRoot::Empty { .. } | ColdRoot::Imported(_)) => None, Err(_) => Some(u64::MAX),"),
            ("the newest readable root gives the position that coverage starts from, and a root that does not open certifies nothing",
             "    let rooted = newest_rooted(store, database).await?;\n    coverage::disposing(", "    let rooted = None;\n    coverage::disposing("),
            ("coverage is judged by Certified over the stored roots and the sealed packs",
             "Self::from_evidence(rooted, retired_through.0, &generations)", "Self::from_evidence(None, retired_through.0, &generations)"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             "let rooted = super::newest_rooted(store.as_ref(), db).await?;", "let rooted = None;"),
            ("disposal projects coverage through the checked end before its tombstone and over what is stored after",
             "let rooted = super::newest_rooted(store, database).await?;", "let rooted = None;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        for law, original, replacement in (
            ("reclaim propagates errors from both current reach and the birth graph",
             "Counted::ForkPins => evidence.fork_pins.get(&member),",
             "Counted::ForkPins => None,"),
            ("rank_root_objects gives the ranking no end-of-life evidence",
             "(info.key.clone(), info.through.0, mark)", "(info.key.clone(), 0, mark)"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))
        self.check_rejected_replacements(
            "reverse-birth", "an incoming reference follows loss lineage to its catalog owner",
            "|| self.seen.insert(birth.database)", ("|| true", "|| self.seen.insert(self.child)"),
        )
        self.check_rejected_replacements(
            "reverse-birth", "an attempt is born only once the register of its child says so after the put",
            "            require_birth_open(store, child, parent).await?;\n            }\n            return Err(refused);",
            ("            require_birth_open(store, child, parent).await?;\n            }",),
        )
        literal = "no production erasure code constructs Known coverage from a literal"
        for original, replacement in (
            ("            coverage,\n            has_root_objects: generations.newest_root().is_some(),",
             "            coverage: Coverage::Known,\n            has_root_objects: generations.newest_root().is_some(),"),
            ("            coverage,\n            has_root_objects: generations.newest_root().is_some(),",
             "            coverage: rtdb_reclaim::Coverage::Known,\n            has_root_objects: generations.newest_root().is_some(),"),
            ("coverage: Coverage::certified(loss.known),", "coverage: Coverage::Known,"),
            ("Coverage::certified(self.0.stored())", "Coverage::certified(true)"),
        ):
            self.check_forbidden_replacements(shell, literal, original, (replacement,))

    def test_collection_aborts_on_missing_evidence_and_requires_reach_before_delete(self):
        for law, original, replacement in (
            ("root retirement checks the exact cut before probing a candidate",
             "root_objects_step::below_cut(before,", "root_objects_step::below_cut(None,"),
            ("the installed root of a log that has not ended is a recovery basis only at the position and digest of the newest image",
             "is_checkpoint(through.0, newest.through.0, same_root)", "is_checkpoint(through.0, newest.through.0, true)"),
            ("the installed root of a log that has not ended is a recovery basis only at the position and digest of the newest image",
             "is_checkpoint(through.0, newest.through.0, same_root)", "is_checkpoint(newest.through.0, newest.through.0, same_root)"),
            ("the installed root of a log that has not ended is a recovery basis only at the position and digest of the newest image",
             "seen.root.as_ref().filter(|_| !seen.ended())", "seen.root.as_ref()"),
            ("the installed root of a log that has not ended is a recovery basis only at the position and digest of the newest image",
             "names_image(root.cursor().through(), &root.digest(), newest)",
             "names_image(rtdb_storage_encoding::coord::Lsn(newest.through.0), &root.digest(), newest)"),
            ("birth protection includes orphaned references and children whose reference is lost",
             "birth_roots.insert(reference);", ""),
            ("birth protection includes orphaned references and children whose reference is lost",
             "birth_roots.extend(unreferenced_birth_root(store, db, birth).await?);", ""),
            ("only a settled birth or a nonreading reference releases its root",
             "reference_of(refusal, replaced)", "reference_of(Some(true), replaced)"),
            ("only a settled birth or a nonreading reference releases its root",
             "true\n        }\n        Reference::Unread => false,", "false\n        }\n        Reference::Unread => false,"),
            ("only a settled birth or a nonreading reference releases its root",
             " || birth_records::has_birth(store, child).await?", ""),
            ("an unreferenced birth requires its own owner and catalog coordinates",
             "root.owner == db, (root.at, root.digest)", "false, (root.at, root.digest)"),
            ("an unreferenced birth requires its own owner and catalog coordinates",
             "unreferenced_root(replaced, named)", "unreferenced_root(true, named)"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))
        root_law = "root object retirement aborts on missing or unreadable evidence and keeps protected roots"
        for original, replacement in (
            ("let inventory = RootInventory::read(store.as_ref(), db, &registry).await?;",
             "let inventory = RootInventory::read(store.as_ref(), db, &registry).await.unwrap_or_default();"),
            ("let lineage = lineage_protected_roots(store.as_ref(), db).await?;",
             "let Ok(lineage) = lineage_protected_roots(store.as_ref(), db).await else { continue };"),
            ("superseded.unneeded(&claimed, &register_kept, &lineage)", "superseded.unneeded(&claimed, &register_kept, &unread)"),
        ):
            self.check_rejected_replacements("reverse-birth", root_law, original, (replacement,))

        placed_law = "root object loading keeps the place of a missing or corrupt root"
        for original, replacement in (
            ("Listed::Gone(error) => Err(error.unwrap_or_else(|| rtdb_unit_contract::error::Error::MissingObject(key.to_string())).into()),",
             "Listed::Gone(_) => continue,"),
            ("Listed::Open(bytes) => RootObject::stored(db, &key, &bytes).inspect_err(|error| warn_damaged(db, &key, error)),",
             "Listed::Open(bytes) => match RootObject::stored(db, &key, &bytes) { Ok(image) => Ok(image), Err(_) => continue },"),
        ):
            self.check_rejected_replacements("reverse-birth", placed_law, original, (replacement,))
        for original, replacement in (
            ("    if store.name_is_closed(key).await? {\n        tracing::debug!", "    if false {\n        tracing::debug!"),
            ("    let bytes = store.read_object(key, read).await?;\n    if store.name_is_closed(key).await? {",
             "    let closed = store.name_is_closed(key).await?;\n    let bytes = store.read_object(key, read).await?;\n    if closed {"),
        ):
            self.check_rejected_replacements(
                "reverse-birth", "a reader of a listed root asks for its name after it read the object", original, (replacement,))
        for original, replacement in (
            ("        Listed::Gone(_) => Ok(None),\n"
             "        Listed::Unread(error) => Err(error.into()),",
             "        Listed::Gone(_) | Listed::Unread(_) => Ok(None),"),
            ("        Ok(None) => Read::Closed,", "        Ok(None) => Read::Bytes(Bytes::new()),"),
            ("read_open_root(store, key, ObjectRead::Whole).await", "store.read_object(key, ObjectRead::Whole).await.map(Some)"),
        ):
            self.check_rejected_replacements(
                "reverse-birth", "a birth is read only from a root object whose name is open", original, (replacement,))
        ranking_keeps = "root ranking keeps registered, fork-edge, birth-referenced and claimed roots"
        for original in (
            "coord.is_some_and(|(at, digest)| input.roots.live.contains(&(input.database, at, digest)))",
            "coord.is_some_and(|c| input.fork_edge_roots.contains(&c))",
            "coord.is_some_and(|c| input.birth_roots.contains(&c))",
            "input.claimed_keys.contains(&info.key)",
        ):
            self.check_rejected_replacements("reverse-birth", ranking_keeps, original, ("false",))
        for original, replacement in (
            ("roots: cut,", "roots: RootSet::default(),"),
            ("        fork_edge_roots,\n        birth_roots,\n", "        fork_edge_roots: BTreeSet::new(),\n        birth_roots: BTreeSet::new(),\n"),
            ("for superseded in superseded_roots(&ranking).into_iter().chain(damaged) {", "for superseded in every_root(&ranking).into_iter().chain(damaged) {"),
        ):
            self.check_rejected_replacements("reverse-birth", root_law, original, (replacement,))

        self.check_rejected_replacements(
            "reverse-birth",
            "puncture_retired aborts on unreadable keyring, claim or head evidence before retiring a keyring",
            ("StorageError::CorruptUnit { .. }) => Look::Found,\n                Err(error) => return Err(error.into()),"),
            (("StorageError::CorruptUnit { .. }) => Look::Found,\n                Err(_) => Look::Absent,"),),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "puncture_retired aborts on unreadable keyring, claim or head evidence before retiring a keyring",
            "{ self.needs_lost(family, db, &object).await? } else { Look::NotKnown }",
            ("{ Look::Absent } else { Look::NotKnown }", "{ self.needs_lost(family, db, &object).await? } else { Look::Absent }"),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "puncture_retired aborts on unreadable keyring, claim or head evidence before retiring a keyring",
            "needed == Look::Absent && self.storage.units().name_is_closed(&object).await?;",
            ("needed == Look::Absent;",),
        )
        needs_lost = "a lost object keeps its keyring while a root, a fork or a recovery point needs it"
        for original, replacement in (
            ("Reader::Found(_) => false,\n            Reader::Absent(_) => if", "Reader::Found(_) => return Ok(Look::Absent),\n            Reader::Absent(_) => if"),
            ("if self.outlives_points(family, db, object).await? { return Ok(Look::Absent) } else { true }", "return Ok(Look::Absent)"),
        ):
            self.check_rejected_replacements("reverse-birth", needs_lost, original, (replacement,))

        puncture_delete_match = (
            "match self.storage.units().puncture_object(key, seal).await {\n"
            "                Ok(()) => KeyringCollection::PuncturedObjects,\n"
            "                Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => KeyringCollection::RecordedRetirement,\n"
            "                Err(error) => return Err(error.into()),\n"
            "            }"
        )
        for original, replacement in (
            (puncture_delete_match, puncture_delete_match.replace("Err(error) => return Err(error.into()),", "Err(_) => {}")),
            ("Some(seal) => self.unshared(family, db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),",
             "Some(seal) => Some(seal),"),
            ("require_regional_collection(ring, collection, regions)?;",
             "let _ = require_regional_collection(ring, collection, regions);"),
        ):
            self.check_rejected_replacements(
                "reverse-birth",
                "puncture_then_delete aborts on unreadable unshared or puncture evidence before deleting",
                original,
                (replacement,),
            )
        self.check_rejected_replacements(
            "reverse-birth",
            "orphan and disposal puncture wait for the checked keyring alias decision",
            "if let Some(seal) = punctured {\n            batch.leases.prepare(self, scopes).await?;\n            let collection = match self.storage.units().puncture_object",
            ("if let Some(seal) = seal {\n            batch.leases.prepare(self, scopes).await?;\n            let collection = match self.storage.units().puncture_object",),
        )

        current_root_match = (
            "Err(rtdb_unit_contract::error::Error::MissingObject(_)) => return self.missing_root_custody(family, db, key).await,\n"
            "            Err(error) => return Err(error.into()),"
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "current root object read aborts on unreadable storage, and one that does not open is held",
            current_root_match,
            (current_root_match.replace("Err(error) => return Err(error.into()),", "Err(_) => return Ok(false),"),),
        )
        self.check_rejected_replacements(
            "reclaim-wiring",
            "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
            "match family.decide(db, key, at, no_claims, false, readers).await? {",
            ("match family.decide(db, key, at, no_claims, false, readers).await.unwrap_or(RemovalDecision::Keep(KeepReason::LiveClaim)) {",),
        )

    def test_pass_d_reclaim_kernel_removal_ranking_disposal_and_condemned_series(self):
        removal_law = "decide_object_removal deletes only when no kept root reaches the object and aborts on missing evidence"
        reach_check = "let reached = if walk { reach(reach_evidence, database, key, readers)? } else { None };"
        self.check_rejected_replacements(
            "reverse-birth",
            removal_law,
            reach_check,
            (
                "let reached = None;",
                reach_check.replace("reach(reach_evidence, database, key, readers)?", "reach(reach_evidence, database, key, readers).ok().flatten()"),
            ),
        )

        pure_reach_law = "pure reach aborts on missing member roots, root objects, or birth catalog evidence"
        for original, replacement in (
            ("let read_roots = evidence.member_roots.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;",
             "let Some(read_roots) = evidence.member_roots.get(&member) else { return Ok(None); };"),
            ("let objs = self.root_objects.get(root).ok_or(MissingEvidence::RootObjects(*root))?;",
             "let Some(objs) = self.root_objects.get(root) else { continue; };"),
            ("let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;\n        Ok(Walked::new(objs.seen().contains(key), objs.is_gapped().then_some(())).may_hold())",
             "let Some(objs) = self.birth_historical_objects.get(&root) else { return Ok(false); };\n        Ok(Walked::new(objs.seen().contains(key), objs.is_gapped().then_some(())).may_hold())"),
        ):
            self.check_rejected_replacements("reverse-birth", pure_reach_law, original, (replacement,))

        ranking_law = "rank_root_objects gives the ranking no end-of-life evidence"
        for original, replacement in (
            ("(info.key.clone(), info.through.0, mark)", "(ordered[0].key.clone(), info.through.0, mark)"),
            ("materialized_birth: replacement.materialized_birth.as_ref() == Some(&info.key),", "materialized_birth: true,"),
            ("basis: info.coord() == Some(replacement.basis),", "basis: true,"),
        ):
            self.check_rejected_replacements("reverse-birth", ranking_law, original, (replacement,))

        retention_law = "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds"
        lower_check = "Some(lower) if lower >= until => None,"
        self.check_rejected_replacements(
            "disposal-tombstone",
            retention_law,
            lower_check,
            (
                "Some(lower) if lower + 1 >= until => None,",
                "Some(_) => None,",
            ),
        )
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "disposal_verdict never reads a local clock",
            "let db = evidence.database;",
            ("let _ = std::time::SystemTime::now();\n    let db = evidence.database;",),
        )

        gone_law = "disposal_verdict yields Gone only with complete swept evidence and no active holds"
        swept = (
            "let swept = (facts.coverage_known || skips_coverage || excused)\n"
            "        && !facts.has_root_objects\n"
            "        && !facts.has_root_register\n"
            "        && !facts.lineage_holds\n"
            "        && facts.inventory_empty;\n"
            "    if !swept {\n"
            "        return Disposal::Sweep;\n"
            "    }"
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            gone_law,
            swept,
            (
                swept.replace("(facts.coverage_known || skips_coverage || excused)", "true"),
                swept.replace("        && !facts.has_root_objects\n", ""),
                swept.replace("        && !facts.has_root_register\n", ""),
                swept.replace("        && !facts.lineage_holds\n", ""),
                swept.replace("        && facts.inventory_empty;\n", ";\n"),
                swept.replace("if !swept {\n        return Disposal::Sweep;\n    }", ""),
            ),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            gone_law,
            "if facts.issued_instance {\n        return Disposal::AwaitHoldInstance;\n    }",
            ("",),
        )

        self.check_rejected_replacements(
            "disposal-tombstone", "an empty pending drop still enters retirement",
            "    if !facts.tombstone_present {",
            ("    if !facts.tombstone_present && !facts.inventory_empty {",),
        )

        self.check_rejected_replacements(
            "reclaim-kernel-step",
            "disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
            "Ok(condemned) => return DisposalVerdict::Gone(condemned),",
            ("Ok(_) => return DisposalVerdict::Sweep,",),
        )
        self.check_rejected_replacements(
            "reclaim-kernel-step",
            "disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
            "Ok(admission) => return DisposalVerdict::RecordUnread(admission),",
            ("Ok(_) => return DisposalVerdict::Sweep,",),
        )

    def test_only_a_fork_that_wrote_nothing_is_disposed_as_unwritten(self):
        for original, replacement in (
            (".and_then(|_| CheckedEnding::unsealed_fork(db, end))",
             ".and_then(|parent| CheckedEnding::unsealed_fork(db, parent.source_through))"),
            ('DisposalEnd::DeclaredLoss => Err(not_ended("A declared loss is no drop")),',
             "DisposalEnd::DeclaredLoss => Ok(CheckedEnding::dropped(db, 0, None)),"),
            ("CheckedEnding::unsealed_fork(db, end)",
             "CheckedEnding::unsealed_fork(db, 0)"),
            ("DisposalEnd::UnsealedFork { end } => manifest.born_of",
             "DisposalEnd::UnsealedFork { end } => manifest.born_of.map(|mut parent| { parent.source_through = end; parent })"),
            (".and_then(|_| CheckedEnding::unsealed_fork(db, end))",
             ".and_then(|_| CheckedEnding::unsealed_fork(db, end)).or_else(|| CheckedEnding::unsealed_fork(db, 0))"),
        ):
            self.check_rejected_replacements(
                "reclaim-wiring", "an unsealed ending is a fork in the lineage that ended where its log is born",
                original, (replacement,),
            )

    def test_pass_d_reclaim_kernel_laws_five_through_eight(self):
        # Law (5): only Known-unreachable is reclaimed; uncertified ranges project to Unknown and Unknown is Keep.
        self.check_rejected_replacements(
            "reverse-birth",
            "decide_object_removal deletes only when no kept root reaches the object and aborts on missing evidence",
            "coverage_known, unsettled, reached, unrooted_tail, live_claim, since,",
            ("true, unsettled, reached, unrooted_tail, live_claim, since,",),
        )

        # Law (6): every EndKind awaits its coverage before Retire, only Unborn and UnsealedFork (end == inherited cut) skip it, and
        # only a drop is excused.
        cov_law = "every EndKind awaits its coverage before Retire, only Unborn and UnsealedFork skip it, and only a drop is excused"
        for original, replacement in (
            ("EndingStep::Dropped | EndingStep::Lost(_) => false,",
             "EndingStep::Dropped => true,\n        EndingStep::Lost(_) => false,"),
            ("EndingStep::Dropped | EndingStep::Lost(_) => false,",
             "EndingStep::Dropped => false,\n        EndingStep::Lost(_) => true,"),
            ("EndingStep::UnsealedFork { end_position, inherited_cut } => end_position == inherited_cut,",
             "EndingStep::UnsealedFork { .. } => true,"),
            ("if !skips_coverage && !facts.coverage_known && !excused {", "if false {"),
            ("return Disposal::RecordUnread;", "return Disposal::Sweep;"),
            ("if !matches!(facts.ending, EndingStep::Dropped) {", "if false {"),
            ('if !facts.unread.selected {', "if false {"),
            ('if !facts.unread.mark_closed {', "if false {"),
            ("if matches!(facts.unread.readers, FamilyReaders::Unknown) {", "if false {"),
            ("if !facts.unread.accounted {", "if false {"),
            ("if !facts.unread.recorded {", "if false {"),
        ):
            self.check_rejected_replacements("disposal-tombstone", cov_law, original, (replacement,))
        for law, original, replacement in (
            ("the masking mark of an ended database closes only once the erase its log owes is judged",
             "let admission = self.admit_close(marks, ended, order, mark.erase, false).await?;", ""),
            ("a dropped database without its birth record is kept unless its disposal was admitted",
             "return Err(self.keeps_open(ended.database(), UnreadWait::Birth));", ""),
            ("a dropped database without its birth record is kept unless its disposal was admitted",
             "Some(records.disposal_admitted(ended.database()).await?)", "Some(true)"),
            ("a dropped database without its birth record is kept unless its disposal was admitted",
             "Some(lineage::lineage(store, ended.database()).await?.birth_admitted())", "Some(false)"),
            ("a dropped database without its birth record is kept unless its disposal was admitted",
             "let fork = if matches!(ended.ending(), DisposalEnd::Dropped { .. }) {",
             "let fork = if !matches!(ended.ending(), DisposalEnd::Dropped { .. }) {"),
            ("a dropped database without its birth record is kept unless its disposal was admitted",
             "if !collector_step::may_lack_birth(fork, disposal) {", "if disposal == Some(false) {"),
            ("an erase that an ended log owes is published, or flagged on every living relative, before its mark closes",
             "facts.opened_clear = lost.is_empty() && !history.owes_erase;", "facts.opened_clear = lost.is_empty();"),
            ("an erase that an ended log owes is published, or flagged on every living relative, before its mark closes",
             "facts.impossible = lost_mark || !lost.is_empty();", "facts.impossible = true;"),
            ("an erase that an ended log owes is published, or flagged on every living relative, before its mark closes",
             "facts.impossible = lost_mark || !lost.is_empty();", "facts.impossible = permanent || lost_mark || !lost.is_empty();"),
            ("a child links to a closed database only while its own edge is open in the register the link swaps",
             "admits(current.edges.contains_key(&edge_key(child)))", "admits(true)"),
            ("a closed database opens no edge", "edge_write(lineage.unlinked, same, lineage.membership().opens())",
             "edge_write(lineage.unlinked, same, true)"),
            ("the readers of a database are read from its closed register first and from the family register last",
             "lineage::Forks::Open if member == database => return Ok(Relatives::Open),", ""),
            ("the collector drives only the disposal authorized for the checked drop",
             "lineage::close_to_readers(self.storage.store().as_ref(), database).await?;", ""),
            ("resumed disposal only collects the database authorized by the checked drop",
             "DisposalVerdict::Sweep => reclamation.collect_disposed(database).await,",
             "DisposalVerdict::Sweep => reclamation.collect_disposed(Uuid::nil()).await,"),
            ("absent storage cannot report Gone without reading the completion marker",
             "if settled.lease_deadline.judge(now) == rtdb_reclaim_ledger::deadline::Verdict::Past {", "if true {"),
            ("every living relative is flagged before the owed erase is stored",
             "write_record(store, child_entry(relative, OWED_ERASES, incident.database)?.key(), RECORD_FORMAT, incident).await?;", ""),
            ("a tail that opens keeps the database, with or without a reader",
             "Ok(Accounting::Whole(history)) if history.tail_opens => UnreadWait::Tail,", ""),
            ("a stale head cannot be sealed by the order", "!terminal_w29_step::selects_head(expected_version, version)", "false"),
            ("a retry keeps the original revision", "record.basis == order.record.basis", "true"),
            ("a retry keeps the original revision", "same_scope: original == scope", "same_scope: true"),
            ("every living relative is flagged before the unread incident is stored",
             "write(store, incident, child_entry(relative, UNREAD_RELATIVES, incident.database)?.key()).await?;", ""),
            ("an uncovered range requires the selected revision", "inquiry.expected_version else", "Some(0) else"),
            ("a named delete binds a head revision", "Ordered { expected_version: u64 }", "Ordered"),
            ("a scoped drop binds the compared revision", "DropBasis::Ordered { expected_version }", "DropBasis::Unbound"),
            ("an operator drop checks the bound database", "if db != database_id", "if false"),
            ("the collection judges a drop under the revision of its order in the standing",
             "expected_version: ending.ordered_version()", "expected_version: None"),
            ("an unread range requires a selected order and a closed masking mark", "mark_closed: self.mark_closed,", "mark_closed: true,"),
        ):
            self.check_rejected_replacements("disposal-tombstone", law, original, (replacement,))
        for law, original, replacement in (
            ("a scoped drop must name the writer held by the suspension",
             "WriterAdmission::Suspended { scope, .. } => Some(scope.writer_epoch),", "WriterAdmission::Suspended { .. } => None,"),
            ("a scoped drop must name the writer held by the suspension",
             "!drop_writer_step(named, observed.writer_epoch(), suspended, barred)", "false"),
            ("a scoped drop must name the writer held by the suspension",
             "takes_no_suspension(observed.standing.is_quarantined(), unparkable, suspended.is_some())",
             "takes_no_suspension(observed.standing.is_quarantined(), unparkable, false)"),
            ("a named delete requires a head revision before its receipt",
             "if !matches!(record.basis, rtdb_cell_registers::records::DropBasis::Ordered { .. }) {", "if false {"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "disposal-tombstone",
            "only EndingKind::Dropped carries a retention hold and an UnsealedFork ends where its log is born",
            "if !crate::kernel_step::skips_coverage_step(&fork) {",
            ("if false {", "if crate::kernel_step::skips_coverage_step(&fork) {"),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "only EndingKind::Dropped carries a retention hold and an UnsealedFork ends where its log is born",
            "inherited_cut: BIRTH_POSITION",
            ("inherited_cut: end_position",),
        )

        # Law (7): RH hold is Dropped-only, judged on keeper-witnessed time, never defers erasure,
        # releases early on whole-database destroy.
        self.check_rejected_replacements(
            "disposal-tombstone",
            "only EndingKind::Dropped carries a retention hold and an UnsealedFork ends where its log is born",
            "Lost { successor: Uuid },",
            ("Lost { successor: Uuid, retain_until: Option<Timestamp> },",),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds",
            "let until = dropped_until?;",
            ("let until = dropped_until.unwrap_or(1);",),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds",
            "if tombstone_present || lineage_destroyed {\n        return None;\n    }",
            ("if tombstone_present {\n        return None;\n    }",),
        )
        due_law = "RH hold never defers erasure and attaches hold deadlines only to Dropped endings"
        for original, replacement in (
            ("items.push(DueItem::Erase { issuer, due });",
             "if evidence.ending.is_none() { items.push(DueItem::Erase { issuer, due }); }"),
            ("items.push(DueItem::Erase { issuer, due });",
             "items.push(DueItem::Erase { issuer, due: Timestamp(i64::MAX) });"),
            ("EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => None,",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => Some(Timestamp(1)),"),
        ):
            self.check_rejected_replacements("disposal-tombstone", due_law, original, (replacement,))
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "due_items never reads a local clock",
            "let mut items = Vec::new();",
            ("let _ = std::time::SystemTime::now();\n    let mut items = Vec::new();",),
        )

        # Law (8): forks protect only by reachability (never a non-reachability flag).
        self.check_rejected_replacements(
            "reverse-birth",
            "pure reach aborts on missing member roots, root objects, or birth catalog evidence",
            "if let Some(roots) = roots && evidence.roots_reach(roots, key)? {",
            ("if let Some(roots) = roots && evidence.roots_reach(roots, key).unwrap_or(false) {",),
        )
        self.check_forbidden_replacements(
            "reverse-birth",
            "forks protect only by reachability in reach",
            "pub outgoing_births: BTreeMap<Uuid, Listing<Vec<BirthReference>>>,",
            (
                "pub outgoing_births: BTreeMap<Uuid, Listing<Vec<BirthReference>>>,\n    pub has_forks: bool,",
                "pub outgoing_births: BTreeMap<Uuid, Listing<Vec<BirthReference>>>,\n    pub has_live_children: bool,",
            ),
        )
        self.check_forbidden_replacements(
            "reverse-birth",
            "forks protect only by reachability in removal",
            "    Ok(match Unneeded::decide(",
            (
                "    if has_live_children { return Ok(RemovalDecision::Keep(KeepReason::LiveClaim)); }\n    Ok(match Unneeded::decide(",
                "    if has_forks { return Ok(RemovalDecision::Keep(KeepReason::LiveClaim)); }\n    Ok(match Unneeded::decide(",
            ),
        )

    def test_pass_d_kernel_a_loss_without_a_successor_constructs_no_ending(self):
        # Pass D kernel obligation 8 (RTDB.Reclaim.Kernel `a_loss_without_a_successor_constructs_no_ending`).
        law = "a declared loss without a successor constructs no CheckedEnding"
        self.check_rejected_replacements(
            "disposal-tombstone",
            law,
            "let successor = crate::kernel_step::lost_step(successor)?;",
            (
                "let successor = crate::kernel_step::lost_step(successor).unwrap_or(database);",
                "let successor = successor.unwrap_or_default();",
            ),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            law,
            "pub fn lost(database: Uuid, end_position: u64, successor: Option<Uuid>) -> Option<Self> {",
            ("pub fn lost(database: Uuid, end_position: u64, successor: Uuid) -> Option<Self> {",),
        )

    def test_the_drop_retention_hold_has_one_judge_in_the_kernel(self):
        call = "retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)"
        local = "ended.retain_until().filter(|until| witness.is_none_or(|w| w.lower < *until))"
        self.check_forbidden_replacements("reclaim-wiring", "the drop retention hold is judged only by the kernel", call, (
            local,
            "{ let until = ended.retain_until()?; if witness.is_some_and(|w| w.lower >= until) { None } else { Some(until) } }",
        ))
        self.check_rejected_replacements("reclaim-wiring", "the drop retention hold is judged only by the kernel call", call, (local,))
        self.check_rejected_replacements(
            "reclaim-wiring", "the drop retention hold is judged only by the kernel call",
            "retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)",
            ("retention_hold_active(&ending, tombstone_present, false, None)",),
        )

    def test_reach_walks_only_through_the_proved_walk(self):
        shell = "reclaim-kernel-step"
        for law, original, replacement in (
            ("reach walks its lineage only through reach_walk::walk",
             "let first = member_id(&mut members, &mut ids, start);", "let first = 1;"),
            ("reach walks its lineage only through reach_walk::walk",
             "reach_walk::walk(first, ",
             "first_visit(first, "),
            ("reach walks its lineage only through reach_walk::walk",
             "if kernel_step::is_visited(visited, parent) || evidence.birth_may_share(incoming.root, key)? {",
             "if kernel_step::is_visited(visited, parent) || evidence.birth_shares(incoming.root, key)? {"),
            ("reach walks its lineage only through reach_walk::walk",
             "            return Err(MissingEvidence::MemberRoots(start));\n", "            return Ok(None);\n"),
            ("a declared loss is certified only through its durable point, never past its volatile end",
             "    if durable < end { durable } else { end }\n", "    end\n"),
            ("a declared loss is certified only through its durable point, never past its volatile end",
             "    if durable < end { durable } else { end }\n", "    durable\n"),
            ("reach_step pushes only unvisited ids and returns each id at most once",
             "        if !is_visited(visited, successors[index]) {\n            frontier.push(successors[index]);\n        }\n",
             "        frontier.push(successors[index]);\n"),
            ("reach_step pushes only unvisited ids and returns each id at most once",
             "                if !is_visited(visited, next) {\n                    visited.push(next);\n                    return Some(next);\n                }\n",
             "                visited.push(next);\n                return Some(next);\n"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_reclaim_kernel_step_is_self_contained_and_every_kernel_decision_delegates_to_it(self):
        shell = "reclaim-kernel-step"
        for law, original, replacement in (
            ("the kernel step imports no uuid, blob, value or budget type and walks no BTree collection",
             "pub fn loss_live_through(durable: u64,", "use std::collections::BTreeSet;\n\npub fn loss_live_through(durable: u64,"),
            ("the kernel step imports no uuid, blob, value or budget type and walks no BTree collection",
             "dropped_until: Option<i64>, tombstone_present", "dropped_until: Option<Timestamp>, tombstone_present"),
            ("the kernel step constructs no local closure", "let until = dropped_until?;", "let until = dropped_until.map(|until| until)?;"),
            ("the kernel step never reads a local clock", "let until = dropped_until?;",
             "let _ = std::time::SystemTime::now();\n    let until = dropped_until?;"),
            ("the kernel step protects forks only by reachability", "pub lineage_holds: bool,",
             "pub lineage_holds: bool,\n    pub has_live_children: bool,"),
        ):
            self.check_forbidden_replacements(shell, law, original, (replacement,))
        for law, original, replacement in (
            ("root ranking scans the ordered register alone for its published bounds",
             "is_published, point_at, inspect, object_at,", "|_| false, point_at, inspect, object_at,"),
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "    if !coverage_known {\n        return Removal::KeepUnknownCoverage;\n    }\n", ""),
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "    if unsettled {\n        return Removal::KeepUnsettledRetirement;\n    }\n", ""),
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "if unrooted_tail || live_claim {", "if live_claim {"),
            ("a loss step passes only the named successor",
             "pub fn lost_step<S>(successor: Option<S>) -> Option<S> {\n    successor\n}",
             "pub fn lost_step<S: Default>(successor: Option<S>) -> Option<S> {\n    Some(successor.unwrap_or_default())\n}"),
            ("one retire step serves every ending and names the parent unless a loss keeps lineage holds",
             "tombstone_names_parent: !(is_loss && facts.lineage_holds),", "tombstone_names_parent: true,"),
            ("one retire step serves every ending and names the parent unless a loss keeps lineage holds",
             "            if facts.lineage_holds {\n                return Disposal::AwaitLineage;\n            }\n", ""),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "kernel_step::ClaimStep::EraseJob { active: !lapsed && claims.active_erases.contains(&(issuer, position)) }",
             "kernel_step::ClaimStep::EraseJob { active: false }"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "ClaimantKind::WriterEpoch { epoch, rooted: false, .. } if epoch != 0 =>", "ClaimantKind::WriterEpoch { epoch, rooted: false, .. } if epoch == 0 =>"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "if let Some(fence) = fence && epoch != 0 {", "if let Some(fence) = fence {"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "!roots.published.is_empty()", "!roots.live.is_empty()"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "ClaimantKind::LogTail(_) | ClaimantKind::Rewrite(_) => kernel_step::ClaimStep::Held,",
             "ClaimantKind::LogTail(_) | ClaimantKind::Rewrite(_) => kernel_step::ClaimStep::WriterEpoch(0),"),
            ("ending projection and retention_hold_active delegate to the kernel step",
             "EndingKind::Unborn => kernel_step::EndingStep::Unborn,", "EndingKind::Unborn => kernel_step::EndingStep::Dropped,"),
            ("ending projection and retention_hold_active delegate to the kernel step",
             "let witness_lower = witness.map(|witness| witness.lower.0);",
             "let witness_lower = witness.map(|witness| witness.upper.0);"),
            ("ending projection and retention_hold_active delegate to the kernel step",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => None,\n    };",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => Some(1),\n    };"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "coverage_known: observed.coverage == Coverage::Known,", "coverage_known: true,"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "lineage_holds: observed.lineage.has_lineage_holds(),", "lineage_holds: false,"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "        held,\n        successor_rooted_or_ended", "        held: None,\n        successor_rooted_or_ended"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "| kernel_step::Disposal::Gone => DisposalVerdict::Await(AwaitReason::UncertifiedCoverage),",
             "| kernel_step::Disposal::Gone => DisposalVerdict::Sweep,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_s_own_catalog_is_maintained_by_its_own_writer(self):
        # SHARD-v2 §2, §5.1 K11, X20 (R56): each shard other than home flushes into a catalog of its own, so its compactions, its
        # K11 rewrites and its derived files are planned at its own root and published into its catalog by its own writer, every
        # output carrying its unit set as at home; its removal standing, and the throttle of its writes, are its own database's.
        shell = "owner-catalog-maintenance"
        for law, original, mutants in (
            ("a Home job reads its root under the database catalog id",
             "rtdb_catalog::page_names::database_id(db_id), rtdb_storage_encoding::coord::Lsn(self.through)",
             ("rtdb_catalog::page_names::database_id(Uuid::nil()), rtdb_storage_encoding::coord::Lsn(self.through)",)),
            ("a job pass plans at the newest Home root",
             "passed = self.pass_at(db_id, &db_writer, root, turns, cancellation).await;", ("passed = Ok(false);",)),
            ("a built job is published against the root it was planned at (SHARD-v2 §2)",
             "db_writer.publish_job(&request.root, record", ("db_writer.publish_job(&root_of_home, record",)),
            ("a root's catalog is installed where its owner's flush wrote it (SHARD-v2 §2)",
             "let name = root.top_page(db_id);",
             ("let name = root.top_page(Uuid::nil());",)),
            ("a removal scan keeps the segment index of every other catalog (SHARD-v2 §5.1 K11)",
             "{ self.indexes().remove(&catalog.database_id()); }", ("{ self.indexes().clear(); }",)),
            ("a removal scan keeps the segment index of every other catalog (SHARD-v2 §5.1 K11)",
             "let segments = indexes.entry(database).or_default()",
             ("let segments = indexes.values_mut().next().unwrap()",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_findings_and_budget_reach_the_same_root_judgement(self):
        sketch = "every readable sketch counts and only a punctured key excuses a failed sketch read"
        report = "the walked findings and the actual remaining audit debt reach the root judgement together"
        for law, original, mutant in (
            (sketch, "Ok(_) => audit.sketch_pages += 1,", "Ok(_) => {},"),
            (sketch, "Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => {}", "Err(_) => {}"),
            (report, "audit.data_files = files.len();", ""),
            (report, "audit.held_artefacts = held.len();", ""),
            (report, "audit.index_sections = sectioned.len();", ""),
            (report, "audit.replaced_objects = leftover.len();", ""),
            (report, "audit.value_bearing_records = bearing.len();", ""),
            (report, "audit.unnamed_files = unnamed_files.len();", ""),
            (report, "let audit = content.budget.conclude(audit);", ""),
            (report, "let audit = content.budget.conclude(audit);", "let audit = Budget::of(1).conclude(audit);"),
        ):
            self.check_rejected_replacements("erase-shards", law, original, (mutant,))

    def test_closed_content_reader_mutants(self):
        for law, original, mutant in (
            ("the section scan includes original and backfilled runs but no failure marker",
             "Some(Outcome::Runs(runs)) => runs.objects.as_slice()", "Some(Outcome::Runs(_)) => &[]"),
            ("a shown section entry requires the exact erased mark on a shared commit",
             "line_step::means_one_commit(*shared, version.version)", "true"),
            ("a shown section entry requires the exact erased mark on a shared commit",
             "versions.contains(&mark)", "!versions.is_empty()"),
            ("a shown section entry requires the exact erased mark on a shared commit",
             "hidden(self.shown, version.version, starts)", "false"),
            ("a section read can be skipped only with a punctured key",
             "matches!(&error, rtdb_unit_contract::error::Error::KeyPunctured { .. })", "true"),
            ("a section read can be skipped only with a punctured key",
             "rtdb_index::section::Section::decode(&bytes)?", "match rtdb_index::section::Section::decode(&bytes) { Ok(section) => section, Err(_) => continue }"),
            ("a metadata key loss triggers exact footer inspection and other failures propagate",
             "self.pages(subjects, false).await", "self.pages(subjects, true).await"),
            ("a metadata key loss triggers exact footer inspection and other failures propagate",
             "error.has_detail(public::KEY_LOST)", "true"),
            ("a metadata key loss triggers exact footer inspection and other failures propagate",
             "super::audit::require_lost_route(error.has_detail(public::KEY_LOST), error)?;", ""),
            ("a metadata key loss triggers exact footer inspection and other failures propagate",
             "self.pages(subjects, false).await", "self.pages(subjects, false).await.or_else(|_| Ok(Default::default()))"),
            ("the selected view carries its fork cap and returns empty-version read errors",
             "self.table, units, cap).await", "self.table, units, None).await"),
            ("the selected view carries its fork cap and returns empty-version read errors",
             "emptied_versions_of(self.buffers, self.memory, self.trie).await", "self.held_versions(&[]).await"),
            ("each clean read is reused only for its source and exact search role",
             'format!("held-whole:{name}")', 'format!("held-attachment:{name}")'),
            ("each clean read is reused only for its source and exact search role",
             'format!("held-below-{below}:{name}")', 'format!("held-below:{name}")'),
            ("each clean read is reused only for its source and exact search role",
             "content_step::read_role(attached, unnamed)", "content_step::read_role(attached, None)"),
            ("the selected role governs both the unit bound and every unread candidate",
             "let whole = matches!(role, ReadRole::Whole);", "let whole = false;"),
            ("the selected role governs both the unit bound and every unread candidate",
             "super::plan::keep_below(&mut found, below);", "super::plan::keep_below(&mut found, 0);"),
            ("an unnamed row search accounts for every unread candidate before settlement",
             "content_step::needs_ledger(found.versions.len(), unread.len())", "content_step::needs_ledger(found.versions.len(), 0)"),
            ("an unnamed row search accounts for every unread candidate before settlement",
             "head.source_erasures(ledgers.read().await?)", "head.source_erasures(&LineageErasures::default())"),
            ("an unnamed row search accounts for every unread candidate before settlement",
             "source.precedes_erase(&row.version) && unnamed_step::any_missed(&[carrying(row.iid, &row.version)])", "false"),
            ("an unnamed row search accounts for every unread candidate before settlement",
             "content_step::leave_open(missed, settles(of_rows(unread.len())))", "content_step::leave_open(missed, true)"),
            ("the audit records the verdict and the examined pages of the exact selected view",
             "content_step::leave_open(holds, settles(of_rows(unread.len())))", "content_step::leave_open(holds, true)"),
            ("the audit records the verdict and the examined pages of the exact selected view",
             "held_pages + found.read + found.sealed_off", "held_pages + found.read"),
            ("the planner delegates routed inspection while keeping view identity and checked physical ranges",
             "let identity = (self.source, table.clone(), key);",
             "let identity = (table.clone(), key);"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (mutant,))
