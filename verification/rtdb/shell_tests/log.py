"""Mutation controls for the log shells (spec/log.allium)."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class LogShellTests(ShellCase):
    def test_restore_survey(self):
        for law, original, mutant in (
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "if !head_access_step::needs_birth(floor.position)", "if false"),
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "starting_floor(floor.time_micros, birth, cold_cap)", "starting_floor(floor.time_micros, None, cold_cap)"),
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "if birth.is_none() { inherited_version", "if true { inherited_version"),
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "if !floors_w41_step::wrote_nothing(parked)", "if false"),
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "ColdRoot::Fork(fork) => Some(fork.frontier.0)", "ColdRoot::Fork(_) => parked"),
            ("the restore chain leaves a slot for its live incarnation",
             "Survey::Retired(restores.len())", "Survey::Targets(restores.len())"),
            ("the restore chain leaves a slot for its live incarnation",
             "read.restore_chain(history, None, from, PAGE_RESTORES)", "read.restore_chain(history, None, None, PAGE_RESTORES)"),
            ("the restore chain leaves a slot for its live incarnation",
             "from = Some(next);", "break;"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "matches!(target, Target::Root)", "false"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "matches!(target, Target::Direct)", "true"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "head_access_step::lowest_birth(lowest_birth,", "head_access_step::lowest_birth(None,"),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "head_stood_still(observed.version(), current.version())", "head_stood_still(current.version(), current.version())"),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "self.ended_or_moved(&here, &observed).await?;", ""),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "let (_, current) = self.observe(&here, database).await?;", "let current = &observed;"),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "position: cut.position, time_micros: cut.time", "position: cut.position, time_micros: None"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (mutant,))

    def test_recovery_resumes_witnesses_only_from_the_admitted_prefix(self):
        law = "recovery settles only the replayed interval and rechecks authority"
        for original, mutant in (
            ("recovers(acknowledged.0, landed.map(|last| last.0))", "recovers(acknowledged.0, None)"),
            ("self.restore_prefix(writer_epoch, tip).await?;\n            self.require_current(&seat).await?;",
             "self.restore_prefix(writer_epoch, tip).await?;"),
            ("gate.settle_recovered(head).await?;", ""),
            ("seat.witnessed.resume(state.witnessed, state.witnessed_bound());", "seat.witnessed.resume(state.witnessed, None);"),
            ("self.database.require_live_append(writer_epoch)?;", ""),
        ):
            self.check_rejected_replacements("append-witness", law, original, (mutant,))

    def test_home_restore_records_and_chains_its_marker(self):
        shell = "restore-chain"
        home = "home checks the undo interval and predecessor before retaining the bounded restore chain"
        push = "chain::keep(&mut self.evicted_restore, &mut self.restores, restore, EvictedRestore::of);"
        for law, original, replacement in (
            (home, "self.undone_restore(position)", "self.undone_restore(at)"),
            (home, push, ""),
            (home, "if !restore.link().follows(self.restore_links().next(), restore.previous_marker)", "if false"),
            ("an evicted restore keeps its link and names its predecessor", "previous_marker: whole.previous_marker", "previous_marker: None"),
            (home, "self.record_restore(restore);", ""),
            ("a version strictly inside a kept or evicted restore's undone interval is undone, newest first, and the last marker chains",
             "self.newest(Asked::Undone(position))",
             "self.newest(Asked::Undone(0))"),
            ("a floor is judged against the restores of this history and of the one it was born from",
             "floor_held(self.undone_floor(floor), head, resolved, floor)", "floor_held(None, head, resolved, floor)"),
            ("a birth inherits the newest restore that its cut reaches, else the one its parent inherited",
             "RestoreLink::span), self.inherited_restore)",
             "RestoreLink::span), None)"),
            ("a fork reports the restores of its parent by its own cut",
             "inherited_restore: index.lineage.heritable_restore(selected.basis.position()), ..fresh",
             "inherited_restore: None, ..fresh"),
            ("check_not_undone refuses a version that a restore of this history or of the one it was born from undid",
             "if let Some(span) = self.index.lineage.undone_before_birth(position) {",
             "if let Some(span) = self.index.lineage.undone_before_birth(0) {"),
            ("the receipts of an inherited history are judged by its restores too",
             "self.was_restored(Asked::Undone(position))",
             "self.undone_restore(position).is_some()"),
            ("the writer indexes the applied opening and scoped receipt before publishing keys or reports a missing packet",
             "publication.keys.publish().await?;", ""),
            ("the writer indexes the applied opening and scoped receipt before publishing keys or reports a missing packet",
             "self.write_view().applied_packet(at).await? else { return Ok(false) }",
             "self.write_view().applied_packet(at).await? else { return Ok(true) }"),
            ("the writer indexes the applied opening and scoped receipt before publishing keys or reports a missing packet",
             "if kept.is_some() && self.has_receipt(retry).await?", "if kept.is_some()"),
            ("the writer indexes the applied opening and scoped receipt before publishing keys or reports a missing packet",
             "receipt_seals::record_restore(publication.store.as_ref(), domain, database, &retry, receipt).await?;", ""),
            ("a restore whose evidence is unfinished leaves its writer recovering",
             "self.settle_awake_restore(writer_epoch, opening).await?;", ""),
            ("a restore whose evidence is unfinished leaves its writer recovering",
             "self.database.writes().recover_unsettled();\n",
             ""),
            ("a starting writer settles the last restore before it registers a root",
             "self.archive_feed(writer_epoch).archive(cut_evidence::BIRTH).await?;",
             "self.archive_feed(writer_epoch).archive(Lsn(0)).await?;"),
            ("a starting writer settles the last restore before it registers a root",
             "            self.settle_last_restore(writer_epoch).await?;\n",
             ""),
            ("a starting writer settles the last restore before it registers a root",
             "self.writes().withdraw_writer();", ""),
            ("a starting writer settles the last restore before it registers a root",
             "if let Some(writer) = self.seat.phase.serving() {", "if let Some(writer) = self.seat.phase.writer() {"),
            ("a recovering writer settles the last restore before it serves",
             "        self.database.settle_last_restore(writer_epoch).await?;\n",
             ""),
            ("a recovering writer settles the last restore before it serves",
             "self.database.require_authority(writer_epoch)?;", ""),
            ("a recovering writer settles the last restore before it serves",
             "self.database.seat.phase.recover();\n        self.database.note_recovery_began(None);",
             "self.database.note_recovery_began(None);"),
            ("a scoped restore records its exact cut at the observed revision unless the standing already covers it",
             "self.archive_feed(writer_epoch).report_gap(at);", ""),
            ("a scoped restore records its exact cut at the observed revision unless the standing already covers it",
             "standing.restore.committed.map(|held| held.frame.0)", "Some(at.0)"),
            ("a scoped restore records its exact cut at the observed revision unless the standing already covers it",
             "self.options.database, standing.revision, committed", "self.options.database, self.standing().await?.revision, committed"),
            ("a scoped restore records its exact cut at the observed revision unless the standing already covers it",
             "Some(scope) => self.record_restore(at, &restore, scope).await,", "Some(_) => Ok(()),"),
            ("the newest restore belongs to this log and its receipt binds the previous marker",
             "if !step::own_marker(version.0, state.stream.version(BIRTH)?.0) { return Ok(None); }", ""),
            ("the newest restore belongs to this log and its receipt binds the previous marker",
             "let same_log = kept.packet.database().uuid() == database;", "let same_log = true;"),
            ("the newest restore belongs to this log and its receipt binds the previous marker",
             "evidence_step::follows_same(fields.previous_marker.map(|version| version.0), restore.previous_marker)", "true"),
            ("log retirement requires the database's archive to account for every record through the trim cut",
             "AccountedHistory::read(store, &options.domain, options.database, through)",
             "AccountedHistory::read(store, &options.domain, options.database, Lsn(0))"),
            ("log retirement requires the database's archive to account for every record through the trim cut",
             "records.request_trim(basis, &accounted).await?;", ""),
            ("a trim needs a complete archive through the published cut and a settled writer at the same root",
             ".max(self.archive_through)", ""),
            ("a trim needs a complete archive through the published cut and a settled writer at the same root",
             "self.feed.report_gap(at);\n            return Ok(None);", "self.feed.report_gap(at);"),
            ("a trim needs a complete archive through the published cut and a settled writer at the same root",
             "self.database.seat_lifecycle().release_read_records(cursor.through()).await?;", ""),
            ("a trim needs a complete archive through the published cut and a settled writer at the same root",
             "self.database.flush_read().require_settled_root(writer_epoch)?;\n        let PreparedTrim", "let PreparedTrim"),
            ("a park archives the settled prefix and reports missing packets before parking the stored cut",
             "if needs_masks {\n            self.database.apply_lineage_masks().await?;",
             "if needs_masks {\n            let _ = self.database.apply_lineage_masks().await;"),
            ("a park archives the settled prefix and reports missing packets before parking the stored cut",
             "self.database.flush_writer().log_punctures(writer_epoch).await?;", "let _ = self.database.flush_writer().log_punctures(writer_epoch).await;"),
            ("a park archives the settled prefix and reports missing packets before parking the stored cut",
             "self.archive_through(writer_epoch, end).await?;", ""),
            ("a park archives the settled prefix and reports missing packets before parking the stored cut",
             "feed.report_gap(at);", ""),
            ("a park archives the settled prefix and reports missing packets before parking the stored cut",
             "seat.park(end.through, stored.image.digest())", "seat.park(opened, stored.image.digest())"),
            ("rival evidence of one restore resolves to the bytes kept first",
             "            restore_opening(sealing, domain, database, at, log).await?\n                .filter(|kept| kept.opening == restore.opening).ok_or_else(malformed)?",
             "            restore"),
            ("rival evidence of one restore resolves to the bytes kept first",
             ".filter(|kept| kept.opening == restore.opening)", ""),
            ("a slot is claimed only under the signed database before either write",
             "publication_slot(database.as_u128(), restore.packet.database().uuid().as_u128(),",
             "publication_slot(restore.packet.database().uuid().as_u128(), restore.packet.database().uuid().as_u128(),"),
            ("a slot is claimed only under the signed database before either write",
             "publication_slot(database.as_u128(), self.packet.database().uuid().as_u128(),",
             "publication_slot(database.as_u128(), database.as_u128(),"),
            ("a slot is claimed only under the signed database before either write",
             "restore_version_key(domain, database, restore.marker_version())?, pointer", "restore_version_key(domain, database, Version(at.0))?, pointer"),
            ("a refusal says that no restore was missed only after it read the history",
             "mark.cap_time_micros().map(Timestamp)",
             "(mark.position != 0).then_some(mark.cap)"),
            ("a refusal says that no restore was missed only after it read the history",
             "FeedHistory::from_head(head).coverage(floor).map_or(Self::Never, |mark| Self::Last(mark.into()))",
             "Self::Never"),
            ("the ordinary page and the cursor refusal render one marker",
             "pages_step::restore_marker(past.cap(), past.at(), cap_time.map(|time| time.0))",
             "pages_step::restore_marker(past.at(), past.cap(), cap_time.map(|time| time.0))"),
            ("the ordinary page and the cursor refusal render one marker",
             "pages_step::first_restore(restored, marker)", "marker"),
            ("the ordinary page and the cursor refusal render one marker",
             "pages_step::restore_marker(restore.cap, restore.at, restore.cap_time.map(|time| time.0))",
             "pages_step::restore_marker(restore.cap, restore.at, time.map(|time| time.0))"),
            ("the ordinary page and the cursor refusal render one marker",
             "Some(Restores::LastRestore(carried::restored_message(RestoredForm {\n"
             "                cap: marker.cap, at: marker.at, cap_time: marker.cap_time_micros,\n"
             "            })))",
             "Some(Restores::NoRestore(proto::Empty {}))"),
            ("the ordinary page and the cursor refusal render one marker",
             "MissedRestores::Unread => None,",
             "MissedRestores::Unread => Some(Restores::NoRestore(proto::Empty {})),"),
            ("checkpoint admission compares every named compact and full restore",
             "if !chain::valid(", "if chain::valid("),
            ("checkpoint admission compares every named compact and full restore",
             "(self.previous_marker, self.link)", "(None, self.link)"),
            ("checkpoint admission compares every named compact and full restore",
             "(self.previous_marker, self.link())", "(None, self.link())"),
            ("a decoded lineage cannot escape chain validation",
             "lineage.validate_restore_chain()?;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_restore_predecessor_is_only_an_indexed_restored_opening_strictly_below(self):
        """Engine audit A9: a restore's predecessor marker resolves to a Restored opening through the retained restore index or is
        unsealable, and it lies strictly below the marker that names it. No birth stands in for a missing marker."""
        producer = "a restore's predecessor is the Restored opening the retained restore index resolves, and nothing else is (A9)"
        floors = "a restore's predecessor marker lies strictly below the marker that names it (A9)"
        for shell, law, original, replacement in (
            ("restore-scales", producer, "history.restore_of(&self.log, self.db, version).await",
             "history.restore_at(&self.log, self.db, Lsn(version.0)).await"),
            ("restore-scales", floors, "!head_access_step::predecessor_descends(previous.0, fields.marker_position.0)",
             "!head_access_step::predecessor_descends(previous.0, fields.marker_version.0)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_incarnation_caps_travel_with_their_own_witness_and_opening(self):
        law = "each incarnation takes the common fork birth and only its own retirement cap"
        for original, replacement in (
            ("cut(database), cap, lowest_birth.map(cut)", "cut(database), cap, None"),
            ("Incarnation::opened_by(restore.previous_marker)", "Incarnation::opened_by(live_marker)"),
            ("FloorCut { position: cap.0, time: cap_time_micros }", "FloorCut { position: cap.0, time: database.time_micros }"),
            ("time_micros: selected.time }\n        };", "time_micros: database.time_micros }\n        };"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (replacement,))

    def test_a_restore_chain_page_is_linked_from_its_start_to_an_authenticated_end(self):
        shell = "restore-chain"
        for law, original, replacement in (
            ("each page is read by the verified chain under the request's database and start",
             "let walk = ChainPage::open(database, start).ok_or_else(discontinuous)?;", "let walk = ChainPage::unanchored(database);"),
            ("a server reply without a marker is read as an unanchored page of its own database",
             "None => ChainPage::unanchored(database),", "None => return Err(malformed()),"),
            ("a server reply without a marker is read as an unanchored page of its own database",
             "RestoreChainStart::FromMarker(marker)", "RestoreChainStart::FromMarker(1)"),
            ("every entry is authenticated for the database before the verified chain sees it",
             "verify_sealed_restore(database_id, entry, facts).map(|(fields, _)| fields)", "opened_fields(entry)"),
            ("a floor end is authenticated and every end is decided by the verified chain",
             "ClaimedEnd::Floor(verify_restorable_floor(database_id, floor, facts)?.position)", "ClaimedEnd::Floor(0)"),
            ("a floor end is authenticated and every end is decided by the verified chain",
             "End::NextMarker(marker) => ClaimedEnd::More(*marker),", "End::NextMarker(_) => ClaimedEnd::Birth,"),
            ("the restore reader keeps the requested pool, database, epoch, marker and limit",
             "restore_chain(history, writer_epoch, from_marker, limit)", "restore_chain(history, None, from_marker, limit)"),
            ("the restore reader keeps the requested pool, database, epoch, marker and limit",
             "pool, log, Db(database.uuid())", "pool, log, other"),
            ("a scoped read checks the observed writer or admission before the first writer",
             "require_reader_scope(&db, WriterEpoch(epoch), asked)", "require_reader_scope(&db, WriterEpoch(asked), asked)"),
            ("a scoped read checks the observed writer or admission before the first writer",
             "observed.standing.require_unquarantined(observed.db)?;", ""),
            ("a scoped read checks the observed writer or admission before the first writer",
             "observed.standing.require_not_resuming()?;", ""),
            ("a scoped read checks the observed writer or admission before the first writer",
             "observed.standing.writer_admission().require_unsuspended(&db)", "Ok(())"),
            ("a restore chain read enforces the head evidence scope",
             "head_evidence::require_scope(&self.log, &observed, epoch)?;", ""),
            ("a restore chain read enforces the head evidence scope",
             "if !observed.left() { return Ok(observed); }", "return Ok(observed);"),
            ("a restore chain read enforces the head evidence scope",
             "history.restore_at(&self.log, self.db, Lsn(last.frame))", "history.restore_at(&self.log, self.db, Lsn(1))"),
            ("a restore chain read enforces the head evidence scope",
             "walk.take(&entry.opening.fields).ok_or(HistoryError::Discontinuous)?", "walk"),
            ("a restore page step uses the authenticated name, time and physical slot",
             "newer, self.link(), self.predecessor(), self.marker_position.0,", "newer, self.link(), self.predecessor(), self.marker_version.0,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_definitions_are_stamped_at_the_fold_and_rewound_to_the_restore_cap(self):
        shell = "restore-chain"
        law1 = 'a definition stands on its line at its own version, time and generation'
        law2 = 'a definition is stamped at the cut it is folded at'
        law3 = "home's restore keeps the definitions set by the cap"
        law6 = 'definitions_set_by filters each history by set_by and drops empty tables'
        for law, original, replacement in (
            (law1, 'position: self.basis.position(), set:',
             'position: self.definition.generation, set:'),
            (law2, 'system_time: Some(head.system_time), definition,',
             'system_time: None, definition,'),
            (law2, 'basis: head.basis, system_time: Some(head.system_time), definition,',
             'basis: Basis::new(head.basis.database, 0), system_time: Some(head.system_time), definition,'),
            (law3, 'self.tables = definitions_set_by(&self.tables, cap);',
             'let _ = cap;'),
            (law6, '.filter(|defined| defined.line().reached_by(cap))',
             ''),
            ('an in-place restore requires a marker above the row fold, a position before the marker and a time at or below the row fold time',
             'restore.require_goes_back(head, self.lineage())?;', ''),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_cell_quota_backstops_u_at_every_open(self):
        shell = "quota-backstop"
        writer = "a writer opens only where its seat's cell quota backstops its U (SHARD-v2 R59, the Logkeeper backstop)"
        node = "a node starts only where its configured cell quota backstops the U its databases open under (SHARD-v2 R59, the Logkeeper backstop)"
        code = "QUOTA_BELOW_UNPUBLISHED is declared rtdb.log/quota-below-unpublished with kind Kind::Incorrect(IncorrectKind::Invalid)"
        serving = "the serving opener carries the published pool quota"
        options = "each writer takes the quota and unpublished limit from the same opener"
        for law, original, mutants in (
            (serving, "settings.pool_limits.quota_bytes,\n                    parent_roots,",
             ("u64::MAX,\n                    parent_roots,",)),
            (serving, "log_quota_bytes: Some(log_quota_bytes),", ("log_quota_bytes: None,",)),
            (options, "log_quota_bytes: self.settings.log_quota_bytes,", ("log_quota_bytes: None,",)),
            (options, "limits: self.settings.limits,", ("limits: Default::default(),",)),
            (writer, "self.require_log_quota()?;", ("", "let _ = self.require_log_quota();")),
            (writer, "let unpublished = options.limits.unpublished_bytes;", ("let unpublished = 0;",)),
            (writer, "if !seat_step::quota_covers_unpublished(quota, unpublished) {", ("if seat_step::quota_covers_unpublished(quota, unpublished) {", "if !seat_step::quota_covers_unpublished(unpublished, quota) {")),
            (writer, "rtdb_log::errors::QUOTA_BELOW_UNPUBLISHED", ("crate::errors::OPEN_WRITER",)),
            (node, "covers_unpublished(settings.pool_limits.quota_bytes, opener.settings().limits.unpublished_bytes)?;",
             ("", "let _ = covers_unpublished(settings.pool_limits.quota_bytes, opener.settings().limits.unpublished_bytes);",
              "covers_unpublished(settings.pool_limits.quota_bytes, 0)?;")),
            ("a node whose quota is below that U is refused by the declared code",
             "if step::covers_unpublished(quota, unpublished) { return Ok(()); }",
             ("if step::covers_unpublished(unpublished, quota) { return Ok(()); }", "return Ok(());")),
            (code, 'Code::new("rtdb.log/quota-below-unpublished", Kind::Incorrect(IncorrectKind::Invalid));',
             ('Code::new("rtdb.log/quota-below-unpublished", Kind::Fault(FaultKind::Internal));', 'Code::new("rtdb.log/renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_no_setter_of_the_cell_quota_or_of_u_skips_the_backstop(self):
        shell = "quota-backstop"
        law = ("no path sets the cell's quota or a database's U in place, or names a setter for either: both are node configuration, constructed once and "
               "backstopped at the node's start and at every open, so a path that lowers the quota or raises U has no place to skip the check (SHARD-v2 R59)")
        for original, mutants in (
            ("    let follower_read_target = follower_read_target.unwrap_or(DEFAULT_FOLLOWER_READ_TARGET);",
             ("    limits.quota_bytes = 1;\n    let follower_read_target = follower_read_target.unwrap_or(DEFAULT_FOLLOWER_READ_TARGET);",)),
            ("impl DatabaseSettings {\n",
             ("impl DatabaseSettings {\n    pub fn with_unpublished_bytes(mut self, bytes: u64) -> Self { self.limits.unpublished_bytes = bytes; self }\n",
              "impl DatabaseSettings {\n    pub fn set_quota(&mut self, quota: u64) {}\n")),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_a_swap_cannot_omit_a_target_or_reissue_a_generation(self):
        law = "all target rings are registered before admission and the same generation reaches every swap"
        record = "intent.announce(self.storage.store(), generation, ring_edits.iter().map(|(ring, _)| *ring).collect()).await?;"
        self.check_rejected_replacements("terminal-disposal", law, record, (
            "", record.replace(".await?;", ";"), record.replace(".iter()", ".iter().take(1)"),
        ))
        self.check_rejected_replacements("terminal-disposal", law, "match landed.commit(self.storage.units(), ring, generation, &swap.edits, &swap.dependencies)", (
            "match landed.commit(self.storage.units(), ring, generation.saturating_add(1), &swap.edits, &swap.dependencies)",
        ))

    def test_an_erase_attempt_revives_no_end_and_counts_on_no_claim_that_is_not_written(self):
        law = "a rewrite counts on a later end only after every claim has it and the former end was still ahead"
        for original, changed in (
            ("attempt.uploads.renew(lease_until).await?;", "let _ = attempt.uploads.renew(lease_until).await;"),
            ('let former_ahead = rtdb_domain::lapse::before(attempt.held.until().as_timestamp(), WitnessedUpper::from_widened(claimed.upper()));', "let former_ahead = true;"),
            ("if !attempt.held.move_to(send_deadline, former_ahead) { return Ok(false); }", "attempt.held.move_to(send_deadline, former_ahead);"),
        ):
            self.check_rejected_replacements("terminal-disposal", law, original, (changed,))

    def test_loss_witness_refuses_every_head_but_a_checked_loss_as_a_caller_error(self):
        kind = 'Code::new("rtdb.multi/not-lost", Kind::Incorrect(IncorrectKind::Invalid));'
        self.check_rejected_replacements("lost-roots", "the loss witness refusal is an Incorrect caller error", kind, (
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Unavailable(UnavailableKind::Unavailable)"),
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Conflict(ConflictKind::Conflict)"),
        ))

    def test_the_remains_of_a_loss_wait_for_a_decision_about_exactly_that_loss(self):
        for law, original, replacement in (
            ("a loss whose start nobody can read is told by each pass",
             "self.time.verify_loss(DatabaseId::from(database), &proof)", "self.time.verify_loss(DatabaseId::from(successor), &proof)"),
            ("a loss whose start nobody can read is told by each pass",
             "self.settle_lost_issuer(lost).await?;\n        match self.release_lost(lost).await {", "match self.release_lost(lost).await {"),
            ("a loss whose start nobody can read is told by each pass",
             "ContinuedLoss::new(&cut, successor)", "ContinuedLoss::new(&cut, database)"),
            ("a loss whose start nobody can read is told by each pass",
             "let code = Some(error.code.name.to_string());", "return read.map(Some);"),
            ("the end of a loss is where its successor starts, and a loss that does not say it is refused",
             "end: cut.cursor().through(), successor", "end: Lsn(0), successor"),
            ("the end of a loss is where its successor starts, and a loss that does not say it is refused",
             "if !step::distinct_successor(database.as_u128(), successor.as_u128()) { return Err(malformed_retirement()); }", ""),
            ("a cut names the version of the end on the line of the lost log",
             "root.version_line()?.version(lost.end())", "Ok(Version(lost.end().0))"),
            ("a cut compares durable positions, and corroborates the version of the end",
             "self.successor.as_u128(), self.end_at),", "self.successor.as_u128(), self.end_version.0),"),
            ("a cut compares durable positions, and corroborates the version of the end",
             "self.end_version.0, end_version.map(|version| version.0),", "self.end_version.0, None,"),
            ("the first cut stands, and one of another loss is refused",
             "Some(recorded) if recorded.is_of(lost, Some(end_version)) => Ok(()),", "Some(_) => Ok(()),"),
            ("the first cut stands, and one of another loss is refused",
             "Some(cut) if !cut.is_of(lost, None) => Err(malformed_retirement()),", ""),
            ("a list of lost pins is complete only where every record was read and all of them fit",
             "step::names_every_pin(self.complete, readable, pin_ids.len(), MAX_LOST_PINS)", "step::names_every_pin(self.complete, true, pin_ids.len(), MAX_LOST_PINS)"),
            ("nothing of a lost database goes before its cut is recorded",
             "        if self.awaits_lost_cut(db).await? {\n            return Ok(Collected { deleted: 0, pending: 1, revisit: None });\n        }\n", ""),
            ("nothing of a lost database goes before its cut is recorded",
             "        if self.awaits_lost_cut(db_id).await? {", "        if false {"),
            ("nothing of a lost database goes before its cut is recorded",
             "            if collection.awaits_lost_cut(&ended).await? {", "            if false {"),
            ('the log of a lost database goes only after its cut is recorded and its pins are released',
             "        if !records.has_lost_cut(lost).await? { records.record_lost_cut(lost, self.version_at_loss(lost).await?).await?; }\n", ""),
            ('the log of a lost database goes only after its cut is recorded and its pins are released',
             "        records.release_lost_pins(lost.database()).await?;\n", ""),
            ('a loss ends the log at the cut that the birth of its successor records',
             "intent.successor == successor, intent.order == bytes, intent.through, through,",
             "intent.successor == successor, intent.order == bytes, through, through,"),
            ('a loss ends the log at the cut that the birth of its successor records',
             "if cursor != cut.cursor() || !loss_step::ends_at_cut", "if !loss_step::ends_at_cut"),
            ('a loss ends the log at the cut that the birth of its successor records',
             '!loss_step::ends_at_cut(root.cursor().database() == id, root.cursor().through().0, through)',
             '!loss_step::ends_at_cut(root.cursor().database() == id, through, through)'),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_loss_release_cannot_bypass_a_witness_or_disposal_guard(self):
        for law, original, replacement in (
            ("the release refuses an unrooted successor before any release edit",
             "DisposalVerdict::Await(reason) => return Err(LossReleaseRefusal::Await(reason)),",
             "DisposalVerdict::Await(_) => {},"),
            ("the release refuses an unrooted successor before any release edit",
             "if !super::owed_erase::record_lost_erases(self.storage, lost).await? {", "if false {"),
            ("the unrooted successor refusal comes strictly from reclaim disposal_verdict",
             "records.has_published_root(lost.successor()).await?", "true"),
            ("a checked drop releases only the predecessor that names it",
             "lost.successor() != dropped.database() || ", ""),
            ("a checked drop releases only the predecessor that names it",
             "CollectionRecords::new(store).has_final_retirement(db_id).await?", "false"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_loss_release_retry_cannot_collect_before_deregistration(self):
        self.check_rejected_replacements(
            "lost-roots", "an interrupted marked release finishes deregistration before collecting",
            "self.delete_root_register_with_leases(database).await?;", ("",),
        )

    def test_a_fork_childs_objects_stay_claimed_until_it_publishes_its_own_roots(self):
        law = "a fork child's objects stay claimed until the child publishes its own roots"
        self.check_rejected_replacements(
            "lost-roots", law,
            "ClaimStep::WriterEpoch(0) => has_live_roots && 0 < registered_epoch,",
            (
                "ClaimStep::WriterEpoch(0) => 0 < registered_epoch,",
                "ClaimStep::WriterEpoch(0) => true,",
            ),
        )
        wiring = "orphan collection judges every claim through the kernel over the registered epoch and live roots"
        for original, mutant in (
            ("self.collect_listed(family, db, seen, tags)", "self.collect_listed(family, db, None, tags)"),
            ("archive_floor_bound(seen).unwrap_or(Lsn(0))", "Lsn(u64::MAX)"),
            ("archive.evidence_bound(archive_floor, witnessed_lower)", "archive.evidence_bound(archive_floor, None)"),
            ("Some(self.root_cover(db, &family.root_set, &tags).await)", "None"),
        ):
            self.check_rejected_replacements("lost-roots", wiring, original, (mutant,))
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "let published: BTreeSet<_> = checkpoint.root_published().collect();",
            ("let published: BTreeSet<_> = checkpoint.protected().copied().collect();",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "registered_epoch: checkpoint.epoch,",
            ("registered_epoch: u64::MAX,",),
        )
        self.check_rejected_replacements(
            "lost-roots", law,
            "ClaimStep::WriterEpoch(epoch) => epoch < registered_epoch,",
            ("ClaimStep::WriterEpoch(epoch) => epoch <= registered_epoch,",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "if evidence.iter().all(collectable) { ended_claims.insert(key, listed.as_slice()); }",
            ("if evidence.iter().any(collectable) { ended_claims.insert(key, listed.as_slice()); }",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "rooted_through.is_some_and(|through| at <= through)",
            ("rooted_through.is_some_and(|through| at >= through)", "rooted_through.is_none_or(|through| at <= through)"),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "Claimant::WriterEpoch { epoch, .. } => ClaimantKind::WriterEpoch {",
            ("Claimant::WriterEpoch { .. } => ClaimantKind::WriterEpoch { epoch: 0,",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "fence: covers.and_then(unrooted_uploads::RootCover::fence),", ("fence: Some(WriterFence::parked(epoch.0)),",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "rooted: covers.is_some_and(|covers| covers.reaches(claim)),",
            ("rooted: covers.is_none_or(|covers| covers.reaches(claim)),", "rooted: true,"),
        )
        self.check_rejected_replacements(
            "lost-roots", "unregistered databases report writer epoch zero",
            "self.read_root_register(database).await?.map_or(0, |register| register.epoch)",
            ("self.read_root_register(database).await?.map_or(1, |register| register.epoch)",),
        )

    def test_an_upload_stays_until_a_published_root_covers_it(self):
        judged = "an upload is judged by what its claim or its name says it holds, and by the newest published root"
        tenure = "only a parked log fences the registered epoch through the parked cut in tenures_ended"
        for law, original, replacement in (
            (judged, "UploadStep { epoch: epoch.0, content, expires }, self.newest, self.ended", "UploadStep { epoch: 0, content, expires }, self.newest, self.ended"),
            (judged, "UploadContent::Version(projected.0)", "UploadContent::Version(projected.0.max(1))"),
            (judged, "roots.published.last() else { return cover };", "roots.live.last().map(|(_, at, digest)| (at, digest)) else { return cover };"),
            (judged, "reach.version = read_cover(db, \"version\", self.version_at(db, at).await);", "reach.version = Some(at);"),
            (judged, "Ok(Some(root.version_line()?.version(Lsn(at))?.0))", "Ok(Some(at))"),
            (tenure, "log.state(id)", "log.state(DatabaseId::from(Uuid::nil()))"),
            (tenure, "Some(State::Writing(_)) | ",
             "Some(State::Writing(generation)) => (WriterFence::installed(generation.epoch().0), log.tip(id).await.map_err(StorageRefusal::anomaly)?),\n        "),
            (tenure, "Some(State::Writing(_)) | ",
             "Some(State::Writing(_)) => (WriterFence::parked(registered), log.tip(id).await.map_err(StorageRefusal::anomaly)?),\n        "),
            (tenure, "WriterFence::parked(registered), through", "WriterFence::parked(registered), log.tip(id).await.map_err(StorageRefusal::anomaly)?"),
            (tenure, "WriterFence::parked(registered), through", "WriterFence::installed(registered), through"),
            (tenure, "WriterFence::parked(registered), through", "WriterFence::parked(registered), Lsn(0)"),
            (tenure, "| None => return Ok(None),", "| None => (WriterFence::parked(registered), Lsn(0)),"),
            (tenure, "below: fence.below()", "below: u64::MAX"),
            (tenure, "through: through.0", "through: 0"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_loss_reclamation_waits_for_lineage_and_preserves_a_finished_release(self):
        safety = "if let DisposalVerdict::Retire(plan) = verdict"
        absent = "Disposal::Absent if !lineage::exists(store, db_id).await? => return Ok(Collected::default()),\n            Disposal::Disposing => return Ok(self.dispose_pass(db_id).await?.0),"
        self.check_rejected_replacements(
            "lost-roots", "a released loss enters disposal only after its children and edges leave",
            safety, ("if let Some(plan) = unchecked_retirement",),
        )
        self.check_rejected_replacements(
            "lost-roots", "a collected loss cannot restart the release",
            absent, ("Disposal::Disposing => return Ok(self.dispose_pass(db_id).await?.0),",),
        )

    def test_loss_collection_requires_the_marker_under_either_head_observation(self):
        for law, original, replacement in (
            ("a fresh lost head waits on the release marker",
             "let lost = matches!(seen.state, State::Lost { .. });", "let lost = false;"),
            ("a fresh lost head waits on the release marker",
             'collected.pending += usize::from(self.lost_retirement_pending(lost).await?);', ""),
            ("no log of a lost database goes before its release marker",
             'let Some(released) = records.released_loss(lost).await? else { return Ok(false) };',
             "let released = lost.released();"),
            ("a fresh lost head waits on the release marker",
             "} else if lost {\n            return Ok(Collected::default());\n        }",
             "}"),
            ("a fresh lost head waits on the release marker",
             "match self.release_lost(lost).await {",
             "match Ok(Collected::default()) {"),
            ("a fresh lost head waits on the release marker",
             "if !seen.ended() {\n"
             "            match self.ship_recovery_checkpoint(seen.database).await {",
             "{\n            match self.ship_recovery_checkpoint(seen.database).await {"),
            ("a fresh lost head waits on the release marker",
             "                    self.let_late_erases_go(seen, &error).await?;\n                    return Err(error);",
             "                    self.let_late_erases_go(seen, &error).await?;"),
            ("a fresh lost head waits on the release marker",
             "Err(error) if error.code == crate::errors::RECOVERY_POINT_INCOMPLETE => {",
             "Err(error) => {"),
            ("a fresh lost head waits on the release marker",
             ")) => Ok(Collected { deleted: 0, pending: 1, revisit: None }),\n"
             "            Err(error) => Err(error.into_anomaly(database)),",
             ")) => self.collect_after_head(database, false, Some(seen)).await,\n"
             "            Err(error) => Err(error.into_anomaly(database)),"),
            ("the collector locates the declared predecessor and obtains its checked log witness",
             "let Some(loss) = reclamation.read_loss(lost).await? else { return Ok(collected) };",
             "let Some(loss) = reclamation.read_loss(db).await? else { return Ok(collected) };"),
            ("the retirement snapshot settles ordinary records before final retirement",
             "self.transfer_rooted_writers(&mut family, db, &records).await?;", ""),
            ("the retirement snapshot settles ordinary records before final retirement",
             "self.settle_records(&mut family, db, records).await?",
             "self.settle_records(&mut family, db, collection.retirements(db).await?).await?"),
            ("a checked drop releases only the predecessor that names it",
             "self.admit_loss(lost, Some(dropped)).await", "self.admit_loss(lost, None).await"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_an_error_is_told_neither_as_absent_nor_as_no(self):
        self.check_forbidden_replacements(
            "error-as-answer", "an unread thing is not told as absent",
            "self.registers.get(&WitnessKey::cell(cell)).await?",
            ("self.registers.get(&WitnessKey::cell(cell)).await.ok().flatten()",),
        )
        self.check_forbidden_replacements(
            "error-as-answer", "a refusal that finds nothing is not a yes or a no",
            "let standing = records.read_standing(cell, db).await?.map(|row| row.value.standing()).transpose()?;",
            ("Err(Cause::NotFound) => return Ok(false),", "Err(Cause::NotFound | Cause::Lapsed) => true,"),
        )
        # A read that failed or timed out, of a register whose absence settles a birth.
        self.check_forbidden_replacements(
            "error-as-answer", "a read that did not end is not dropped without a word",
            "    match store.head_fresh(&record_key(database)?).await {",
            ("    let _ = store.head_fresh(&record_key(database)?).await.ok();\n    match store.head_fresh(&record_key(database)?).await {",
             "    if let Ok(_) = store.head_fresh(&record_key(database)?).await { return Ok(true); }\n    match store.head_fresh(&record_key(database)?).await {"),
        )
        self.check_forbidden_replacements(
            "error-as-answer", "a stored field that is missing is not read as a value",
            "    database: Uuid,\n    erase: u64,",
            ("    database: Uuid,\n    #[serde(default)]\n    erase: u64,",
             "    database: Uuid,\n    #[serde(default = \"no_erase\")]\n    erase: u64,"),
        )
        self.check_forbidden_replacements(
            "error-as-answer", "a stored field that is missing is not read as a value",
            "    pub recorded: Recorded,", ("    #[serde(default)]\n    pub recorded: Recorded,",),
        )

    def test_a_failed_read_proves_nothing_unless_the_error_is_listed(self):
        for original, mutants in (
            ("let repairable = error.code.is_one_of(&[rtdb_unit_contract::error::KEY_HOME_DAMAGED, rtdb_unit_contract::error::INVALID_INVENTORY]);",
             ("let repairable = false;", "let repairable = error.code == rtdb_unit_contract::error::KEY_HOME_DAMAGED;")),
            ("Self::classify(repairable, evidence)", ("evidence", "Self::classify(false, evidence)")),
            ("public::KEY_LOST | public::PLAIN_COMMITMENT) => Self::Lost,", ("public::KEY_LOST | public::PLAIN_COMMITMENT | public::REGRESSED) => Self::Lost,",)),
            ("_ => Self::NotKnown,", ("_ => Self::Lost,", "_ => Self::Absent,", "Kind::Fault(_) => Self::Lost,\n            _ => Self::NotKnown,")),
            ("Some(public::MISSING_OBJECT) => Self::Absent,", ("Kind::NotFound(_) => Self::Absent,",)),
        ):
            self.check_rejected_replacements(
                "error-as-answer", "a failed read says nothing of the thing unless the error is listed", original, mutants)

        for law, original, mutants in (
            ("the S3 mount binds conditional writes and version selection to the shared provider",
             "precondition: conditional_etag, selector: exact_version",
             ("precondition: |_| Ok(()), selector: exact_version", "precondition: conditional_etag, selector: |_| Ok(())")),
            ("S3 point reads propagate provider errors before interpreting absence", "store.get(key.as_str()).await.map_err(|e| failure(key.as_str(), e))",
             ("store.get(key.as_str()).await.or(Ok(None))",)),
            ("S3 head reports absence only after an empty tagged read", "let (body, tag) = self.get_tagged(key, ctx).await?.ok_or_else",
             ("let (body, tag) = self.get_tagged(key, ctx).await.ok().flatten().ok_or_else",)),
        ):
            self.check_rejected_replacements("error-as-answer", law, original, mutants)

        self.check_rejected_replacements(
            "error-as-answer", "an owed erase is stored without its names only if no later read can find them",
            "{ FailedRead::of(error).is_final() }", ("{ matches!(error.kind, Kind::Fault(_) | Kind::NotFound(_)) }", "{ true }"))
        self.check_rejected_replacements(
            "error-as-answer", "an owed erase is stored without its names only if no later read can find them",
            "crate::overlooked::unread_entry(lost_for_good(&error), error)",
            ("Ok(None)", "crate::overlooked::unread_entry(true, error)"))
        self.check_rejected_replacements(
            "error-as-answer", "an owed erase is stored without its names only if no later read can find them",
            "Err(error) if lost_for_good(&error) => {", ("Err(error) => {",))

    def test_loss_release_cannot_sweep_a_databases_prefix(self):
        manifest = RULES / "lost-roots.json"
        check = next(check for check in json.loads(manifest.read_text())["checks"] if "forbid" in check)
        relative, = check["paths"]
        source = (ROOT / relative).read_text()
        opening = """    async fn admit_loss(
        &self, lost: ContinuedLoss, successor_ended: Option<EndedDatabase>,
    ) -> std::result::Result<(), LossReleaseRefusal> {"""
        self.assertEqual(source.count(opening), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            file = root / relative
            file.parent.mkdir(parents=True)
            trial = root / manifest.name
            trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": check["forbid"]}]}))
            file.write_text(source)
            self.assertEqual(check_shell(SourceTree(root), trial), [])
            file.write_text(source.replace(opening, opening + "\n        let _ = store.list(Some(&prefix)).await?;"))
            failures = check_shell(SourceTree(root), trial)
            self.assertEqual(len(failures), 1)
            self.assertIn("forbidden a direct prefix sweep in the release function", failures[0])

    def test_archive_preserves_commit_proof_and_publishes_keys_before_the_index(self):
        law = "the writer archives each committed packet with its proof and publishes keys before the index"
        for original, mutant in (
            ("CommittedPacket::new(self.first, frames, self.proof.clone())?", "CommittedPacket::new(self.first, frames, other)?"),
            ("packet.verify(log).map(|_| packet)", "Ok(packet)"),
            ("publication.keys.publish().await?;", ""),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (mutant,))

    def test_opaque_frame_admission_and_replay_keep_the_checked_prefix(self):
        shell = "frame-extension"
        for law, original, mutants in (
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "crate::log_entry::decode(view.codec, at, frame, OpeningPurpose::OrderedReplay).await.map_err(refuse)?",
             ("crate::log_entry::decode(view.codec, at, frame, OpeningPurpose::OrderedReplay).await.map_err(WarmStop::Failed)?",)),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "if replay_order::resumable(state.head.0, at.0, through.0) {",
             ("if replay_order::resumable(state.head.0, through.0, through.0) {", "if true {")),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "Some(kind) => WarmStop::Extension(at, kind),", ("Some(kind) => WarmStop::Extension(self.head, kind),",)),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "Err(WarmStop::Extension(at, kind)) => return Err(ReplayError::extension(state, at, end, kind)),",
             ("Err(WarmStop::Extension(_, _)) => return Ok(state),",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_scoped_restore_authenticates_the_applied_packet_before_answering(self):
        for law, original, mutants in (
            ("the writer settles the applied marker before registering roots and recovers on failure",
             "self.settle_restore(writer_epoch, opening).await?;", ("",)),
            ("the writer settles the applied marker before registering roots and recovers on failure",
             "self.database.writes().recover_unsettled();", ("",)),
            ("the scoped rewind takes the source end from the reserved slot and settles the appended opening",
             "step::source_end(at_lsn.0)", ("step::source_end(at_version.0)",)),
            ("the scoped rewind takes the source end from the reserved slot and settles the appended opening",
             "self.settle_awake_restore(writer_epoch, opening).await?;", ("self.settle_awake_restore(writer_epoch, None).await?;",)),
            ("the writer retains the applied packet and opening before publishing the scoped receipt",
             "self.write_view().applied_packet(at)", ("self.write_view().applied_packet(BIRTH)",)),
            ("the writer retains the applied packet and opening before publishing the scoped receipt",
             "open_restore_opening(at, packet.frame(at)", ("open_restore_opening(at, packet.frame(BIRTH)",)),
            ("the writer retains the applied packet and opening before publishing the scoped receipt",
             "publication.keys.publish().await?;", ("",)),
            ("the scoped rewind rereads the stored receipt with its own retry and log",
             "Rewound::Recorded(_) => self.database.fork_history().recorded_restore(retry).await", ("Rewound::Recorded(_) => self.database.fork_history().recorded_restore([0; 32]).await",)),
            ("the restore submits one beacon with the requested sections and returns its opening",
             "self.land(writer_epoch, vec![write]).await.map(|(_, restore_opening)| restore_opening)", ("self.land(writer_epoch, vec![]).await.map(|(_, restore_opening)| restore_opening)",)),
            ("the retained opening matches the authenticated packet at its physical slot and logical version",
             "self.packet.verify(log).map_err(StorageRefusal::anomaly)?;", ("",)),
            ("the retained opening matches the authenticated packet at its physical slot and logical version",
             "!self.opening.verifies_digest(digest)?", ("false",)),
            ("the retained index publishes only the verified opening and accepts only an identical competing opening",
             "!address::at_position(true, at, &restore.opening.fields)", ("false",)),
            ("the retained index publishes only the verified opening and accepts only an identical competing opening",
             "kept.opening == restore.opening", ("true",)),
            ("the log verifies the exact payloads and the end and database of the packet",
             "log.verify_payloads(&batch, &self.proof)?", ("log.cursor()?",)),
            ("the log verifies the exact payloads and the end and database of the packet",
             "self.last.0, cursor.through().0, self.database == cursor.database()", ("self.last.0, self.last.0, true",)),
            ("the parked restore rechecks admission on its own writer and returns the recorded position after parking",
             "admitted.covers(database, ends, last_commit.0)", ("true",)),
            ("the parked restore rechecks admission on its own writer and returns the recorded position after parking",
             "recorded.marker_position()", ("Ok(Lsn(recorded.restore.at))",)),
            ("the parked restore rechecks admission on its own writer and returns the recorded position after parking",
             "let parked = parked?;", ("let parked = before;",)),
            ("the restore receipt authenticates the source proof and binds the retained marker to its predecessor",
             "kept.verify(log, database)?;", ("",)),
            ("the restore receipt authenticates the source proof and binds the retained marker to its predecessor",
             "proof, scope.database, Version(recorded.restore.position), scope.cut_time_micros, log,", ("proof, scope.database, Version(recorded.restore.at), scope.cut_time_micros, log,",)),
            ("the restore receipt authenticates the source proof and binds the retained marker to its predecessor",
             "Self::of(recorded.restore.clone(), &kept)?.marker == recorded.marker", ("true",)),
        ):
            self.check_rejected_replacements("frame-extension", law, original, mutants)

    def test_collection_requires_the_settled_physical_prefix(self):
        for original, mutant in (
            ("let Some(required) = history_floor_step::collection_target(raised.position, seen.floor().position, seen.standing.collected_before.0)",
             "let Some(required) = history_floor_step::collection_target(raised.position, raised.position, seen.standing.collected_before.0)"),
            ("reader.look(db).await?.filter(|seen| !seen.ended())", "reader.look(db).await?"),
            ("reader.writer_for_root(&seen, &root).await", "Ok(HistoryWriter::NotNeeded)"),
            ("if seen.ended() { return Ok(false); }", ""),
            ("archive_floor_bound(Some(seen))", "Some(Lsn(0))"),
            ("if row.through() >= through && !row.is_owed() { return Ok(HistoryWriter::NotNeeded); }", ""),
            ("None => LogCheck::Open { owed: row.is_owed() },", "None => LogCheck::Open { owed: false },"),
            ("LogCheck::Parked { accounted, named }", "LogCheck::Parked { accounted: true, named: true }"),
            ("candidate.0, already_collected.0, first_retained, archive_bound", "candidate.0, already_collected.0, first_retained, candidate.0"),
            ("Version(required), seen.standing.collected_before, first.position, archive_bound,",
             "Version(required), seen.standing.collected_before, first.position, first.position,"),
            ("if records.read_root_register(db).await?.as_ref() != Some(&register) { return Ok(true); }", ""),
            ("Deadline::after_key_lease(window.into())?.as_timestamp()", "Deadline::after_key_lease(now.into())?.as_timestamp()"),
            ("record_collection(db, seen.standing.revision, pass)", "record_collection(db, 0, pass)"),
            ("history_floor_step::still_owed(settled.collected_before.0, required)", "false"),
            ("root.root_publish.writer_history_floor, position, Some(root.root_publish.reader_lease_floor.0), time.0,",
             "root.root_publish.writer_history_floor, position, None, time.0,"),
            (".first_retained(now);", ".first_retained(Observation { lower: now.upper(), upper: now.upper() });"),
        ):
            self.check_rejected_replacements("restorable-floor",
                'the collection receipt is bounded by the settled segment frontier', original, (mutant,))

    def test_home_packet_reads_preserve_refusals_and_slots(self):
        for law, original, mutant in (
            ("a retained packet miss forwards the archive result unchanged",
             "self.archive(log).cut(at).await", "Ok(self.archive(log).cut(at).await.unwrap_or_default())"),
            ("Home propagates a refused tip or archived cut",
             ".home(cut, end).await?", ".home(cut, end).await.unwrap_or_default()"),
            ("Home searches earlier packs only after an absent packet",
             "self.source.holding(log, at).await?", "self.source.holding(log, at).await.unwrap_or_default()"),
            ("Home searches earlier packs only after an absent packet",
             "packs_through(at).await?.last()", "packs_through(at).await.unwrap_or_default().last()"),
            ("Home searches earlier packs only after an absent packet",
             "Some(below) => self.source.holding(log, below).await", "Some(below) => Ok(None)"),
            ("Home visits every position of the bounded packet in reverse",
             "self.newest_packet(next).await?", "self.newest_packet(next).await.unwrap_or_default()"),
            ("Home visits every position of the bounded packet in reverse",
             ".rev().map(Lsn)", ".rev().skip(1).map(Lsn)"),
            ("only a missing archive object counts as an absent page",
             "step::archive_page_step(read.map_err(|error| (error.code.is(&rtdb_unit_contract::error::MISSING_OBJECT), error)))", "Ok(read.ok())"),
            ("nothing is told as absent after the keepers refused",
             "packet.verify(self.log).map(drop).map_err(StorageRefusal::anomaly)", "Ok(())"),
            ("every requested archive slot returns its checked packet or fails the page",
             "wanted.iter().map(|slot| {", "wanted.iter().skip(1).map(|slot| {"),
            ("every requested archive slot returns its checked packet or fails the page",
             "self.verified(&packet)?;", "let _ = self.verified(&packet);"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_archive_creation_and_recovery_skip_nothing_below_the_floor(self):
        for law, original, mutant in (
            ("the archive gap check starts at birth and includes the trim position",
             "archive_prefix::archive_range(BIRTH, through)",
             "archive_prefix::archive_range(through, through)"),
            ("no floor skips a pack that the archive does not hold",
             ".max(self.archive_through)", ".min(self.archive_through)"),
            ("no floor skips a pack that the archive does not hold",
             "self.published.map_or(through, |(at, _)| at.max(through))",
             "self.published.map_or(through, |(at, _)| at.min(through))"),
            ("no floor skips a pack that the archive does not hold",
             "self.feed.archive(archive_through).await?;", "let _ = self.feed.archive(archive_through).await;"),
            ("no floor skips a pack that the archive does not hold",
             "self.source.holding(self.log.as_ref(), through).await?",
             "self.source.holding(self.log.as_ref(), archive_through).await?"),
            ("no floor skips a pack that the archive does not hold",
             "self.source.first_unarchived(self.log.as_ref(), through).await?",
             "self.source.first_unarchived(self.log.as_ref(), through).await.unwrap_or_default()"),
            ("no floor skips a pack that the archive does not hold",
             "self.feed.report_gap(at);\n            return Ok(None);",
             "self.feed.report_gap(at);"),
            ("no floor skips a pack that the archive does not hold",
             "if !drop_scope::ends_packet(packet.last().0, through.0) {",
             "if !drop_scope::ends_packet(packet.last().0, packet.last().0) {"),
            ("only an archived published cut supplies a trim cursor",
             "self.archived_end(root.cut().through).await?",
             "self.archived_end(Lsn(0)).await?"),
            ("archive recovery skips only retired or fully indexed commits",
             "step::needs_index(commit.last.0, retired.0, covered)",
             "step::needs_index(commit.first.0, retired.0, covered)"),
            ("archive recovery skips only retired or fully indexed commits",
             "step::covered(commit.first.0, commit.last.0, start.0, end.0)",
             "step::covered(commit.first.0, commit.first.0, start.0, end.0)"),
            ("archive progress follows publication of the pack and its keys",
             "self.archive_pack(archive, commits).await?;",
             "let _ = self.archive_pack(archive, commits).await;"),
            ("archive progress follows publication of the pack and its keys",
             "publication.keys.publish().await?;",
             "let _ = publication.keys.publish().await;"),
            ("retirement and indexed ranges come from the same manifest",
             "manifest.packs.iter().map(|pack| (pack.range.first, pack.range.last))",
             "manifest.packs.iter().map(|pack| (Lsn(1), pack.range.last))"),
            ("a pack below the floor stays until every retry in it has expired",
             "lapse::answering(time, RECEIPT_RETENTION, lower)", "lapse::answering(time, std::time::Duration::ZERO, lower)"),
            ("a pack below the floor stays until every retry in it has expired",
             "before: floor.min(Lsn(rtdb_storage_encoding::counter::next_or_last(passed.0)))", "before: floor"),
            ("a pack below the floor stays until every retry in it has expired",
             "whole_prefix(&manifest.packs, passed, manifest.seek(floor))", "manifest.seek(floor)"),
            ("a pack below the floor stays until every retry in it has expired",
             "return Ok(EvidenceBound { before: pack.range.first, until });", "passed = pack.range.last;"),
            ("a history is accounted for only through whole packs",
             "whole_through(&manifest.packs, manifest.retired_through, through)", "true"),
            ("the forget_deleted cursor preserves the manifest observation",
             "if !deleted.contains(&self.key(pack.range)?) { return Ok(index); }", "if !deleted.contains(&self.key(pack.range)?) { continue; }"),
            ("the forget_deleted cursor preserves the manifest observation",
             "manifest.packs.drain(..count);\n            if self.replace_manifest(&manifest, tag).await? { return Ok(()); }",
             "manifest.packs.drain(..count);\n            if self.replace_manifest(&manifest, None).await? { return Ok(()); }"),
            ("the retired mark passes no gap",
             "            let count = whole_prefix(&manifest.packs, manifest.retired_through, count);\n", ""),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_archive_retirement_carries_the_raised_lsn(self):
        shell = "archive-floor-coordinates"
        self.check_rejected_replacements(
            shell, "retirement takes only the manifest prefix before the floor",
            "manifest.packs[..manifest.seek(floor)].iter().map(|pack| self.key(pack.range))",
            ("manifest.packs[..=manifest.seek(floor)].iter().map(|pack| self.key(pack.range))",),
        )
        law = "only a parsed pack in this archive is judged against the supplied floor"
        self.check_rejected_replacements(
            shell, law, "owned.name(key.as_str())", ("Some(key.as_str())",),
        )
        self.check_rejected_replacements(
            shell, law, "range.below_floor(floor)", ("true", "range.below_floor(Lsn(u64::MAX))"),
        )
        self.check_rejected_replacements(
            shell, "an archive upload at the floor is retained by its physical end",
            "        self.last.0 < floor.0\n", ("        self.last.0 <= floor.0\n", "        self.first.0 < floor.0\n"),
        )

    def test_reclamation_uses_the_logical_frontier_for_the_floor_anchor(self):
        for law, original, mutant in (
            ("root retirement excludes the restore basis at the floor",
             "version: info.version_frontier.map(|version| version.0),", "version: Some(info.through.0),"),
            ("root retirement excludes the restore basis at the floor",
             "claimed: input.claimed_keys.contains(&info.key),", "claimed: false,"),
            ("root ranking admits the published version frontier with the physical root coordinates",
             "version_frontier: Some(root.root_publish.frontier),",
             "version_frontier: Some(Version(root.through.0)),"),
            ("root ranking carries a typed restorable version",
             "pub restorable_version: Version,", "pub restorable_version: u64,"),
        ):
            shell = "restorable-floor" if law == "root retirement excludes the restore basis at the floor" else "root-ranking-coordinates"
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_log_progress_ports_carry_physical_positions(self):
        for law, original, mutant in (
            ("writer publishes the applied LSN from the installed state",
             "let head = state.head;", "let head = state.head.0;"),
            ("writer publishes the applied LSN from the installed state",
             "self.seat.phase.install(state);\n        self.publish_exact_mirror();", ""),
        ):
            self.check_rejected_replacements("log-progress-coordinates", law, original, (mutant,))

    def test_mirror_publication_pairs_the_ready_position_with_its_durable_basis(self):
        law = "writer publishes the applied LSN from the installed state"
        for original, mutant in (
            ("mirror_source_step(self.seat.phase.ready(), self.unread_erase())",
             "mirror_source_step(self.seat.phase.prefix(), self.unread_erase())"),
            ("mirror_source_step(self.seat.phase.ready(), self.unread_erase())",
             "mirror_source_step(self.seat.phase.ready(), None)"),
            ("let next = source.and_then(|state| {", "let next = self.seat.phase.ready().and_then(|state| {"),
            ("state.capture_basis(durable.head().clone())", "Ok(durable.head().clone())"),
            ("self.database_id(), state.head, applied, &self.erasure_reader,",
             "self.database_id(), Lsn(0), applied, &self.erasure_reader,"),
            ("self.database_id(), state.head, applied, &self.erasure_reader,",
             "self.database_id(), state.head, state.transactions.head().clone(), &self.erasure_reader,"),
            ("let previous = std::mem::replace(&mut *self.exact_mirror.write()",
             "if next.is_none() { return; } let previous = std::mem::replace(&mut *self.exact_mirror.write()"),
            ("std::mem::replace(applied, head) != head", "std::mem::replace(applied, Lsn(0)) != head"),
        ):
            self.check_rejected_replacements("log-progress-coordinates", law, original, (mutant,))

    def test_exact_mirror_retains_and_returns_a_physical_position(self):
        for law, original, mutant in (
            ("the mirror stores the confirmed LSN beside the versioned head",
             "committed_lsn: Lsn,\n    head: Arc<MirrorHead>,", "committed_lsn: u64,\n    head: Arc<MirrorHead>,"),
            ("the mirror stores the confirmed LSN beside the versioned head",
             "pub committed_lsn: Lsn,", "pub committed_lsn: u64,"),
            ("the mirror stores the confirmed LSN beside the versioned head",
             "Some(Self { database_id, committed_lsn, head:", "Some(Self { database_id, committed_lsn: Lsn(0), head:"),
            ("the mirror stores the confirmed LSN beside the versioned head",
             "Some(Self { database_id, committed_lsn, head:", "Some(Self { database_id: [0; 16], committed_lsn, head:"),
        ):
            self.check_rejected_replacements("log-progress-coordinates", law, original, (mutant,))

    def test_a_birth_record_opens_only_the_cut_it_was_born_at(self):
        for law, original, mutants in (
            ("a birth record opens only the cut it states, for the database it names",
             "BirthWord::Holds => Ok(CutOpening::Inherited { birth, through: inherited }),", ("BirthWord::Holds => Ok(CutOpening::Birth(birth)),",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "let birth = frame.birth(facts)?.forked().ok_or_else(invalid)?;", ("let birth = frame.forked_birth(facts)?;",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "evidence.certificate.is_some(), evidence.sealed.as_ref(), evidence.frame.as_ref(),",
             ("false, evidence.sealed.as_ref(), evidence.frame.as_ref(),",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "step::anchor_matches(anchor.frame_digest.as_ref(), &frame.opening.header.digest())",
             ("step::anchor_matches(anchor.frame_digest.as_ref(), anchor.frame_digest.as_ref())",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "step::anchor_matches(&birth.child().0, &database)", ("step::anchor_matches(&database, &database)",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "opened: facts.imported(&frame.verified_opening().map_err(Invalid::anomaly)?)?.is_some(),",
             ("opened: true,",)),
            ("a birth opened for a read is the first frame of its log and names this database",
             "step::birth_root(source).ok_or_else(invalid)?", ("frame.genesis_root()",)),
            ("a read of the birth cut names exactly the signed cut and its time",
             "if !step::anchor_matches(&cut.database, &database) { return Err(Invalid::Identity.anomaly()); }\n    let (frame, birth)",
             ("let (frame, birth)",)),
            ("an inherited page never ends above the birth cut",
             "if !step::anchor_matches(&cut.database, &database) { return Err(Invalid::Identity.anomaly()); }\n    if !step::real_position",
             ("if !step::real_position",)),
            ("a read of the birth cut names exactly the signed cut and its time",
             "step::birth_end(cut.position, cut.time_micros, point.cut.basis.position(), point.time_micros())",
             ("step::inherited_end(cut.position, cut.time_micros, point.cut.basis.position(), point.time_micros())",
              "step::birth_end(cut.position, Some(point.time_micros()), point.cut.basis.position(), point.time_micros())")),
            ("an inherited page never ends above the birth cut",
             "if !step::real_position(cut.position)", ("if false",)),
            ("an inherited page never ends above the birth cut",
             "step::inherited_end(cut.position, cut.time_micros, point.cut.basis.position(), point.time_micros())",
             ("step::inherited_end(cut.position, cut.time_micros, u64::MAX, point.time_micros())",
              "step::inherited_end(cut.position, Some(point.time_micros()), point.cut.basis.position(), point.time_micros())")),
            ("a page with evidence never crosses the cut its database was born at",
             "cap = cap.into_iter().chain(inherited).min();", ("cap = cap.into_iter().min();",)),
            ("an ordinary read check refuses the evidence of a birth",
             "        _ => Err(invalid()),\n    }\n}\n\n/// The signed birth", ("        _ => Ok(None),\n    }\n}\n\n/// The signed birth",)),
            ("a stated version is compared with the version its frame states, never with a log position",
             "seal_evidence::exact_version_frame(&cut.database_id, Version(at), evidence, frame, facts)",
             ("sealed(Some(evidence), at)",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, mutants)

    def test_cut_evidence_keeps_versions_typed_at_the_log_and_stream_ports(self):
        for law, original, mutant in (
            ("restore forwards its typed cut into birth evidence",
             "is_committed_birth(packet, database, version, time_micros, log)",
             "is_committed_birth(packet, database, Version(0), time_micros, log)"),
            ("receipt and restore project a version through the writer's stream map",
             "fn cut_lsn(&self, version: Version) -> Result<Lsn>",
             "fn cut_lsn(&self, version: u64) -> Result<Lsn>"),
            ("a fork point projects its version through the parent's own stream map",
             "Position { version: Version },", "Position { version: u64 },"),
            ("a fork point projects its version through the parent's own stream map",
             "stream.own_lsn(version)", "Ok(Lsn(version.0))"),
        ):
            self.check_rejected_replacements("cut-coordinate-ports", law, original, (mutant,))

    def test_collection_cannot_delete_before_the_floor_raise_completes(self):
        awake = (
            "self.advance_history_floor(self.database.authority()?).await?;\n"
            "        if let Err(error) = self.database.end_lapsed_answers().await {\n"
            "            tracing::warn!(database = %self.database.options.database, code = %error.code.name, \"The answers that have lapsed stay until the next pass\");\n"
            "        }\n"
            "        self.database.options.reclaim.collect(self.database.log(), self.database.options.database).await"
        )
        awake_early = (
            "let raise = self.advance_history_floor(self.database.authority()?);\n"
            "        self.database.options.reclaim.collect(self.database.log(), self.database.options.database).await?;\n"
            "        raise.await.map(drop)"
        )
        parked = (
            "let seen = self.raise_parked_floor(seen).await?;\n"
            "        self.collect_confirmed(&seen).await"
        )
        parked_early = (
            "let collected = self.collect_confirmed(&seen).await?;\n"
            "        self.raise_parked_floor(seen).await?;\n"
            "        Ok(collected)"
        )
        self.check_rejected_replacements(
            "restorable-floor", "awake collection waits for the authorized floor raise before requesting reclamation", awake, (awake_early,),
        )
        self.check_rejected_replacements(
            "restorable-floor", "parked collection waits for the raise and uses the returned standing", parked, (parked_early,),
        )
        self.check_rejected_replacements(
            "restorable-floor", "parked collection waits for the raise and uses the returned standing",
            "Ok(SeenDatabase { standing, ..seen })", ("Ok(seen)",),
        )

    def test_prepared_retention_needs_the_checked_standing_and_lease(self):
        projected = "the policy checkpoint certifies the projected lane and reader lease"
        policy = "the policy floor checks the settled writer and unchanged holds before raising the floor"
        for law, original, replacement in (
            (projected, "self.pin.map(|pin| pin.0)", "None"),
            (projected, "head.meta.oldest_pin().map(|pin| pin.0)", "None"),
            (policy, 'same_holds: self.database.retention_still_applies(&prepared.snapshot),', "same_holds: true,"),
            (policy, "same_pin: self.database.pinned_floor_time() == prepared.pin,", "same_pin: true,"),
            (policy, "if !stays_in_force(now) { return Ok(false); }", ""),
            (projected, "reader, self.in_force.position)?", "reader, floor.position)?"),
            (projected, "CertifiedRoot::of(root, &self.cut)?", "CertifiedRoot::of(root, &other_cut)?"),
            (policy, "super::floor_of(&standing) == prepared.in_force,", "true,"),
            (policy, "if !self.settled_for_flush(epoch)? {", "if false {"),
            (policy, "put_floor(&standing, prepared.floor)", "put_floor(&standing, prepared.in_force)"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_a_floor_raise_is_judged_at_the_floor_frame_log_position(self):
        """Engine audit A9 measures the floor in versions and the cold cut in log positions."""
        awake = "awake collection waits for the authorized floor raise before requesting reclamation"
        raise_floor = "the writer raises the floor at its own frame against the observed standing revision"
        map_ = "the signed floor uses the aligned stream position for its version"
        parked = "a parked floor raise is judged at the log position of the floor's signed home frame (engine audit A9)"
        for law, original, replacement in (
            (awake, "seat.closed() || seat.authority() != writer_epoch", "seat.closed()"),
            (awake, "seat.closed() || seat.authority() != writer_epoch", "seat.authority() != writer_epoch"),
            (awake, "self.database.put_floor(&standing, floor).await?", "Some(floor)"),
            (raise_floor, "frame: self.require_prefix()?.floor_lsn(position)?", "frame: Lsn(position.0)"),
            (raise_floor, "standing.revision, raise, None", "other.revision, raise, None"),
            (raise_floor, "Ok(Some(floor_of(&standing)))", "Ok(Some(floor))"),
            (map_, "self.stream.own_lsn(version)", "Ok(Lsn(version.0))"),
            (parked, "root.digest() == *digest,", "true,"),
            (parked, "error.code == crate::errors::ROOT_DAMAGED,", "true,"),
            (parked, "self.parked_floor_candidate(db, root).await?", "Some(seen.floor())"),
            (parked, "archive.home(position, through)", "archive.home(position, Lsn(u64::MAX))"),
            (parked, "RaisedFloor { position, time_micros: candidate.time_micros, frame }",
             "RaisedFloor { position, time_micros: candidate.time_micros, frame: Lsn(candidate.position) }"),
            (parked, "raise_floor(db, seen.standing.revision, floor, Some(through))",
             "raise_floor(db, seen.standing.revision, floor, None)"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_restorable_floor_retains_its_root_and_original_batch(self):
        loss = "collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop"
        for law, original, replacement in (
            ("every pack at the inclusive floor stays", "index_step::seek(&self.packs, self.retired_through, position)",
             "index_step::seek(&self.packs, self.retired_through, Lsn(position.0 + 1))"),
            ("root retirement excludes the restore basis at the floor",
             "ordered.len(), floor,", "ordered.len(), kernel_step::RestoreFloor { version: u64::MAX, ..floor },"),
            ("root retirement is bounded by the standing floor position and time", "let restorable = seen.floor();",
             "let restorable = RestorableFloor::default();"),
            ("root retirement is bounded by the standing floor position and time", "parked_through.is_none(), parked_through.map_or", "false, parked_through.map_or"),
            ("root retirement is bounded by the standing floor position and time",
             "restorable.time_micros, catalog.fold().read_floor().0,", "None, catalog.fold().read_floor().0,"),
            ("root retirement is bounded by the standing floor position and time",
             "meta.as_ref().map(|meta| meta.readable_window().as_micros()), newest.root_publish.reader_lease_floor.0,",
             "None, newest.root_publish.t_through.0,"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "if !present_recovery_basis(seen, newest)?", "if false"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "let same_root = *digest == rtdb_log::root_digest(&body);", "let same_root = true;"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "pin_floor.map(|pin| pin.0), scoped_hold_floor.map(|held| held.0),", "None, None,"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "root_serves_pruned_floor(newest, catalog, required, raised.time)",
             "root_serves_pruned_floor(newest, catalog, 0, raised.time)"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             ".home(Version(required), newest.through).await?.is_none()", ".home(Version(required), newest.through).await?.is_some()"),
            ("root retirement receives the confirmed database observation",
             "self.transfer_rooted_writers(&mut family, db, &records).await?;", ""),
            ("root retirement receives the confirmed database observation", "self.witnessed_lower(db).await, seen,",
             "self.witnessed_lower(db).await, &other,"),
            ("archive retirement uses only the confirmed floor frame",
             "seen.and_then(|seen| seen.standing.floor).map(|floor| floor.frame)",
             "seen.and_then(|seen| seen.standing.floor).map(|floor| Lsn(floor.position.0))"),
            ("archive retirement uses only the confirmed floor frame",
             "archive_floor_bound(seen).unwrap_or(Lsn(0))", "Lsn(u64::MAX)"),
            ("the writer passes its log and database into reclamation", "self.reclaim.collect(&self.domain_floor(), log, database).await",
             "self.reclaim.collect(&self.domain_floor(), log, Uuid::nil()).await"),
            ("the cell collection bridge forwards the same log and database", "self.reach.collect(&self.erasure_for(floor), log, database).await",
             "self.reach.collect(&self.erasure_for(floor), log, Uuid::nil()).await"),
            ("the collection seam observes the requested database through the supplied log",
             "reclamation.look(database).await?", "reclamation.look(Uuid::nil()).await?"),
            ("the collection seam observes the requested database through the supplied log",
             "reclamation.collect_confirmed(&seen).await.map(drop)", "reclamation.collect_confirmed(&other).await.map(drop)"),
            (loss, "self.time.state(id).await", "self.time.state(DatabaseId::from(Uuid::nil())).await"),
            (loss, "self.time.verify_loss(DatabaseId::from(database), &proof)",
             "self.time.verify_loss(DatabaseId::from(Uuid::nil()), &proof)"),
            (loss, "let Some(lost) = self.read_loss(database).await? else {\n"
             "            return Ok(Collected { deleted: 0, pending: 1, revisit: None });\n        };",
             "let Ok(Some(lost)) = self.read_loss(database).await else { return self.collect_standing(seen).await };"),
            (loss, "read.map(Some)", "Ok(read.ok())"),
            (loss, "self.collect_after_head(seen.database, lost, Some(seen)).await",
             "self.collect_after_head(Uuid::nil(), lost, Some(seen)).await"),
            (loss, "if !lost && self.certify_history_collection(seen, collected.pending).await?",
             "if self.certify_history_collection(seen, collected.pending).await?"),
            ("a retry reads the original receipt position",
             "if !opens_frame(receipt) { return Ok(None); }\n        let head = adapter::Head",
             "let head = adapter::Head"),
            ("a retry reads the original receipt position", "self.cut_lsn(receipt.basis.version())?",
             "self.cut_lsn(receipt.basis.position() + 1)?"),
            ("a retry reads the original receipt position",
             "TimedCut { basis: receipt.basis, system_time: receipt.system_time }",
             "TimedCut { basis: receipt.basis, system_time: Timestamp(0) }"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_a_trim_basis_and_the_recovery_copies_keep_their_checks(self):
        for law, original, replacement in (
            ('the collection receipt is bounded by the settled segment frontier',
             "Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),",
             "Covered::Damaged(..) => return Ok(HistoryWriter::NotNeeded),"),
            ("a prune owed by an awake database goes to its writer on whichever node it sits",
             "mover.maintain(db, &MaintenanceWork::PruneHistory).await?;", "mover.prune_parked_history(db).await?;"),
            ("a prune owed by an awake database goes to its writer on whichever node it sits",
             "self.drive_history_writer(db, observed.stage(), mover).await", "self.drive_history_writer(db, Stage::Cold, mover).await"),
            ("the writer asked for a prune drives it and stays in its tenure",
             "self.prune_seated(db, &seat).await?;", ""),
            ("only an attempt that never bore its database is disposed of without the proof that its keys are gone",
             "log == LogRetirement::default(), log.whole(), leases)", "true, log.whole(), leases)"),
            ('a trim basis is a registered root that reads back intact and that the log installed', "register.select(evidence)", "Some(evidence)"),
            ('a trim basis is a registered root that reads back intact and that the log installed', 'if !bytes.is_some_and(|image| root.matches(&image)) {', 'if bytes.is_none() {'),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_only_the_covered_log_calls_reach_a_destruction_of_records(self):
        for law, original, replacement in (
            ("a stored ending is read back from its records, which must agree",
             "disposal_step::agreed(&endings)", "disposal_step::agreed(&endings[..1])"),
            ("a released loss needs the stored record of a declared loss",
             "stored.ending.loss_end(lost.end().0).map_err(|_| malformed_disposal())?",
             "lost.end().0"),
            ("a root register goes only with its database's stored ending",
             "delete_root_register(&self, ended: &StoredEnding,", "delete_root_register(&self, ended: &Tombstone,"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))
        for law, original, replacement in (
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "self.request_trim(basis, accounted).await?",
             "log.maintenance.trim_through(&name, through, basis.named()).await"),
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "self.request_trim(basis, accounted).await?", "log.maintenance.shred_through(&name, through).await?"),
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "self.request_trim(basis, accounted).await?", "log.maintenance.dispose_log(&name).await"),
        ):
            self.check_forbidden_replacements("restorable-floor", law, original, (replacement,))

    def test_a_log_goes_only_as_far_as_it_was_given_up_and_never_ahead_of_the_stored_row(self):
        for law, original, replacement in (
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             'if !accounted.covers(database, through) { return Err(malformed_retirement()); }', ''),
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             'step::trim_receipt_step(installed.cursor() == cursor,', 'step::trim_receipt_step(true,'),
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             'row.requested, cursor.through().0) { return Ok(row); }', 'row.requested, row.requested) { return Ok(row); }'),
            ('what is given up is stored before the log is asked to drop it',
             'let row = self.request_trim(basis, accounted).await?;', 'let row = self.log_retirement(cursor.database().uuid()).await?;'),
            ('what is given up is stored before the log is asked to drop it',
             'let row = self.edit_log_retirement(database, |row| row.end_at(end)).await?;', 'let row = self.log_retirement(database).await?;'),
            ("an edit of what is given up replaces only the row it was made on",
             "self.write_tagged_bytes(&key, tag.as_ref(), next.encode()?)", "self.write_tagged_bytes(&key, None, next.encode()?)"),
            ("an edit of what is given up replaces only the row it was made on",
             "step::finish_edit(outcome, next)", "Some(next)"),
            ("an edit of what is given up replaces only the row it was made on",
             "step::observation_step(observed, LogRetirement::default())", "step::observation_step(None, LogRetirement::default())"),
            ("an ended log goes only for its own database and at the one end stored for it",
             'if end < self.requested || self.ending.is_some_and(|prior| prior.end != end) {', 'if end < self.requested {'),
            ("an ended log goes only for its own database and at the one end stored for it",
             'let (database, end) = (release.database, release.end);', 'let (database, end) = (release.successor.unwrap_or(release.database), release.end);'),
            ("an ended log goes only for its own database and at the one end stored for it",
             'row.ending.as_mut().filter(|e| e.end == end)', 'row.ending.as_mut()'),
            ('a log counts as unreadable only from the confirmed end of the whole of it',
             'until: end.confirmed_at?.as_micros()', 'until: end.confirmed_at.map_or(0, |at| at.as_micros())'),
            ('a log counts as unreadable only from the confirmed end of the whole of it',
             'whole, now.lower().0)', 'whole, now.upper().0)'),
            ('a log counts as unreadable only from the confirmed end of the whole of it',
             'step::first_retained(self.confirmed, self.requested, ', 'step::first_retained(self.requested, self.requested, '),
            ('a log counts as unreadable only from the confirmed end of the whole of it',
             'let whole = self.whole().map(|end| (end.end, end.until));', 'let whole = self.ending.map(|end| (end.end, now.lower().0));'),
            ('a parked log is given up under the basis of its own seal, and only over accounted history with a collection armed',
             ".trim_basis(log, evidence, self.database.options.parent_roots.as_ref()).await", ".trim_basis(log, evidence, None).await"),
            ('a parked log is given up under the basis of its own seal, and only over accounted history with a collection armed',
             "self.trim_basis(log, TrimEvidence::Parked(seal.clone())).await?", "self.trim_basis(log, evidence).await?"),
            ('a parked log is given up under the basis of its own seal, and only over accounted history with a collection armed',
             'records.request_trim(basis, &accounted).await?;', ""),
            ('a parked log is given up under the basis of its own seal, and only over accounted history with a collection armed',
             'self.arm_collection(options.database).await?;\n        records.retire_through(', "records.retire_through("),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_terminal_disposal_cannot_substitute_the_local_clock_for_keeper_time(self):
        witnessed = "self.time.observe().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })"
        self.check_rejected_replacements(
            "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
            witnessed, ("Some(Witness { lower: (self.storage.options().clock)(), upper: (self.storage.options().clock)() })",),
        )
        for original, replacement in (
            ("let lineage_destroyed = matches!(birth_records::database_destroyed(self.storage.store(), self.storage.families(), ended.database()).await, Ok(true));",
             "let lineage_destroyed = false;"),
            ("let tombstone_present = matches!(self.storage.disposed(ended.database()).await, Ok(true));", "let tombstone_present = false;"),
            ("retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)", "Some(ended.retain_until()?)"),
            ("collector_step::hold_released(tombstone_present, lineage_destroyed)", "tombstone_present"),
        ):
            self.check_rejected_replacements(
                "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
                original, (replacement,),
            )

    def test_terminal_disposal_cannot_take_the_duration_from_the_request(self):
        self.check_rejected_replacements(
            "terminal-disposal", "hold settlement uses the registered duration and the keepers' sealing time",
            "Duration::from_secs(evidence.retain_for)", ("Duration::from_secs(0)",),
        )

    def test_terminal_disposal_cannot_defer_an_erasure_deadline(self):
        judge = "swap.judge_punctures(marking.as_ref(), domain, issuer, position, entry.erase_by, &mut outcome).await?;"
        self.check_rejected_replacements(
            "terminal-disposal", "erasure rewrites and judges punctures against the ledger deadline even on held roots",
            judge, (judge.replace("entry.erase_by", "entry.erase_by.max(hold_until)"),),
        )
        rewrite = "swap.rebuild(erased, wait, family, writer_epoch, members, covered, entry.erase_by, content, &intent).await {"
        self.check_rejected_replacements(
            "terminal-disposal", "erasure rewrites and judges punctures against the ledger deadline even on held roots",
            rewrite, (rewrite.replace("entry.erase_by", "entry.erase_by.max(hold_until)"),),
        )

    def test_terminal_hold_uses_opposite_ends_for_grant_and_lapse(self):
        self.check_rejected_replacements(
            "terminal-disposal", "settlement measures the hold on the keepers and publishes its expiry with the decision",
            "ValidatedClockBounds::DEFAULT).await?.hi_micros();", ("ValidatedClockBounds::DEFAULT).await?.lo_micros();",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "fork admission reads the hold, checks its keeper bound and floor, and leaves its deadline untouched",
            "Some(witness.safe_lower())", ("Some(WitnessedLower::from_persisted_widened(Timestamp(witness.hi_micros())))",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "fork admission reads the hold, checks its keeper bound and floor, and leaves its deadline untouched",
            "before(Timestamp(until), witness.safe_upper())",
            ("before(Timestamp(until), WitnessedUpper::from_widened(Timestamp(witness.lo_micros())))",),
        )

    def test_terminal_disposal_cannot_renew_a_parents_hold_for_a_child(self):
        self.check_rejected_replacements(
            "terminal-disposal", "fork admission reads the hold, checks its keeper bound and floor, and leaves its deadline untouched",
            "Retention::Retained => Ok(true),",
            ("Retention::Retained => { self.renew_terminal_hold(parent, until).await?; Ok(true) },",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "reserved forks use the retained terminal cut gate",
            "if self.retains_cut(observed, version).await? { return Ok(()); }",
            ("return Ok(());",),
        )

    def test_terminal_disposal_cannot_unlink_a_childs_reachable_pages(self):
        self.check_rejected_replacements(
            "reclaim-wiring", "the disposal sweep deletes only on the kernel Delete",
            "let decision = match family.decide(db_id, key, None, no_claims, true, ReachReaders::Any).await {", ("let decision = match Ok::<_, rtdb_value::error::Anomaly>(RemovalDecision::Keep(KeepReason::LiveClaim)) {",),
        )
        self.check_rejected_replacements(
            "reclaim-wiring", "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
            "match family.decide(db, key, at, no_claims, false, readers).await? {",
            ("match RemovalDecision::Keep(KeepReason::LiveClaim) {",),
        )

    def test_terminal_disposal_cannot_treat_a_group_destroy_as_a_database_destroy(self):
        self.check_rejected_replacements(
            "terminal-disposal", "only the key home's whole-lineage destruction witnesses a database destroy",
            "secrets.destroyed(birth.founder()).await", ("secrets.destroyed(database).await",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "the key home checks retirement of the exact founder lineage",
            "self.keys.retired(LineageId(founder.into_bytes())).await",
            ("self.keys.retired(LineageId([0; 16])).await", "Ok(true)"),
        )

    def test_collection_keeps_registered_open_edge_and_cold_birth_roots(self):
        law = "live registry open edges and birth roots all count as current"
        for original, mutant in (
            ("cut.live.retain(|&(_, at, _)| at != 0);",
             ""),
            ("cut.live.extend(fork_pins.iter().copied());",
             ""),
            ("live: checkpoint.protected().map(|&(at, digest)| (member, at, digest)).collect(),",
             "live: BTreeSet::new(),"),
            ("Some((fork.catalog_owner(), fork.catalog_at().0, fork.catalog_root().digest))",
             "None"),
            ("cut.live.extend(birth);",
             ""),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (mutant,))

    def test_seat_roll_reseals_only_definitely_absent_batches(self):
        for law, original, mutant in (
            ("a reported segment must match one side of the observation on an open seat",
             "!closed && (before == reported || after == reported)", "before == reported || after == reported"),
            ("only fencing or disappearance ends the writer on refusal",
             "StorageRefusal::Fenced | StorageRefusal::Gone | StorageRefusal::NotFound", "StorageRefusal::Gone"),
            ("closing the seat excludes new sends under the same lock",
             "if held.closed { return Err(StorageRefusal::Fenced); }", ""),
            ("the backend receives the submitted generation and reports a roll separately from an unknown claim",
             "sending.seat.writer.append_on(generation, batch)", "sending.seat.writer.append_on(sending.seat.generation(), batch)"),
            ("the backend receives the submitted generation and reports a roll separately from an unknown claim",
             "AppendOutcome::NeedsRoll(_) => Landing::Rolled", "AppendOutcome::NeedsRoll(_) => Landing::Unknown"),
            ("the seat adopts the backend generation and parks through its own writer",
             "self.held().generation = generation;", ""),
            ("only a rolled serial append retries its returned batch under the adopted generation",
             "self.seat.adopt_generation();", ""),
            ("only a rolled serial append retries its returned batch under the adopted generation",
             "batch = *rolled;", "return Err(failed.into_error());"),
            ("a generation change reseals the same writes and checks the fence before sending",
             "if send_step::needs_reseal(batch.generation.epoch().0, generation.epoch().0, batch.generation.bytes() == generation.bytes()) {", "if false {"),
            ("a generation change reseals the same writes and checks the fence before sending",
             "let sent = match self.seat.admits().await {", "let sent = match Ok(()) {"),
            ("a generation change reseals the same writes and checks the fence before sending",
             "let cut = acknowledged::Cut { epoch: generation.epoch(), ..cut };", ""),
            ("an overdue append closes the seat and only a roll returns the batch as rolled",
             "Landing::Rolled => Err(AppendFailed::Rolled(Box::new(batch)))", "Landing::Rolled => Err(AppendFailed::Unknown(error))"),
            ("an overdue append closes the seat and only a roll returns the batch as rolled",
             "seat.close();\n                    Landing::Unknown", "Landing::Rolled"),
            ("the actor drains the burst before adopting a roll and restoring retry order",
             "retry_step(&ends, rolled, *resent, stage.is_stopped())", "Some(false)"),
            ("the actor drains the burst before adopting a roll and restoring retry order",
             "AppendFailed::Unknown(_) => Ended::MayHold", "AppendFailed::Unknown(_) => Ended::Absent"),
            ("the actor drains the burst before adopting a roll and restoring retry order",
             "if rolled && let Some(seat) = database.db_log.seat() { seat.adopt_generation(); }", ""),
            ("a later commit behind a failed append makes the burst uncertain",
             "Ok(_) => AppendFailed::Unknown(AttemptError::Local(order_error(\"A batch committed behind one that failed\")))", "Ok(_) => continue"),
            ("a roll preserves the retry budget but never retries a possible commit or a stopped burst",
             "holds_none(ends) && !resent && !stopped", "!resent && !stopped"),
            ("a roll preserves the retry budget but never retries a possible commit or a stopped burst",
             "Some(if rolled { resent } else { true })", "Some(!rolled)"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_seat_visits_preserve_identity_and_retry_failed_maintenance(self):
        for law, original, mutant in (
            ("only the last request on the same seat schedules an immediate idle visit",
             "let visit = *requests == 0;", "let visit = false;"),
            ("only the last request on the same seat schedules an immediate idle visit",
             "visit && self.schedule(id, now)", "visit && self.schedule(id, now + MIN_TICK)"),
            ("only the last request on the same seat schedules an immediate idle visit",
             "if !seat.ptr_eq(&Arc::downgrade(&seated.seat)) { return false; }\n        let Usage::Serving(requests)", "let Usage::Serving(requests)"),
            ("the last use notifies the writer tick when the schedule changes",
             "residency.residency.rescheduled.notify_one();", ""),
            ("only the matching idle seat can enter parking and a refusal settles it",
             "|| tenancy.usage != Usage::Serving(0)", ""),
            ("only the matching idle seat can enter parking and a refusal settles it",
             "self.acts.park_seat(Db(db_id.uuid()), expected)", "self.acts.park(Db(db_id.uuid()))"),
            ("the visit checks standing and maintenance before parking and retries a failed park",
             "self.release_withdrawn(db, &serving).await;", ""),
            ("the visit checks standing and maintenance before parking and retries a failed park",
             "self.visit_soon_for(db_id, serving);\n                true", "false"),
            ("the next visit belongs to the same seat and accounts for idle and standing deadlines",
             "let Some((_, tenancy)) = holdings.get(&db_id).filter(|(seated, _)| Arc::ptr_eq(&seated.seat, serving))", "let Some((_, tenancy)) = holdings.get(&db_id)"),
            ("standing and maintenance failures defer parking and schedule another visit",
             "self.read_standing_for(db, serving, now).await", "Ok(())"),
            ("standing and maintenance failures defer parking and schedule another visit",
             "self.plan_jobs_for(db_id, Some(serving)).await", "Ok(())"),
            ("only the observed seat advances the standing clock after stale seats are released",
             "self.acts.release_stale(db, &DispatchBudget::standard(&self.monotonic)).await?;", ""),
            ("the visit keeps tenancy while releasing the matching withdrawn seat",
             "self.acts.release_withdrawn(db, expected).await", "Ok(())"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_fork_keeps_the_admitted_basis_and_applied_ceiling(self):
        for law, original, mutant in (
            ("a fork keeps an admitted birth and caps selection at the refreshed head in application coordinates",
             "(Some(admitted), _) => admitted,", ""),
            ("a fork keeps an admitted birth and caps selection at the refreshed head in application coordinates",
             "self.fork_reaching(child, from, valid_time, admitted)", "self.fork_reaching(child, from, None, admitted)"),
            ("a fork keeps an admitted birth and caps selection at the refreshed head in application coordinates",
             "self.open_pinned_fork(registered, child, from, Some(frontier))", "self.open_pinned_fork(registered, child, from, None)"),
            ("a fork keeps an admitted birth and caps selection at the refreshed head in application coordinates",
             "self.fork_cut(registered.at_cut(&parent)?, from, ceiling)", "self.fork_cut(registered.at_cut(&parent)?, from, None)"),
            ("head and bitemporal forks preserve their requested coordinates",
             "step::bitemporal_cut(system_time.map(|time| time.0), position)", "step::bitemporal_cut(None, None)"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_a_call_takes_only_a_checkpoint_that_was_made(self):
        shell = "checkpoint-made"
        law = "a parked object binds its own root cut to the parking epoch and database"
        self.check_rejected_replacements(
            shell, law, "parked_cut(image.basis.own(), matches!(image.decode()?, ColdRoot::Root(_)))",
            ("parked_cut(image.basis.own(), true)", "image.basis.own()"),
        )
        self.check_rejected_replacements(
            shell, 'recovery folds from the durable root only once its object is read back and matches',
            'intact(root.matches(&bytes))?;', ('',),
        )
        for law, original, mutants in (
            ("a cut root is stored from its own image under the parking epoch before the park takes its object",
             "put_cold(store, database, epoch.epoch.0, &image).await?;", ("put_cold(store, database, 0, &image).await?;",)),
            ("a cut root is stored from its own image under the parking epoch before the park takes its object",
             "let image = ColdImage::own(database, &self.0)?;", ("let image = ColdImage::own(uuid::Uuid::nil(), &self.0)?;",)),
            ("a published cut comes from the registered object of the same database",
             "let Some(cut) = own_cut(&image, through)?.copied() else { return Ok(None) };",
             ("let cut = image.basis.own().copied().unwrap();",)),
            ("a published cut comes from the registered object of the same database",
             "owned_by(db.as_u128(), Some(cut.database.as_u128()))", ("true",)),
            ("a published cut comes from the registered object of the same database",
             ".filter(|entry| entry.root().0 <= through.0)", ("", ".filter(|entry| entry.root().0 < through.0)")),
            ("a published cut comes from the registered object of the same database",
             "if let Some((_, image)) = Self::carried_image(store, db, entry, RootNamed::Catalog(entry.root().1)",
             ("if let Some((_, image)) = Self::carried_image(store, db, entry, RootNamed::Catalog([0; 32])",)),
            ("a park's root is cut from a folded head whose rows are all in files, once its pages are written",
             "        if !head.live().last_writes().is_empty() { return Err(unflushed()); }\n        let told", ("        let told",)),
            ("the park cuts the applied chain and masking mark at the same end it sends to the seat",
             "chain_at(version)", ("chain_at(Version(0))",)),
            ("the park cuts the applied chain and masking mark at the same end it sends to the seat",
             "end, chain, last_masking, history_floor", ("end, chain, end, history_floor",)),
            ("the park cuts the applied chain and masking mark at the same end it sends to the seat",
             "parked.map_err(MutationError::anomaly)?;", ("",)),
            ("the park cuts the applied chain and masking mark at the same end it sends to the seat",
             "seat.park(end.through, stored.image.digest())", ("seat.park(opened, stored.image.digest())",)),
            ("the seat forwards the exact end and digest to its writer",
             "self.writer.park(through, digest).await", ("self.writer.park(through, [0; 32]).await",)),
            ("a park succeeds only on the requested sealed position and root",
             "adapter_step::parked_as_asked(position.0, through.0, root == digest)", ("adapter_step::parked_as_asked(through.0, through.0, root == digest)",)),
            ("a park succeeds only on the requested sealed position and root",
             "root == digest", ("true",)),
            ("a park succeeds only on the requested sealed position and root",
             "=> Ok(()),\n            _ => Err(MutationError::Unknown),", ("=> Ok(()),\n            _ => Ok(()),",)),
            ("the seal comparison requires both the position and the root",
             "    sealed == through && same_root\n", ("    sealed == through || same_root\n",)),
            ("a declared loss confirms the verified cut against the standing that reserved this successor and order",
             "intent.successor == successor, intent.order == bytes, intent.through, through, pending.value.revision(), version,",
             ("intent.successor == successor, true, intent.through, through, pending.value.revision(), version,",)),
            ("a declared loss confirms the verified cut against the standing that reserved this successor and order",
             "self.records.confirm_loss(&self.cell, &pending, &cut).await?", ("self.records.confirm_loss(&self.cell, &prior, &cut).await?",)),
            ("the declared cut must match the verified proof and the position continued by the successor",
             "cursor != cut.cursor() || !loss_step::ends_at_cut", ("!loss_step::ends_at_cut",)),
            ("the declared cut must match the verified proof and the position continued by the successor", "Ok(verified)", ("Ok(cut)",)),
            ("a loss reserves the order only at the installed durable root of the lost database",
             'if !loss_step::ends_at_cut(root.cursor().database() == id, root.cursor().through().0, through) { return Err(mismatched(db)); }', ('',)),
            ('the successor of a loss is born only from the root that the log installed',
             '        if installed.cursor().through().0 != durable.through.0 || !installed.matches(&durable.root) {\n'
             '            return Err(mismatched(lost));\n'
             '        }\n', ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("only a parked root builds the seal that parks a head",
             "        let sealed = self.keep_receipt(db, epoch, through, parked.last.as_ref()).await?;",
             ("        let next = Next::Park { cut: SealedCut { through: end, chain: parked.end.chain(), opaque_root_digest: digest } };",)),
            ("only the writer's cut root makes a parked root", "        let (writer_epoch, cut) = self.restore_time(db, as_of_micros).await?",
             ("        let next = rtdb_log::ParkedRoot::cut(bytes, end.through(), floor, end);let (writer_epoch, cut) = self.restore_time(db, as_of_micros).await?",)),
            ("a seal to Open carries no checkpoint of its caller",
             "        let lease = self.lease_writer(writer).await?;",
             ("            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint: Some(checkpoint), last_allowed: None })",
              "            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint, last_allowed: None })")),
            ("only decide::lost builds the End of a declared loss", "        let cut = self.end_lost_log(db, through).await?;",
             ("                let ending = LogEnding::Lost { evidence, durable: Some(checkpoint), successor: None };",
              "                let ending = Ending::Lost { evidence, durable: Some(checkpoint) };")),
            ("only the declared loss asks for the End of a loss",
             "        let sealed = self.keep_receipt(db, epoch, through, parked.last.as_ref()).await?;",
             ("        let next = decide::lost(&evidence, continued);",)),
            ("a writer hands over no checkpoint but a published one", "self.install_opening(lease, state, ledgers_preloaded, opening).await?",
             ("log.reseal(writer, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "self.first_record(lease).await?", ("seat.writer.roll(from, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "self.database.flush_writer().give_up_parked(writer_epoch).await?",
             ("seat.writer.roll_onward(segment.id, certified).await",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_audit_fence_uses_the_caller_cell_and_trust(self):
        self.check_rejected_replacements(
            "kept-evidence", "the audit anchor checks the checkpoint under the requested cell identities",
            "scope.cell, scope.identities, anchor.claim", ("scope.cell, other, anchor.claim",),
        )
        self.check_rejected_replacements(
            "kept-evidence", "the verified fence authenticates the bound checkpoint in its own cell",
            "checkpoint.verify_evidence(identities).map_err(|_| Invalid::Seal)?;", ("",),
        )
        self.check_forbidden_replacements(
            "kept-evidence", "only VerifiedFence verifies retained evidence in the fence adapter",
            "Ok(Self(checkpoint))\n    }\n\n    pub fn cell", ("checkpoint.verify_evidence(identities)?; Ok(Self(checkpoint))\n    }\n\n    pub fn cell",),
        )

    def test_only_the_listed_functions_judge_kept_evidence(self):
        shell = "kept-evidence"
        idle = "the admitted writer and the idle witness use the same frame and kept identities"
        self.check_rejected_replacements(shell, idle, "self.verify_idle_clock(trust)", ("Ok(())",))
        self.check_rejected_replacements(
            shell, idle, "header.checked_idle_witness(&self.genesis.header(), self.position()?, trust)",
            ("header.checked_idle_witness(&self.genesis.header(), Lsn(0), trust)",),
        )
        self.check_forbidden_replacements(
            shell, "no other function of `frame-evidence/src/certificate.rs` judges by the anchors of kept evidence",
            "same_policy(genesis, trust)?;", ("same_policy(genesis, trust)?; genesis.verify_kept_writer_binding(trust);",),
        )
        self.check_forbidden_replacements(
            shell, "only the listed functions judge by the anchors of kept evidence, because a fresh answer under them lets a retired CA act today",
            "lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;",
            (".verify_kept(&SegmentRef::new(genesis.clone()), round, verifier)",),
        )
        for original, mutant in (
            ("statement.check(domain, database, epoch, through)?;\n        Ok((statement, key))",
             "checkpoint.verify_evidence(self.verifier.as_ref())?;\n        Ok((statement, key))"),
            ("birth_packet(&log, &observed, history).await?;\n        if let Some(packet) = &packet",
             "birth_packet(&log, &observed, history).await?;\n        checkpoint.verify_evidence(identities)?;\n        if let Some(packet) = &packet"),
        ):
            self.check_forbidden_replacements(
                shell, "only the listed functions judge by the anchors of kept evidence, because a fresh answer under them lets a retired CA act today",
                original, (mutant,),
            )
        binding = "the signed binding answers only when the signed birth states this database and its recorded terms"
        for original, mutant in (
            ("&& !head_access_step::signed_binding_terms_valid(", "&& head_access_step::signed_binding_terms_valid("),
            ("birth.database() == database.into(), birth", "true, birth"),
            ("birth.terms() == terms)", "true)"),
            ("stated_birth(&log, &observed, Some(packet)).await?", "stated_birth(&log, &observed, None).await?"),
            ("return Err(StorageRefusal::IntegrityFault.anomaly());", "return Ok((binding, None));"),
        ):
            self.check_rejected_replacements(shell, binding, original, (mutant,))
        for law, original, mutant in (
            ("stored roots read back only the requested digest at the requested position and owner",
             "readback_matches(image.through.0, through.0, image.is_owned_by(db))", "readback_matches(image.through.0, through.0, true)"),
            ("`verify` judges kept evidence of a parked fence", "checkpoint.verify_evidence(identities)", "checkpoint.verify_evidence_now(identities.now())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_the_calls_that_change_a_log_are_the_listed_ones(self):
        shell = "log-calls"
        retry = "a settled restore is given up only where its key records that it was"
        relief = "log relief dispatches the scheduled step under settled authority without appending a probe"
        control = "a control append carries no decision"
        for law, original, mutant in (
            (retry, "restore.given_up == Some(retry)", "restore.given_up.is_some()"),
            (retry, "committed.retry == retry", "false"),
            (retry, ".meta.restores().iter().any(ordered)", ".meta.restores().iter().all(ordered)"),
            (retry, "RecordedRestore::decode(&bytes, options.database, retry,", "RecordedRestore::decode(&bytes, options.database, [0; 32],"),
            (relief, "relieve_log(&mut self.database, slot, mark.step)", "relieve_log(&mut self.database, slot, Relief::Measure)"),
            (relief, "Relief::Trim => Box::pin(database.flush_writer().release_log(epoch)).await,", "Relief::Trim => Ok(()),"),
            (relief, "Relief::Root => Box::pin(database.flush_writer().publish_covering_root(epoch)).await,",
             "Relief::Root => Box::pin(database.flush_writer().release_log(epoch)).await,"),
            (relief, "Relief::Measure => Ok(()),", "Relief::Measure => Box::pin(database.writes().append_control(epoch, Record::Beacon)).await,"),
            (control, "let write = self.reserve_control(writer_epoch, record)?;", "let write = self.reserve_control(writer_epoch, Record::Beacon)?;"),
            (control, "decision: None,", "decision: Some(decision),"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for law, original, mutants in (
            ("only the seat, the seal that installs it and the two recoveries hold a segment's writer",
             "match self.claims.cas(Expected::held(&held.tag), &given).await? {",
             ("let kept: Box<dyn rtdb_log::Writer> = seat.writer.take(); match self.claims.cas(Expected::held(&held.tag), &given).await? {",)),
            ("only the restore reader reports a recorded give-up",
             "match self.claims.cas(Expected::held(&held.tag), &given).await? {",
             ("return Err(given_up_restore());", "committed.finish_giving_up().await?;")),
            ("RTDB creates no segment key and follows no retirement on the log's own handle",
             "match self.claims.cas(Expected::held(&held.tag), &given).await? {",
             ("self.segment_keys.create(db, segment, version, &key).await?;match self.claims.cas(Expected::held(&held.tag), &given).await? {",
              "self.segment_keys.follow_retirement(domain, db, segment).await?;match self.claims.cas(Expected::held(&held.tag), &given).await? {")),
            ("only the keeper transport sends a request to a keeper",
             "match self.claims.cas(Expected::held(&held.tag), &given).await? {",
             ("match self.port.call_member(member, request, progress).await? {",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
