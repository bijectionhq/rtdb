"""Mutation controls for the log shells (spec/log.allium)."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class LogShellTests(ShellCase):
    def test_a_floor_retry_keeps_the_archive_boundary(self):
        self.check_rejected_replacements(
            "restorable-floor", "an open floor raise stages the floor and archive boundary on the same head",
            "annex.floor_lsn = archive_boundary;", ("annex.floor_lsn = None;",),
        )

    def test_a_held_tail_opens_the_exact_signed_span(self):
        for original, replacement in (
            ("retained_frame_batch(&segment, at, Some(self.end))", "retained_frame_batch(&segment, at, None)"),
            ("batch.witness().genesis == segment.genesis, seal.previous == chain", "true, true"),
            ("seal.reseals(held), batch.frames().len()", "true, batch.frames().len()"),
        ):
            self.check_rejected_replacements(
                "standing", "every retained read takes the next physical position under the fixed terminal cut",
                original, (replacement,),
            )
        for original, replacement in (
            ("log.head().await.map_err(crate::log_error)? != *head", "false"),
            ("!head.value.matches_held_terminal(&log.log_ref(), held)", "false"),
        ):
            self.check_rejected_replacements(
                "standing", "the exact observed terminal head and its held seal precede the batch walk",
                original, (replacement,),
            )
        for original, replacement in (
            ("seal.reseals(held), batch.frames().len()", "seal.reseals(held), 0"),
            ("batch.frames().iter().enumerate()", "batch.frames().iter().skip(1).enumerate()"),
            ("tail_step::frame_at(through.0, seal.last.0, offset)", "Some(at.0)"),
            ("frame.verify(batch.witness(), Lsn(point))?;", ""),
            ("(seal.last, seal.chain);", "(self.end, held.chain);"),
            ("chain == held.chain", "true"),
        ):
            self.check_rejected_replacements(
                "standing", "the walk verifies every frame at its signed position before advancing either endpoint",
                original, (replacement,),
            )

    def test_an_ended_witness_keeps_its_database(self):
        self.check_rejected_replacements(
            "terminal-disposal", "a recovered unborn receipt names the same database and carries no hold",
            "!receipt.child.same_database(db)", ("false",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "an ended database keeps the identity of its own witness",
            "Self::Lost(lost) => lost.db(),", ("Self::Lost(_) => Uuid::nil(),",),
        )

    def test_restore_survey(self):
        for law, original, mutant in (
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "if !head_access_step::needs_birth(floor.position)", "if false"),
            ("an unraised floor distinguishes a missing birth from a known fork with no point",
             "starting_floor(floor.time_micros, birth, cold_cap)", "starting_floor(floor.time_micros, None, cold_cap)"),
            ("the restore chain leaves a slot for its live incarnation",
             "Survey::Retired(restores.len())", "Survey::Targets(restores.len())"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "matches!(target, Target::Root)", "false"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "matches!(target, Target::Direct)", "true"),
            ("only direct linked fork births bound the floor and the root is never a restore target",
             "head_access_step::lowest_birth(lowest_birth,", "head_access_step::lowest_birth(None,"),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "head_stood_still(observed.head.version.0, current.0)", "head_stood_still(current.0, current.0)"),
            ("the same observed head confirms the enumerated floors and the selected time witness",
             "position: cut.position, time_micros: cut.time", "position: cut.position, time_micros: None"),
        ):
            self.check_rejected_replacements("restore-scales", law, original, (mutant,))

    def test_kept_evidence_preserves_the_submitted_seal_and_checked_checkpoint(self):
        for law, original, replacement in (
            ("only a present seal is appended to the complete genesis",
             "let seal = self.seal.as_ref()?;", "let Some(seal) = &self.seal else { return Some(self.genesis.bytes()) };"),
            ("only a present seal is appended to the complete genesis",
             "codec::finish(self.genesis.bytes(), seal)", "codec::finish(Vec::new(), seal)"),
            ("writer seal readback retains both decoded parts",
             "codec::decode(bytes, SegmentGenesis::decode)?", "codec::decode(&bytes[1..], SegmentGenesis::decode)?"),
            ("writer seal readback retains both decoded parts",
             "Some(Self { genesis, seal: Some(seal) })", "Some(Self { genesis, seal: None })"),
            ("a kept checkpoint seal binds the same header and signed cut",
             "let Some(seal) = &self.seal else { return false };", "let Some(seal) = &self.seal else { return true };"),
            ("native fence-backed evidence passes all coordinates to the shared checkpoint binder",
             "FencedCheckpoint::bind(claim, self.writer_epoch,", "FencedCheckpoint::bind(claim, writer_epoch,"),
            ("fence-backed evidence verifies the bound checkpoint under trusted keeper identities",
             "self.checkpoint_for(database, writer_epoch, through, chain)?",
             "self.checkpoint_for(database, self.writer_epoch, through, chain)?"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_a_nodes_handle_reaches_only_its_own_logs(self):
        for law, original, replacement in (
            ("a node's handle reaches only the own log of that node", "self.require(log, Act::Birth)?;", ""),
            ("a node's handle reaches only the own log of that node", "self.require(envelope.log_ref(), act)?;", ""),
            ("a running node's log is only rolled", "reach::seal_act(matches!(envelope.next(), Next::Open { .. }))", "Act::Roll"),
            ("no log is born before the row of its node",
             "return Err(WriteFailure::Definite(Cause::Unreachable));\n            }", "}"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_held_sender_binds_the_original_descriptors(self):
        law = "the held sender binds the checked group before accepting the writer claim"
        for original, replacement in (
            ("let (at, records) = group.claim()", "let (at, records) = SealedGroup(&group[..1]).claim()"),
            ("self.send_on(held, at, records, kind, verifier).await",
             "self.send_on(held, at, records, kind, None, verifier).await"),
            ("AppendExpectation::for_records(sent_segment.id, at, &records)",
             "AppendExpectation::for_records(sent_segment.id, at, &records, None)"),
            ("writer.append(at, records, start)", "writer.append(at, records, None, start)"),
            ("caller_expected.refine(&pending.expectation())", "caller_expected.refine(&caller_expected)"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_group_ranges_are_validated_before_the_first_send(self):
        law = "the sender checks all group spans and sizes before the first send"
        for original, replacement in (
            ("let mut groups = append_group_ranges(&records).map_err(AppendFailure::Definite)?.into_iter();",
             "let mut groups = append_group_ranges(&records[..1]).map_err(AppendFailure::Definite)?.into_iter();"),
            ("let group = records.group(range.clone());", "let group = records.group(0..records.len());"),
            ("let group = records.group(range.clone());\n            match seat.send_group(group, kind).await",
             "let group = records.group(range.clone());\n            match seat.send_group(group, kind, None).await"),
            ("fn payload_size(record: &KeeperRecord) -> usize { record.bytes.len() }",
             "fn payload_size(record: &KeeperRecord) -> usize { 0 }"),
            ("records, payload_size,", "records, |_| 0,"),
            ("SegmentLogError::Malformed, SegmentLogError::TooLarge { max: APPEND_BYTES },",
             "SegmentLogError::Unavailable, SegmentLogError::TooLarge { max: APPEND_BYTES },"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_completion_retains_each_committed_range_until_ordered_observation(self):
        law = "one verified reply supplies the packet votes and original links"
        for original, replacement in (
            ("let (receipt, stamps, links) = append.into_evidence();", ""),
            ("self.witnessed(through, stamps.clone(), faulty, bounds);", ""),
            ("(receipt, stamps, links)\n    }", "(receipt, stamps, Vec::new())\n    }"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))
        law = "the placed append updates the witness at the acknowledged end and checks that end"
        for original, replacement in (
            ("self.origin.sent_stand.mark_unknown_claim(verified.packet().expectation());", ""),
            ("prepared::bind(\n            records, packets,", "prepared::bind(\n            &[], packets,"),
            ("packet.receipt.expectation(), packet.sent_digest", "packet.receipt.expectation(), [0; 32]"),
            ("prepared::digest(group,", "prepared::digest(&[],"),
            ("AppendExpectation::for_positioned_records,", "|_, _, _| None,"),
            ("self.origin.sent_stand.observed_reply(receipt.expectation());", ""),
            ("self.prefix.push(previous);", "drop(previous);"),
            ("&self.prefix, previous, self.covering, |group| group.reply().links(),",
             "&self.prefix, previous, self.prefix.len(), |group| group.reply().links(),"),
            ("self.covering = index;", "self.covering = self.prefix.len() + 1;"),
            ("observation.following(&previous.origin.sent_stand, previous.reply().packet())",
             "observation.following(&observation.origin.sent_stand, previous.reply().packet())"),
            ("self.prefix.into_iter().chain(self.last)", "self.last.into_iter().chain(self.prefix)"),
            ("self.origin.witnessed.committed(at, end);", "self.origin.witnessed.committed(end, end);"),
            ("self.origin.witnessed.observe_verified(verified, bounds)", "Vec::new()"),
            ("current.same_opening(sent)", "true"),
            ("is_some_and(|cut| end <= cut)", "is_some()"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))
        self.check_rejected_replacements(
            "append-witness", "recovery includes every framed and idle witness",
            "for round in header.idle_rounds() {", ("for round in [] {",),
        )
        self.check_rejected_replacements(
            "append-witness", "recovery settles only the replayed interval and rechecks authority",
            "seat.witnessed.settle_recovered(&confirmed, replayed.witnessed, replayed.witnessed_bound());",
            ("", "seat.witnessed.settle_recovered(&confirmed, replayed.witnessed, None);"),
        )
        law = "only observation publishes the completed batch to the seat witness"
        for original, replacement in (
            ("let completed = self.outcome.as_mut().await;", "let completed = self.outcome.as_mut().await.observe();"),
            ("let completed = seat.writer.append_tick();", ""),
            ("self.writer.append_tick().saturating_duration_since(self.completed)", "std::time::Duration::ZERO"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_packet_adjacency_uses_the_owned_path_from_the_sending_stand(self):
        law = "settlement spends the entire outstanding path until the next segment"
        for original, replacement in (
            ("            |packet| packet.links.as_slice()", "            |_| &[]"),
            ("next.adjacent(before).then_some", "true.then_some"),
            ("before.stand.segment.id == next.stand.segment.id, next.receipt",
             "before.stand.segment.id == next.stand.segment.id, before.receipt"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))
        law = "every packet pair checks the opening and signed intervening rolls"
        for original, replacement in (
            ("before.same_opening(sending)", "true"),
            ("sending.intervening(before.segment.id)", "Some(&[][..])"),
            ("next.follows(previous, between, &sending.segment)", "next.follows(previous, &[], &sending.segment)"),
            ("adjacent_packets(&before.stand, before.receipt, &self.stand, self.receipt)", "true"),
            ("adjacent_packets(before, previous, &self.origin.sent_stand, packet)", "true"),
            ("before.segment.id == self.segment(), packet", "false, packet"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))
        law = "a settled prefix carries the covering reply and rechecks every sending authority"
        for original, replacement in (
            ("seat.require_sending_authority(&self.packets, seat.stand())", "Ok(())"),
            ("!before.witnessed.ptr_eq(&Arc::downgrade(&incoming.origin.witnessed))", "false"),
            ("earlier, before, self.covering, |packet| packet.links.as_slice(),",
             "earlier, before, earlier.len(), |packet| packet.links.as_slice(),"),
            ("incoming.following(&before.stand, before.receipt)", "None"),
            ("self.next_index(&incoming).ok_or(SegmentLogError::Corrupted)?", "0"),
            ("self.packets.push(incoming.observe().packet);", ""),
            ("self.covering = covering;", ""),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))
        law = "recovery without a writer returns a definite judge refusal before retrying"
        for original, replacement in (
            ("between.first().unwrap_or(&self.segment)", "&self.segment"),
            ("selection::between(from.0, &self.segment, &self.tail", "selection::between(from.0, &self.segment, &[]"),
            ("self.owns_segment(segment.id).then_some((segment.id.0, id.0))", "Some((segment.id.0, id.0))"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (replacement,))

    def test_keeper_client_group_delivery_and_observation(self):
        self.check_rejected_replacements(
            "group-commit", "a deferred suffix holds the pipeline and refills after the oldest outcome before draining for a roll",
            ".collect::<FuturesOrdered<_>>();", (".collect::<FuturesUnordered<_>>();",),
        )
        self.check_rejected_replacements(
            "group-commit", "a deferred suffix holds the pipeline and refills after the oldest outcome before draining for a roll",
            "if holds && let Some(outcome) = inflight.next().await {",
            ("while let Some(outcome) = inflight.next().await {",),
        )
        self.check_rejected_replacements(
            "group-commit", "a busy bound group delivers the oldest pending group before waiting for a capability",
            "= inflight.next().await {\n                                            landed.step", ("= inflight.next_back().await {\n                                            landed.step",),
        )
        self.check_rejected_replacements(
            "group-commit", "a busy bound group delivers the oldest pending group before waiting for a capability",
            "Ok(pending) => inflight.push_back(pending),", ("Ok(pending) => inflight.push_front(pending),",),
        )
        self.check_rejected_replacements(
            "append-witness", "the placed append updates the witness at the acknowledged end and checks that end",
            "self.require_sending_authority(packets, self.stand())?;", ("",),
        )
        self.check_rejected_replacements(
            "seat-roll", "client totals count overlapping claims and elapsed acknowledgement time before excluding zero time from feedback",
            "round.claim.overlapping, elapsed, submits", ("true, elapsed, submits",),
        )
        self.check_rejected_replacements(
            "seat-roll", "client totals count overlapping claims and elapsed acknowledgement time before excluding zero time from feedback",
            "state.totals.add(round.claim.overlapping, elapsed, submits);", ("",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the log exposes one nonblocking snapshot of acknowledgement totals",
            "overlapping_groups: totals.overlapping_groups,", ("overlapping_groups: totals.groups,",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the hosted node registers metrics on its own log capacity",
            "own_log.append_capacity().map(|capacity|", ("None.map(|capacity|",),
        )

    def test_the_retained_annex_encodes_the_version_ceiling(self):
        """R60 RV2, RV3, §8: the retained head annex version ceiling and namespace prefix."""
        shell = "version-ceiling"
        ceiling = "the version ceiling is an optional big-endian section of the one layout"
        written = "the namespaces are written behind their count"
        read = "the counted namespaces are read in their one ascending order"
        stride = "the ceiling rises in strides of 2^32"
        for law, original, replacements in (
            (ceiling, "read_optional(input)?.map(u64::from_be_bytes).map(Version)",
             ("read_optional(input)?.map(u64::from_le_bytes).map(Version)", "None")),
            (ceiling, "self.version_ceiling.map(|ceiling| ceiling.0.to_be_bytes())",
             ("self.version_ceiling.map(|ceiling| ceiling.0.to_le_bytes())", "None::<[u8; 8]>")),
            (written, "map_err(|_| too_large())?.to_be_bytes());\n        for namespace in",
             ("map_err(|_| too_large())?.to_le_bytes());\n        for namespace in",)),
            (written, "for namespace in &self.lineage_stamps {", ("for namespace in self.lineage_stamps.iter().rev() {",)),
            (read, "step::namespace_bytes(count, input.len())?", ("0", "input.len()")),
            (read, "read.last().is_some_and(|last| !step::namespace_before(last, &namespace))",
             ("read.last().is_some_and(|last| *last > namespace)", "false")),
            (read, "        read.insert(namespace);\n", ("",)),
            (stride, "Version(stride::over(through.0))", ("through",)),
            ("raises and successors both use the observed End tag",
             "stride::permits(access, matches!(head.value, Head::Ended { .. }))", ("stride::permits(access, false)",)),
            ("a raise refuses an End head, whose ceiling is final",
             "if !permits_ceiling_access(&head, stride::Access::Raise) {\n                return Err(Cause::Ended { current: Box::new(head) }.into());\n            }\n", ("",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "stride::plan(annex.version_ceiling.map(|held| held.0), ceiling.0)", ("stride::plan(None, ceiling.0)",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "stride::Change::Keep(held) => return Ok(Version(held)),", ("stride::Change::Keep(_) => return Ok(ceiling),",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "annex.version_ceiling = Some(Version(next)),", ("annex.version_ceiling = None,",)),
            ("a committed raise answers only a ceiling at or above the one asked",
             "return reaches(version_ceiling(&committed)?, ceiling).ok_or_else(|| Cause::Corrupted.into());",
             ("return Ok(ceiling);",)),
            ("a successor reads only an ended head's ceiling",
             "if !permits_ceiling_access(head, stride::Access::Successor) {\n        return Err(Cause::InvalidBasis);\n    }\n", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_standing_projections_keep_a_selected_fence_and_require_an_explicit_mark(self):
        mark = "the live quarantine field is mandatory and only an empty control defaults"
        cut = "a selected resume keeps the suspension position version and time until service begins"
        for law, original, changed in (
            (mark, '#[serde(deserialize_with = "Deserialize::deserialize")] quarantine:', 'quarantine:'),
            (mark, 'Some(quarantine.is_some())', 'Some(false)'),
            (cut, 'Held::Resuming { selected: Selected { fence } } } => fence,',
             'Held::Resuming { selected: Selected { fence } } } => return Some(None),'),
            (cut, 'version: fence.cut_version', 'version: Version(fence.head_position)'),
            (cut, 'time_micros: fence.time_micros', 'time_micros: None'),
        ):
            self.check_rejected_replacements("head-annex-budget", law, original, (changed,))

    def test_the_head_annex_has_one_layout_inside_the_limit_of_a_head(self):
        tag = "the annex has one layout behind one closed v12 tag"
        limit = "the reader and the writer hold the annex to the limit of a head"
        reads = "the reader takes every section in one order and leaves no byte over"
        writes = "the writer puts every section in the order of the reader"
        agrees = "an annex whose sections disagree is neither read nor written"
        for law, original, changed in (
            (tag, 'b"rtdb/head-annex/v12\\0"', 'b"rtdb/head-annex/v12"'),
            (tag, "bytes.strip_prefix(TAG)?", "bytes.strip_prefix(TAG).unwrap_or(bytes)"),
            (limit, "if bytes.len() > MAX_HEAD_ANNEX { return None; }", ""),
            (limit, "if out.len() > MAX_HEAD_ANNEX { return Err(too_large()); }", ""),
            (reads, "if flags & !(collection::COLLECTED | collection::CANDIDATE) != 0 { return None; }", ""),
            (reads, "collection::read(input, position, flags)?", "collection::read(input, u64::MAX, flags)?"),
            (reads, "control::complete(input.len(),", "control::complete(0,"),
            (writes, "self.collected_before, self.collection_candidate) as u8", "self.collected_before, None) as u8"),
            (writes, "put_optional(&mut out, self.end_order.map(|order| *order.bytes()));", ""),
            (writes, "succession::put(&mut out, self.succession.as_ref());", "succession::put(&mut out, None);"),
            (reads, "let end_order = read_optional(input)?.map(EndOrder::named);", "let end_order = None;"),
            (reads, "let succession = succession::read(input)?;", "let succession = None;"),
            (writes, "out.extend_from_slice(&self.last_masking.0.to_be_bytes());", ""),
            (agrees, "value.admissible() && value != Self::default()", "true"),
            (agrees, "is_none_or(|_| ending)", "is_none_or(|_| true)"),
            (agrees, "if !self.admissible() { return Err(Cause::InvalidBasis); }", ""),
        ):
            self.check_rejected_replacements("head-annex-budget", law, original, (changed,))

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
             ".or(self.inherited_restore)",
             ""),
            ("a fork reports the restores of its parent by its own cut",
             "inherited_restore: index.lineage.heritable_restore(selected.basis.position()), ..fresh",
             "inherited_restore: None, ..fresh"),
            ("check_not_undone refuses a version that a restore of this history or of the one it was born from undid",
             "if let Some(span) = self.index.lineage.undone_before_birth(position) {",
             "if let Some(span) = self.index.lineage.undone_before_birth(0) {"),
            ("the receipts of an inherited history are judged by its restores too",
             "self.was_restored(Asked::Undone(position))",
             "self.undone_restore(position).is_some()"),
            ("restore evidence is indexed before the head names it",
             "publication.keys.publish().await?;\n        if let Some(registers) = log.scoped_heads() {",
             "if let Some(registers) = log.scoped_heads() {"),
            ("a restore whose evidence is unfinished leaves its writer recovering",
             "self.database.writes().recover_unsettled();\n",
             ""),
            ("a starting writer settles the last restore before it registers a root",
             "            self.settle_last_restore(writer_epoch).await?;\n",
             ""),
            ("a recovering writer settles the last restore before it serves",
             "        self.database.settle_last_restore(writer_epoch).await?;\n",
             ""),
            ("a writer compares the head's restore with its log and publishes only the missing newest one",
             "            RestoreDebt::Newest => {\n                let state",
             "            RestoreDebt::Newest | RestoreDebt::Diverged => {\n                let state"),
            ("a restore debt compares this writer's fold only with a head it owns",
             "        if seat.names_owned(observed).is_none() { return Err(rtdb_log::errors::no_writer()); }\n        let folded",
             "        let folded"),
            ("a restore debt compares this writer's fold only with a head it owns",
             "(restore.previous_marker, restore.at)",
             "(None, restore.at)"),
            ("releasing log records requires a settled restore",
             "            RestoreDebt::Settled => Ok(()),\n            RestoreDebt::Newest | RestoreDebt::Diverged => Err(invalid_restore()),",
             "            RestoreDebt::Settled | RestoreDebt::Newest => Ok(()),\n            RestoreDebt::Diverged => Err(invalid_restore()),"),
            ("a segment drop first checks the head holds the newest restore",
             "            self.database.require_settled_restore(&observed)?;\n",
             ""),
            ("a park first checks the head holds the newest restore",
             "            self.database.require_settled_restore(&observed)?;\n",
             ""),
            ("rival evidence of one restore resolves to the bytes kept first",
             "            restore_opening(sealing, domain, &db, at, facts, replication).await?\n                .filter(|kept| kept.opening == restore.opening)\n                .ok_or_else(rtdb_log::seal_pack::malformed)?",
             "            restore"),
            ("rival evidence of one restore resolves to the bytes kept first",
             ".filter(|kept| kept.opening == restore.opening)", ""),
            ("a slot is claimed only under the signed database before either write",
             "let at = address::publication_slot(database.as_u128(), db.db.as_u128(),",
             "let at = address::publication_slot(db.db.as_u128(), db.db.as_u128(),"),
            ("a slot is claimed only under the signed database before either write",
             "let at = address::publication_slot(database.as_u128(), restore.sealed.genesis.log_ref.log.0,",
             "let at = address::publication_slot(database.as_u128(), database.as_u128(),"),
            ("a slot is claimed only under the signed database before either write",
             "restore_version_key(domain, database, version)?, [RESTORE_VERSION,", "restore_version_key(domain, database, Version(at.0))?, [RESTORE_VERSION,"),
            ("both marker history directions use the signed predecessor and cap",
             "marks::read(rest, count, previous, last.cap_position().0)",
             "marks::read(rest, count, 0, last.cap_position().0)"),
            ("both marker history directions use the signed predecessor and cap",
             "marks::advance(held, named, link, next.marker_position().0)",
             "marks::advance(held, named, link, next.marker_version().0)"),
            ("both marker history directions use the signed predecessor and cap",
             "marks::pack(&sealed_bytes, &prior, named.unwrap_or(0), link.cap.0)",
             "marks::pack(&sealed_bytes, &prior, named.unwrap_or(0), link.marker.0)"),
            ("the scoped marker encoder binds the selected database and the decoder checks the issuer",
             "if !self.sealed.genesis.log_ref.same_log(log) { return Err(malformed()); }", ""),
            ("the scoped marker encoder binds the selected database and the decoder checks the issuer",
             "restore.verify_signed(facts)?;", ""),
            ("a refusal says that no restore was missed only after it read the history",
             "mark.cap_time_micros().map(Timestamp)",
             "(mark.position != 0).then_some(mark.cap)"),
            ("a refusal says that no restore was missed only after it read the history",
             "FeedHistory::from_head(head).coverage(floor).map_or(Self::Never, |mark| Self::Last(mark.into()))",
             "Self::Never"),
            ("the ordinary page and the cursor refusal render one marker",
             "MissedRestores::Last(restore) => Some(Restores::LastRestore(restore_marker(restore))),",
             "MissedRestores::Last(_) => Some(Restores::NoRestore(proto::Empty {})),"),
            ("the ordinary page and the cursor refusal render one marker",
             "MissedRestores::Unread => None,",
             "MissedRestores::Unread => Some(Restores::NoRestore(proto::Empty {})),"),
            ("the scoped restore lookup uses the authenticated marker and the requested version",
             "marks::undone(&head.prior, head.last.mark(), version.0)",
             "marks::undone(&head.prior, head.last.mark(), 0)"),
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
            ("restore-scales", producer, "            .ok_or(HistoryError::Unsealable)", "            .ok_or(HistoryError::Discontinuous)"),
            ("restore-scales", floors, "!head_access_step::predecessor_descends(previous.0, entry.marker_position().0)",
             "!head_access_step::predecessor_descends(previous.0, entry.marker_version().0)"),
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
             "let walk = ChainPage::open(database, start).ok_or(SealRefused::Discontinuous)?;", "let _ = start;\n    let walk = ChainPage::unanchored(database);"),
            ("a server reply without a marker is read as an unanchored page of its own database",
             "None => ChainPage::unanchored(database),", "None => return Err(SealRefused::Malformed),"),
            ("every entry is authenticated for the database before the verified chain sees it",
             "verify_sealed_restore(database_id, entry, facts).map(|(fields, _)| fields)", "opened_fields(entry)"),
            ("a floor end is authenticated and every end is decided by the verified chain",
             "ClaimedEnd::Floor(verify_restorable_floor(database_id, floor, facts)?)", "ClaimedEnd::Floor(floor.cut.as_ref().map_or(0, |cut| cut.position))"),
            ("a floor end is authenticated and every end is decided by the verified chain",
             "End::NextMarker(marker) => ClaimedEnd::More(*marker),", "End::NextMarker(_) => ClaimedEnd::Birth,"),
            ("a restore chain read enforces the head evidence scope",
             "_ => head_evidence::require_scope(&pool_log, db, &observed, epoch).await?,\n            }\n        }\n        history.restore_chain(",
             "_ => {}\n            }\n        }\n        history.restore_chain("),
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

    def test_control_writer_laws(self):
        for law, original, replacement in (
            ("An Unknown reseals the capability before a retry (R87 SL′)",
             "match exclusive.log.reseal(writer, None).await {", "match writer.append(from, Vec::new()).await {"),
            ("the live round starts under the bound epoch and exclusive capability",
             "let claims = stand.retained_claims();", "let claims = Vec::new();"),
            ("writer recovery consumes each exclusive operation before asking for the next",
             "Resolution::Reseal(round) => round.reseal().await?,", "Resolution::Reseal(_) => return Ok(None),"),
        ):
            self.check_rejected_replacements("control-writer", law, original, (replacement,))

    def test_a_shard_seat_feeds_the_nodes_capacity_estimator(self):
        seat = "a seat counts an acknowledged append for the database it is attributed to, else the one its segment names (SHARD-v2 R46)"
        for original, replacement in (
            ("self.attributed_to.map_or(stand.segment.genesis.log_ref.log.0, |logical| logical.as_u128())", "stand.segment.genesis.log_ref.log.0"),
            ("let database = self.demand_database(&stand);", "let database = stand.segment.genesis.log_ref.log.0;"),
        ):
            self.check_rejected_replacements("shard-capacity", seat, original, (replacement,))

    def test_the_cell_quota_backstops_u_at_every_open(self):
        shell = "quota-backstop"
        pure = "the backstop admits a cell quota at or above U and refuses one below it with quota-below-unpublished (SHARD-v2 R59, the Logkeeper backstop)"
        writer = "a writer opens only where its seat's cell quota backstops its U (SHARD-v2 R59, the Logkeeper backstop)"
        node = "a node starts only where its configured cell quota backstops the U its databases open under (SHARD-v2 R59, the Logkeeper backstop)"
        code = "QUOTA_BELOW_UNPUBLISHED is declared rtdb.log/quota-below-unpublished with kind Kind::Incorrect(IncorrectKind::Invalid)"
        open_check = "rtdb_log::backstop(won.log.limits.quota_bytes, self.database.options.limits.unpublished_bytes)?;"
        for law, original, mutants in (
            (pure, "if crate::segment_step::covers_escrow(cell_quota, unpublished) {",
             ("if true {", "if crate::segment_step::covers_escrow(unpublished, cell_quota) {")),
            ("quota coverage includes equality and excludes a shortfall", "    quota >= unpublished\n}",
             ("    quota > unpublished\n}", "    true\n}", "    unpublished >= quota\n}")),
            (writer, open_check, ("", "let _ = rtdb_log::backstop(won.log.limits.quota_bytes, self.database.options.limits.unpublished_bytes);",
                                  "rtdb_log::backstop(won.log.limits.quota_bytes, 0)?;")),
            (node, "rtdb_log::backstop(own_log.limits.quota_bytes, opener.settings().limits.unpublished_bytes)?;",
             ("", "let _ = rtdb_log::backstop(own_log.limits.quota_bytes, opener.settings().limits.unpublished_bytes);")),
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
            ("let former_ahead = rtdb_domain::lapse::before(attempt.held.until().as_timestamp(), claimed.witnessed_upper());", "let former_ahead = true;"),
            ("if !attempt.held.move_to(send_deadline, former_ahead) { return Ok(false); }", "attempt.held.move_to(send_deadline, former_ahead);"),
        ):
            self.check_rejected_replacements("terminal-disposal", law, original, (changed,))

    def test_loss_witness_refuses_every_head_but_a_checked_loss_as_a_caller_error(self):
        law = "the loss witness requires a checked loss naming a successor"
        self.check_rejected_replacements("lost-roots", law, "EndedIssuer::from_head(db, &head.value)", (
            "EndedIssuer::from_head(successor.db, &head.value)",
        ))
        refusal = "return Err(Anomaly::from_code(crate::errors::MULTI_NOT_LOST,"
        self.check_rejected_replacements("lost-roots", law, refusal, (
            "return Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE,",
            "return Err(Anomaly::from_code(crate::errors::NOT_LOST,",
        ))
        kind = 'Code::new("rtdb.multi/not-lost", Kind::Incorrect(IncorrectKind::Invalid));'
        self.check_rejected_replacements("lost-roots", "the loss witness refusal is an Incorrect caller error", kind, (
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Unavailable(UnavailableKind::Unavailable)"),
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Conflict(ConflictKind::Conflict)"),
        ))

    def test_the_remains_of_a_loss_wait_for_a_decision_about_exactly_that_loss(self):
        for law, original, replacement in (
            ("only a fence of the lost segment itself says that nothing was acknowledged above the end",
             "evidence::nothing_above(fenced, lost.0)", "fenced.is_some()"),
            ("only a fence of the lost segment itself says that nothing was acknowledged above the end",
             "DurablePoint::Checkpoint(checkpoint) if matches!(checkpoint.evidence, CheckpointEvidence::Sealed { .. }) =>", "DurablePoint::Checkpoint(checkpoint) =>"),
            ("a loss whose start nobody can read is told by each pass",
             "self.read_loss(log.database(), log.surviving(head, lost).await) {", "log.surviving(head, lost).await {"),
            ("a loss whose start nobody can read is told by each pass",
             "if super::owed_erase::start_is_lost(&error) { self.settle_lost_issuer(lost).await?; }", ""),
            ("a loss whose start nobody can read is told by each pass",
             "if lost.is_none_or(|lost| lost.durable().is_some()) { return read; }", "return read;"),
            ("a loss whose start nobody can read is told by each pass",
             "            Err(error) => Some(error.code.name.to_string()),\n        };", "            Err(_) => return read,\n        };"),
            ("the end of a loss is where its successor starts, and a loss that does not say it is refused",
             "lost.durable().ok_or_else(malformed_retirement) }", "Ok(lost.end()) }"),
            ("a cut names the version of the end on the line of the lost log",
             "let end_version = line.version(rtdb_storage_encoding::coord::Lsn(end_at))?;", "let end_version = Version(end_at);"),
            ("a cut compares durable positions, and corroborates the version of the end",
             "self.successor.as_u128(), self.end_at),", "self.successor.as_u128(), self.end_version.0),"),
            ("a cut compares durable positions, and corroborates the version of the end",
             "lost.sealed_at_end(), self.sealed_at_end, self.end_version.0,", "self.sealed_at_end, self.sealed_at_end, self.end_version.0,"),
            ("the first cut stands, and one of another loss is refused",
             "Some(recorded) if recorded.is_of(lost, Some(end_version))? => Ok(()),", "Some(_) => Ok(()),"),
            ("the first cut stands, and one of another loss is refused",
             "Some(cut) if !cut.is_of(lost, None)? => Err(malformed_retirement()),", ""),
            ("a list of lost pins is complete only where every record was read and all of them fit",
             "step::names_every_pin(self.complete, readable, pin_ids.len(), MAX_LOST_PINS)", "step::names_every_pin(self.complete, true, pin_ids.len(), MAX_LOST_PINS)"),
            ("nothing of a lost database goes before its cut is recorded",
             "        if self.awaits_lost_cut(db).await? {\n            return Ok(Collected { deleted: 0, pending: 1, revisit: None });\n        }\n", ""),
            ("nothing of a lost database goes before its cut is recorded",
             "        if self.awaits_lost_cut(db_id).await? {", "        if false {"),
            ("nothing of a lost database goes before its cut is recorded",
             "            if collection.awaits_lost_cut(&ended).await? {", "            if false {"),
            ("the log of a lost database goes only after its cut is recorded, its pins are released and its successor is settled",
             "        if !records.has_lost_cut(lost).await? { records.record_lost_cut(lost, log.loss_line(&head).await?).await?; }\n", ""),
            ("the log of a lost database goes only after its cut is recorded, its pins are released and its successor is settled",
             "        records.release_lost_pins(lost.db()).await?;\n", ""),
            ("the record of a loss states the version of its start as the birth root of the successor states it",
             "birth.decode()?.version_line()?.version(birth.through)?", "Version(birth.through.0)"),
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
             "lost.successor() != dropped.db() || ", ""),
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
        tenure = "only a head that records a writer epoch ends an earlier one, through the end of its own predecessor"
        for law, original, replacement in (
            (judged, "UploadStep { epoch: epoch.0, content, expires }, self.newest, self.ended", "UploadStep { epoch: 0, content, expires }, self.newest, self.ended"),
            (judged, "UploadContent::Version(projected.0)", "UploadContent::Version(projected.0.max(1))"),
            (judged, "roots.published.last() else { return cover };", "roots.live.last().map(|(_, at, digest)| (at, digest)) else { return cover };"),
            (judged, "reach.version = read_cover(db, \"version\", self.version_at(db, at).await);", "reach.version = Some(at);"),
            (judged, "Ok(Some(root.version_line()?.version(Lsn(at))?.0))", "Ok(Some(at))"),
            (tenure, "if log.scoped_heads().is_none() { return Ok(None); }", ""),
            (tenure, "Head::Open { .. } => WriterFence::installed(seen.writer_epoch.0),",
             "Head::Open { .. } => WriterFence::parked(seen.writer_epoch.0),"),
            (tenure, "through: seen.head.value.recorded().0", "through: 0"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_loss_reclamation_waits_for_lineage_and_preserves_a_finished_release(self):
        safety = "if let DisposalVerdict::Retire(plan) = verdict"
        absent = "Disposal::Absent if !lineage::exists(store, db_id).await? => return Ok(Collected::default()),\n            Disposal::Disposing => return Ok(self.dispose_pass(db_id, None).await?.0),"
        self.check_rejected_replacements(
            "lost-roots", "a released loss enters disposal only after its children and edges leave",
            safety, ("if let Some(plan) = unchecked_retirement",),
        )
        self.check_rejected_replacements(
            "lost-roots", "a collected loss cannot restart the release",
            absent, ("Disposal::Disposing => return Ok(self.dispose_pass(db_id, None).await?.0),",),
        )

    def test_loss_collection_requires_the_marker_under_either_head_observation(self):
        for law, original, replacement in (
            ("a fresh lost head waits on the release marker",
             "collected.pending += usize::from(self.retire_lost_log(log, lost).await?.is_owed());", ""),
            ("no log of a lost database goes before its release marker",
             "let Some(released) = records.released_loss(lost).await? else { return Ok(LostLog::Unreleased) };",
             "let released = lost.released();"),
            ("a fresh lost head waits on the release marker",
             "} else if lost {\n            return Ok(Collected::default());\n        }",
             "}"),
            ("a fresh lost head waits on the release marker",
             "match self.release_lost(lost).await {",
             "match Ok(Collected::default()) {"),
            ("a fresh lost head waits on the release marker",
             "if !matches!(head.value, Head::Ended { .. }) {\n"
             "            match self.ship_recovery_checkpoint(log).await {",
             "{\n            match self.ship_recovery_checkpoint(log).await {"),
            ("a fresh lost head waits on the release marker",
             "                    self.let_late_erases_go(log, head, &error).await?;\n                    return Err(error);",
             "                    self.let_late_erases_go(log, head, &error).await?;"),
            ("a fresh lost head waits on the release marker",
             "Err(error) if error.code == crate::errors::RECOVERY_POINT_INCOMPLETE => {",
             "Err(error) => {"),
            ("a fresh lost head waits on the release marker",
             ")) => Ok(Collected { deleted: 0, pending: 1, revisit: None }),\n"
             "            Err(error) => Err(error.into_anomaly(log.database())),",
             ")) => self.collect_after_head(log.database(), false, Some(head), Some(log)).await,\n"
             "            Err(error) => Err(error.into_anomaly(log.database())),"),
            ("a database without a head is not told as kept",
             "LossRead::NoHead => Err(crate::no_head()),", "LossRead::NoHead => Ok(None),"),
            ("a database without a head is not told as kept",
             "Err(Cause::NotFound) => return Ok(LossRead::NoHead),", "Err(Cause::NotFound) => return Ok(LossRead::NotLost),"),
            ("the collector locates the declared predecessor and obtains its checked log witness",
             "let Some(ended) = reclamation.read_loss(lost, pool.lost_end(lost).await)? else { return Ok(collected) };",
             "let Some(ended) = reclamation.read_loss(lost, pool.lost_end(db).await)? else { return Ok(collected) };"),
            ("the retirement snapshot settles ordinary records before final retirement",
             "self.settle_records(&mut family, db, records).await?",
             "self.settle_records(&mut family, db, collection.retirements(db).await?).await?"),
            ("a checked drop releases only the predecessor that names it",
             "lost.successor() != dropped.db() || ", ""),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_an_error_is_told_neither_as_absent_nor_as_no(self):
        self.check_forbidden_replacements(
            "error-as-answer", "an unread thing is not told as absent",
            "self.store.get(&held_votes::ledger_key(segment.db())).await?",
            ("self.store.get(&held_votes::ledger_key(segment.db())).await.ok().flatten()",),
        )
        self.check_forbidden_replacements(
            "error-as-answer", "a refusal that finds nothing is not a yes or a no",
            "Err(Cause::NotFound) => return Ok(LossRead::NoHead),",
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
            "    store_epoch: u64,\n    generation: NonZeroU64,",
            ("    #[serde(default)]\n    store_epoch: u64,\n    generation: NonZeroU64,",
             "    #[serde(default = \"first_epoch\")]\n    store_epoch: u64,\n    generation: NonZeroU64,"),
        )

    def test_a_failed_read_proves_nothing_unless_the_error_is_listed(self):
        for original, mutants in (
            ("let repairable = error.code.is_one_of(&[rtdb_blob::error::KEY_HOME_DAMAGED, rtdb_blob::error::INVALID_INVENTORY]);",
             ("let repairable = false;", "let repairable = error.code == rtdb_blob::error::KEY_HOME_DAMAGED;")),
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
        opening = ") -> std::result::Result<(), LossReleaseRefusal> {"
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

    def test_log_evidence_checks_take_the_replication_policy_of_their_verifier(self):
        local = "rtdb_log::physical::Replication::LocalSingleKeeper"
        for shell, law, original, mutants in (
            ("inherited-restore", "the scoped birth decoder accepts the verified singleton for the same database across pools",
             "let birth = SealedBirth::decode_with_replication(bytes, replication)",
             ("let birth = SealedBirth::decode(bytes)", f"let birth = SealedBirth::decode_with_replication(bytes, {local})")),
            ("inherited-restore", "the carried fork birth decodes and verifies the original signed opening",
             "            replication,\n        };\n        let birth = Self { witness, frame };",
             (f"            replication: {local},\n        }};\n        let birth = Self {{ witness, frame }};",)),
            ("pool-feed", "the watch asks for batch time on every authenticated frame",
             "verify_opening(&segment, &page, *at, log.verifier.now().replication())?;",
             (f"verify_opening(&segment, &page, *at, {local})?;",)),
            ("reverse-birth", "the birth batch is archived with its original seal and opening",
             "seal_pack::encode(&segment.genesis, &seals, &openings, log.verifier.now().replication())?))",
             (f"seal_pack::encode(&segment.genesis, &seals, &openings, {local})?))",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_opaque_frame_admission_and_replay_keep_the_checked_prefix(self):
        shell = "frame-extension"
        for law, original, mutants in (
            ("an opaque frame is refused only after its signed envelope and commitment verify",
             "let frame = match commitment::verify_stored_frame(segment, at, record, batch, self.replication()) {",
             ("if commitment::StoredFrame::decode(&record.bytes).unwrap().opening.header.requires_extension() {\n"
              "            return Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame });\n"
              "        }\n        let frame = match commitment::verify_stored_frame(segment, at, record, batch, self.replication()) {",
              "let frame = match commitment::verify_stored_frame(segment, at, record, batch, rtdb_log::physical::Replication::LocalSingleKeeper) {")),
            ("only the installed interpreter can quarantine malformed opaque contents",
             "ExtensionPlace::Uninstalled => Place::Uninstalled,",
             ("ExtensionPlace::Uninstalled => Place::Malformed,",)),
            ("a base-only reader's FRAME_EXTENSION_UNSUPPORTED refusal caches no verified clean verdict so a later installed reader can still quarantine the same bytes",
             "(Opens::Extension, _) => Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame }),",
             ("(Opens::Extension, _) => {\n"
              "                self.verified_frames.insert((segment.id, at));\n"
              "                Err(SegmentLogError::Extension { at, kind: ExtensionKind::Frame })\n"
              "            }",)),
            ("frame opening and page reads stop on an uninstalled refusal before recording a verified frame",
             "(page_step::Step::Stop, _) => break,",
             ("(page_step::Step::Stop, _) => {\n"
              "                        self.verified_frames.insert((segment.id, at));\n"
              "                        break;\n"
              "                    }",)),
            ("an extension refusal reaches the caller without plaintext or a restore opening",
             "let Some(plain) = self.open_verified(at, record, segment, batch, &frame, protection, purpose).await? else { return Ok(None); };",
             ("let plain = Bytes::copy_from_slice(frame.ciphertext);",)),
            ("an extension refusal does not authorize puncture",
             "let (frame, protection) = self.verified_record(at, record, segment, batch).await.map_err(segment_log_error)?;",
             ("let frame = commitment::StoredFrame::decode(&record.bytes)?;\n"
              "        let protection = self.protection.as_deref().ok_or_else(crate::no_writer)?;",)),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "if checkpoint::resumable(state.head.0, at.0, through.0, anchor) {",
             ("if checkpoint::resumable(state.head.0, at.0, through.0, None) {", "if true {")),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "Err(WarmStop::Scan(ScanError::Read(SegmentLogError::Extension { at, kind }))) => {\n"
             "                    return Err(if verify.is_some() {",
             ("Err(WarmStop::Scan(ScanError::Read(SegmentLogError::Extension { at, kind }))) => {\n"
              "                    return Err(if false {",)),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "Err(WarmStop::Extension(lsn, kind)) => Err(ReplayError::extension(state, lsn, end, kind, None)),",
             ("Err(WarmStop::Extension(_, _)) => Ok(state),",)),
            ("a private cold rewind verifies and archives the exact source and its singleton marker",
             "log.restored_end(&segment, parked.through, placed.at, keeper_chain).await",
             ("log.restored_end(&segment, claimed, placed.at, keeper_chain).await",)),
            ("the head register preserves typed restore-evidence refusals",
             "if &reopened != next { return Err(crate::log_error(Cause::Corrupted)); }",
             ("",)),
            ("the head register preserves typed restore-evidence refusals",
             "next.encode_for(db, facts).map_err(restore_read_error)?;",
             ("next.encode_for(db, facts).map_err(|_| crate::log_error(Refusal::Corrupted))?;",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_historical_terminal_register_cannot_write_a_decision_or_seal(self):
        for key in ("terminal_key", "terminal_seal_key"):
            self.check_forbidden_replacements(
                "terminal-disposal",
                "writing historical terminal decisions or evidence",
                "impl TerminalRegisters<'_> {",
                (f"impl TerminalRegisters<'_> {{\n        self.store.create(&Self::{key}(cell, db)?, bytes).await?;",),
            )

    def test_collection_requires_the_settled_physical_prefix(self):
        for original, mutant in (
            ("let Some(required) = history_floor_step::collection_target(raised.position, history.in_force.position, history.collected_before)",
             "let Some(required) = history_floor_step::collection_target(raised.position, raised.position, history.collected_before)"),
            ("reader.writer_for_root(log, head, &root, history).await", "Ok(HistoryWriter::NotNeeded)"),
            ("if row.through() >= through && !row.is_owed() { return Ok(HistoryWriter::NotNeeded); }", ""),
            ("None => LogCheck::Open { owed: row.is_owed() },", "None => LogCheck::Open { owed: false },"),
            ("LogCheck::Parked { accounted, named }", "LogCheck::Parked { accounted: true, named: true }"),
            ("candidate.0, already_collected.0, first_retained, archive_bound", "candidate.0, already_collected.0, first_retained, candidate.0"),
            ("Version(required), Version(history.collected_before), first.position, archive_bound,",
             "Version(required), Version(history.collected_before), first.position, first.position,"),
            ("root.root_publish.writer_history_floor, position, Some(root.root_publish.reader_lease_floor.0), time.0,",
             "root.root_publish.writer_history_floor, position, None, time.0,"),
            (".first_retained(now);", ".first_retained(Observation { lower: now.upper(), upper: now.upper() });"),
        ):
            self.check_rejected_replacements("restorable-floor",
                "the collection receipt is bounded by the settled segment frontier", original, (mutant,))

    def test_collection_applies_the_staged_edit_against_the_same_head(self):
        law = "the collection candidate and deadline cross one observed head comparison"
        for original, mutant in (
            ("record_release(annex.value_mut(), candidate, now)?", "record_release(annex.value_mut(), 0, now)?"),
            ("let committed = self.update_annex(annex).await?;", "let committed = head.clone();"),
            ("|until| until.judge(now) == crate::DeadlineVerdict::Past", "|_| true"),
            ("crate::WitnessedDeadline::after_key_lease(now).map_err", "Ok(crate::WitnessedDeadline::at(now.lower())).map_err"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (mutant,))

    def test_archive_creation_and_recovery_skip_nothing_below_the_floor(self):
        for law, original, mutant in (
            ("no floor skips a pack that the archive does not hold",
             "Ask::Owes { missing } => match packs::archived(span, missing.map(Lsn)) {",
             "Ask::Owes { missing } => match packs::archived(span, missing.map(Lsn).filter(|first| *first >= floor)) {"),
            ("archive recovery skips a pack only if it is already present",
             "prefix_run::covered_through(segment.genesis.base.0, end.0, opened.0)",
             "prefix_run::covered_through(segment.genesis.base.0, end.0, segment.genesis.base.0)"),
            ("nothing is told as absent after the keepers refused",
             "home_step::archive_page(refused, kept)?", "home_step::archive_page(None::<Anomaly>, kept)?"),
            ("nothing is told as absent after the keepers refused",
             "home_step::archive_page(refused, kept)?", "home_step::archive_page(refused, kept).unwrap_or_default()"),
            ("nothing is told as absent after the keepers refused",
             "page.iter().map(|batch| batch.witness().clone()).collect()", "page.iter().skip(1).map(|batch| batch.witness().clone()).collect()"),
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
        for law, original, mutant in (
            ("a floor raise carries its physical bound into the same annex write",
             "annex.floor_lsn = archive_boundary;", "annex.floor_lsn = Some(Lsn(floor.position));"),
            ("archive retirement resolves a legacy logical floor through a signed opening",
             "archive.signed_floor(rtdb_storage_encoding::coord::Version(floor.position), head.value.recorded(), facts).await?",
             "archive.cut(Lsn(floor.position)).await?"),
            ("an archive upload at the floor is retained by its physical end",
             "range.last < floor", "range.last <= floor"),
            ("a floor's physical boundary has its own optional field in the persisted annex, apart from its version",
             "let floor_lsn = read_optional(input)?.map(u64::from_be_bytes).map(Lsn);",
             "let floor_lsn = Some(Lsn(u64::from_be_bytes(position)));"),
        ):
            self.check_rejected_replacements("archive-floor-coordinates", law, original, (mutant,))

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
            ("log waiters take the applied and target LSN",
             "fn wait_local_at_least(&mut self, target: Lsn)", "fn wait_local_at_least(&mut self, target: u64)"),
            ("log freshness compares the head of the log with the committed position",
             "fn agrees_through(self, committed: Lsn)", "fn agrees_through(self, committed: u64)"),
            ("writer publishes the applied LSN from the installed state",
             "let head = state.head;", "let head = state.head.0;"),
            ("writer publishes the applied LSN from the installed state",
             "self.seat.phase.install(state);\n        self.publish_exact_mirror();", ""),
            ("the mirror stores the confirmed LSN beside the versioned head",
             "committed_lsn: Lsn,\n    pub probe:", "committed_lsn: u64,\n    pub probe:"),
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
             "seal_evidence::exact_version_frame(&cut.database_id, rtdb_storage_encoding::coord::Version(at), evidence, frame, facts)",
             ("sealed(Some(evidence), at)",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, mutants)

    def test_cut_evidence_keeps_versions_typed_at_the_log_and_stream_ports(self):
        for law, original, mutant in (
            ("fork birth evidence authenticates a logical version",
             "database: [u8; 16], version: Version, time_micros: Option<i64>",
             "database: [u8; 16], version: u64, time_micros: Option<i64>"),
            ("restore forwards its typed cut into birth evidence",
             "SealedBirth::authenticates_fork_birth(proof, database, version, time_micros, facts, replication)",
             "SealedBirth::authenticates_fork_birth(proof, database, version.0, time_micros, facts, replication)"),
            ("receipt and restore project a version through the writer's stream map",
             "fn cut_lsn(&self, version: Version) -> Result<Lsn>",
             "fn cut_lsn(&self, version: u64) -> Result<Lsn>"),
            ("fork checks project a version through the observed parent's stream map",
             "observed: &'a HeadObservation,\n        version: Version,",
             "observed: &'a HeadObservation,\n        version: u64,"),
            ("a database that committed nothing is on the line of its birth root",
             "return root_line(born.decode()?);", "return Ok(FrameCoordinates::default());"),
        ):
            self.check_rejected_replacements("cut-coordinate-ports", law, original, (mutant,))

    def test_collection_cannot_delete_before_the_annex_raise_completes(self):
        awake = (
            "let head = self.advance_history_floor(self.database.authority()?).await?;\n"
            "        if let Err(error) = self.database.end_lapsed_answers().await {\n"
            "            tracing::warn!(database = %self.database.options.database, code = %error.code.name, \"The answers that have lapsed stay until the next pass\");\n"
            "        }\n"
            "        let reclaim = &self.database.options.reclaim;"
        )
        awake_early = (
            "let raise = self.advance_history_floor(self.database.authority()?);\n"
            "        let head = seat.log.head().await.map_err(rtdb_log::log_error)?;\n"
            "        let reclaim = &self.database.options.reclaim;\n"
            "        reclaim.collect(&seat.log, &head).await?;\n"
            "        raise.await.map(drop)"
        )
        parked = (
            "let raised = log.raise_restorable_floor(observed, candidate, at).await.map_err(rtdb_log::write_error)?;\n"
            "                return self.collect_confirmed(log, &raised).await;"
        )
        parked_early = (
            "let previous = observed.head.clone();\n"
            "                let raise = log.raise_restorable_floor(observed, candidate, at);\n"
            "                let collected = self.collect_confirmed(log, &previous).await?;\n"
            "                raise.await.map_err(rtdb_log::write_error)?;\n"
            "                return Ok(collected);"
        )
        self.check_rejected_replacements(
            "restorable-floor", "awake collection waits for the raise and passes its returned head", awake, (awake_early,),
        )
        self.check_rejected_replacements(
            "restorable-floor", "parked collection waits for the raise and passes its returned head", parked, (parked_early,),
        )

    def test_prepared_retention_needs_the_checked_hot_head_and_lease(self):
        atomic = "a hot retention write compares the observed head and checks the committed floor"
        projected = "the policy checkpoint certifies the projected lane and reader lease"
        policy = "the policy floor checks the current writer and holds before the physical CAS"
        for law, original, replacement in (
            (atomic, "if raise::reached(open.value().floor.position, floor.position)", "if false"),
            (atomic, "annex.floor_lsn = Some(at);", "annex.floor_lsn = None;"),
            (atomic, "if !matches!(&head.value, Head::Open { .. })", "if false"),
            (atomic, "if !raise::reached(RestorableFloor::from_head(&committed)?.position, floor.position)", "if false"),
            (projected, "self.pin.map(|pin| pin.0)", "None"),
            (projected, "head.meta.oldest_pin().map(|pin| pin.0)", "None"),
            (policy, "same_holds: prepared.snapshot.still_applies(self.database),", "same_holds: true,"),
            (policy, "same_pin: self.database.pinned_floor_time() == prepared.pin,", "same_pin: true,"),
            (policy, "if !stays_in_force(now) { return Ok(false); }", ""),
            (policy, "RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)? == prepared.in_force,", "true,"),
            (policy, "observed, prepared.floor, at, prepared.trim.as_ref()", "observed, prepared.floor, Lsn(prepared.floor.position), None"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_floor_retry_checks_the_original_writer_and_seal_and_reads_back_the_committed_floor(self):
        retry = "a raise retries only under the same authority or direct park"
        committed = "a failed or unfinished raise cannot supply a new cut"
        for law, original, replacement in (
            (retry, "checked_epoch: epoch,", "checked_epoch: observed.writer_epoch.0,"),
            (retry, "annex_only: head.differs_only_by_annex(original)", "annex_only: true"),
            (retry, "original.version.0, observed.last_seal.0,", "original.version.0, head.version.0,"),
            (committed, "Some(committed) if raise::reached(RestorableFloor::from_head(&committed)?.position, floor.position)",
             "Some(committed)"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_a_floor_raise_is_judged_at_the_floor_frame_log_position(self):
        """Engine audit A9, rt-scales: the annex floor is a version; the cold cut and deadline appends it is judged against are log
        positions, so the raise carries the floor frame's own position."""
        phys = "a floor raise judges the cold cut and pending deadline appends at the floor frame's log position, never its version (engine audit A9)"
        map_ = "the signed floor uses the aligned stream position for its version"
        parked = "a parked floor raise is judged at the log position of the floor's signed home frame (engine audit A9)"
        for law, original, replacement in (
            ("the awake floor is resolved under the observed writer",
             "if seat.epoch != writer_epoch.epoch || !seat.matches_observed(&observed) {", "if seat.epoch != writer_epoch.epoch {"),
            ("the awake floor is resolved under the observed writer",
             "raise_restorable_floor(observed, floor, at)", "raise_restorable_floor(observed, floor, Lsn(floor.position))"),
            (phys, "raise::judge(found, floor.position, at.0)", "raise::judge(found, floor.position, floor.position)"),
            (phys, "append.at().0), at.0)", "append.at().0), floor.position)"),
            (map_, "self.stream.own_lsn(version)", "Ok(Lsn(version.0))"),
            (parked, "                let at = boundary.position();\n", "                let at = Lsn(candidate.position);\n"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_restorable_floor_retains_its_root_and_original_batch(self):
        for law, original, replacement in (
            ("every pack at the inclusive floor stays", "index_step::seek(&self.packs, self.retired_through, position)",
             "index_step::seek(&self.packs, self.retired_through, Lsn(position.0 + 1))"),
            ("root retirement excludes the restore basis at the floor",
             "ordered.len(), floor,", "ordered.len(), kernel_step::RestoreFloor { version: u64::MAX, ..floor },"),
            ("root retirement is bounded by the annex position and time",
             "restorable.time_micros, catalog.fold().read_floor().0,", "None, catalog.fold().read_floor().0,"),
            ("root retirement is bounded by the annex position and time",
             "meta.as_ref().map(|meta| meta.readable_window().as_micros()), newest.root_publish.reader_lease_floor.0,",
             "None, newest.root_publish.t_through.0,"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "if !present_recovery_basis(head, newest)?", "if false"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "pin_floor.map(|pin| pin.0), scoped_hold_floor.map(|held| held.0),", "None, None,"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "root_serves_pruned_floor(newest, catalog, required, raised.time)",
             "root_serves_pruned_floor(newest, catalog, 0, raised.time)"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             ".signed_floor(Version(required), newest.through, facts).await?.is_none()", ".signed_floor(Version(required), newest.through, facts).await?.is_some()"),
            ("root retirement receives the confirmed head", "self.witnessed_lower(db).await, head,",
             "self.witnessed_lower(db).await, &unconfirmed_head,"),
            ("archive retirement uses only the confirmed annex",
             "let archive_floor = archive_floor_bound(&archive, head, self.storage.frame_facts()).await?.unwrap_or(Lsn(0));",
             "let archive_floor = head.map_or(Lsn(0), |head| head.value.recorded());"),
            ("the writer passes the same log and head into reclamation", "self.reclaim.collect(&self.domain_floor(), log, head).await",
             "self.reclaim.collect(&self.domain_floor(), log, &log. head().await.map_err(rtdb_log::log_error)?).await"),
            ("the cell collection bridge forwards the same log and head", "self.reach.collect(&self.erasure_for(floor), log, head).await",
             "self.reach.collect(&self.erasure_for(floor), log, &log.head().await.map_err(rtdb_log::log_error)?).await"),
            ("the collection seam forwards the same log and head",
             "Reclamation::over(storage, Arc::clone(&log.log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, head)",
             "Reclamation::over(storage, Arc::clone(&log.log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, &log.head().await.map_err(rtdb_log::log_error)?)"),
            ("collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop",
             "        log.check_head(&head.value).map_err(rtdb_log::log_error)?;\n        let lost = match", "        let lost = match"),
            ("collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop",
             "LostEnd::checked(log.database(), head)",
             "LostEnd::checked(Uuid::nil(), head)"),
            ("collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop",
             "Err(damaged) => return Err(damaged),",
             "Err(_) => return self.collect_standing(log, head).await,"),
            ("collection gets its database from the log whose head it used, and a damaged loss is never collected as a drop",
             "self.collect_after_head(log.database(), lost, Some(head), Some(log)).await",
             "self.collect_after_head(Uuid::nil(), lost, Some(head), Some(log)).await"),
            ("a retry reads the original receipt position",
             "        if !opens_frame(receipt) { return Ok(None); }\n        let lookup",
             "        let lookup"),
            ("a retry reads the original receipt position", "self.cut_lsn(receipt.basis.version())?",
             "self.cut_lsn(receipt.basis.position() + 1)?"),
            ("the readback takes the head and annex from the requested database key",
             "if object.key() != head_key(db) { return Err(Cause::InvalidBasis); }", ""),
            ("the readback takes the head and annex from the requested database key",
             "if !record.log_ref.same_log(db) { return Err(Cause::Corrupted); }\n        if matches!(shown, Shown::Base)", "if matches!(shown, Shown::Base)"),
            ("a private restore exposes the original basis or a working head for its own turn",
             "None if restore::marked(object.bytes()) => return Err(Cause::Busy),", ""),
            ("a private restore exposes the original basis or a working head for its own turn",
             "Some(turn) if turn.db == *db => self.shown_under(turn, &object).await?,", "Some(turn) => self.shown_under(turn, &object).await?,"),
            ("a private restore exposes the original basis or a working head for its own turn",
             "Self::Staged(working) => Some(working),", "Self::Staged(_) => Some(object.bytes()),"),
            ("the private restore can expose only a strictly later version of the same open database",
             "matches!(&head.head, Head::Ended { .. }), next.log_ref == head.log_ref,",
             "false, true,"),
            ("the public observation compares all fields against the full matched register",
             "if self.is_hidden() { return Err(Cause::Busy); }",
             ""),
            ("the public observation compares all fields against the full matched register",
             "cut == self.cut,",
             "true,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "actual, expected, matches!(&record.head, Head::Sealed { .. }), matches!(&record.head, Head::Ended { .. }),",
             "expected, expected, true, false,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "Some(Control::Resume(_)) => ControlBasis::Resuming,",
             "Some(Control::Resume(_)) => ControlBasis::Unfenced,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "self.commit_head(Replaced::unsealed(&register.object), bytes).await",
             "self.commit_head(Replaced::nothing(register.object.key()), bytes).await"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "if !control::admitted(proposed.control.as_ref().map(Control::kind), false, false, false)\n            || !annex_step",
             "if !annex_step"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "let stored = encode_with_birth(*epoch, *cut, record, evidence, *last_seal)?;",
             "let stored = encode_with_birth(next.version.0, *cut, record, evidence, *last_seal)?;"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "Self::admit_annex(&head.annex, &next.annex)?;\n        let (evidence", "let (evidence"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "(next.version.0, next.nonce), matches!", "(next.version.0, head.nonce), matches!"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "head.log_ref == next.log_ref, head.head == next.head,", "true, head.head == next.head,"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "\n            || !annex_step::direct(Self::history(&old), Self::history(&proposed))",
             ""),
            ("writes without events go directly to the per-database register",
             "stamped(held.map(|object| &object.stored), bytes)?",
             "stamped(None, bytes)?"),
            ("writes without events go directly to the per-database register",
             "put_if_exact(self.store.as_ref(), key, stored.clone(), condition).await?",
             "put_if_exact(self.store.as_ref(), key, stored.clone(), Condition::Absent).await?"),
            ("writes without events go directly to the per-database register",
             "&& !leaves_tenure(&object.stored, &bytes)? {", "&& false {"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_unstarted_release_requires_the_claimed_bytes(self):
        law = "only the original claim can release an unstarted restore"
        for original, replacement in (
            ("if self.stage.standing != Standing::Unstaged { return Err(Cause::Busy); }", ""),
            ("self.write_manifest(stage, &mark).await?;\n        self.release_mark(&stage.live).await", "self.release_mark(&stage.live).await"),
            ("self.write_head(live, live.bytes().slice_ref(mark.base)).await?;", "self.write_head(live, live.bytes().clone()).await?;"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))

    def test_an_end_without_a_root_is_proven_again_right_before_its_write(self):
        for law, original, replacement in (
            ("an End without a root is written only right after the segment that it gives up was proven unreadable again",
             "self.ask_last(key, head, next).await?;", ""),
            ("only a new proof that nobody reads the segment lets an End without a root through",
             "Answer::Unreachable => Cause::Unreachable,", "Answer::Unreachable => return Ok(()),"),
            ("only a new proof that nobody reads the segment lets an End without a root through",
             "undecided.waits == UndecidedOn::Copy", "false"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))

    def test_an_end_over_a_hidden_restore_replaces_only_the_object_it_was_judged_on(self):
        law = ("an End over a hidden restore replaces the exact marked object it was judged on, from the parked base, "
               "and nothing else passes under that turn")
        for original, replacement in (
            ("map(|mark| restore::ends(object.bytes(), mark))", "map(|_| true)"),
            ("Replacement::Busy => return Err(RegisterError::Busy.into()),", ""),
            ("self.release(object, moves || wakes, ending, said.recovers)", "self.release(object, true, ending, said.recovers)"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))
        law = "the turn of an End under a restore passes no other seal, and nothing once the restore is gone"
        for original, replacement in (
            ("if recovers || !matches!(envelope.next(), Next::End(Ending::Closed { .. }))", "if recovers"),
            ("said.ends_over = Some(turn.mark().clone());", ""),
            ("turn.is_some(), observed.is_hidden(),", "turn.is_some(), true,"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))

    def test_a_trim_basis_and_the_recovery_copies_keep_their_checks(self):
        for law, original, replacement in (
            ("the collection receipt is bounded by the settled segment frontier",
             "Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),",
             "Covered::Damaged(..) => return Ok(HistoryWriter::NotNeeded),"),
            ("a prune owed by an awake database goes to its writer on whichever node it sits",
             "mover.maintain(db, &MaintenanceWork::PruneHistory).await?;", "mover.prune_parked_history(db).await?;"),
            ("the writer asked for a prune drives it and stays in its tenure",
             "self.prune_seated(db, &seat).await?;", ""),
            ("only an attempt that never bore its database is disposed of without the proof that its keys are gone",
             "log == LogRetirement::default(), log.whole(), leases)", "true, log.whole(), leases)"),
            ("only a never-versioned bucket passes the cached recovery probe",
             "posture != Versioning::Unversioned", "false"),
            ("only exact readback settles a lost or ambiguous recovery create",
             "if self.already_shipped(key, &sealed, uncertain).await?", "if true"),
            ("recovery readback compares all bytes and treats a tombstone as erased",
             "copy == Some(current)", "copy.is_some()"),
            ("recovery readback compares all bytes and treats a tombstone as erased",
             "Stands::Other => Err(Error::ConflictingObject(key.to_string()))", "Stands::Other => Ok(true)"),
            ("recovery retirement retries the exact observed tag or creates an absent tombstone",
             "Retirement::Replace(tag) => Condition::Matches(tag)", "Retirement::Replace(_) => Condition::Absent"),
            ("recovery retirement retries the exact observed tag or creates an absent tombstone",
             "Err(RegisterError::Ambiguous) => Ok(RetirementReply::Ambiguous),", "Err(RegisterError::Ambiguous) => Ok(RetirementReply::Retired),"),
            ("recovery retirement retries the exact observed tag or creates an absent tombstone",
             "ship_step::retirement_reply_step(uncertain, reply)", "ship_step::retirement_reply_step(false, reply)"),
            ("raw segment slot retirement stays inside the log crate",
             "pub(crate) async fn retire(&self, log: &LogRef", "pub async fn retire(&self, log: &LogRef"),
            ("only the public head and a proven root name a checkpoint that permits a reclaim",
             "self.require_public_head()?;\n        if !root.proves(checkpoint)", "if !root.proves(checkpoint)"),
            ("only the public head and a proven root name a checkpoint that permits a reclaim",
             "if !root.proves(checkpoint) { return Err(Cause::InvalidBasis); }\n        NamedCheckpoint::confirm(",
             "NamedCheckpoint::confirm("),
            ("a trim basis joins the ledger's cut to the checkpoint Logkeeper names",
             "{ self.cut.covers(log, through) }", "{ through <= self.named.checkpoint().through }"),
            ("a trim basis joins the ledger's cut to the checkpoint Logkeeper names",
             "ReleasedRecord::of(&self.cut, segment.consistent(), segment.log_ref(), at)", "ReleasedRecord::of(&self.cut, true, segment.log_ref(), at)"),
            ("a released record without a cut exists in tests alone",
             "#[cfg(any(test, feature = \"test-fixtures\"))]\n    pub fn fixture(", "pub fn fixture("),
            ("a trim basis is a registered root that opens and reaches the cut", "register.select(evidence)", "Some(evidence)"),
            ("a trim basis is a registered root that opens and reaches the cut", "selected.basis(root.cut().through)", "selected.basis(Lsn(u64::MAX))"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_only_the_covered_log_calls_reach_a_destruction_of_records(self):
        for law, original, replacement in (
            ("a stored ending is read back from its records, which must agree",
             "disposal_step::agreed(&endings)", "disposal_step::agreed(&endings[..1])"),
            ("a released loss needs the stored record of a declared loss",
             "stored.ending.loss_end(lost.end()).map_err(|_| malformed_disposal())?",
             "lost.end()"),
            ("a root register goes only with its database's stored ending",
             "delete_root_register(&self, ended: &StoredEnding,", "delete_root_register(&self, ended: &Tombstone,"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))
        for law, original, replacement in (
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "log.trim_through(basis, accounted, through).await",
             "log.maintenance.trim_through(&name, through, basis.named()).await"),
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "log.shred_through(basis, accounted, through).await?", "log.maintenance.shred_through(&name, through).await?"),
            ("no production caller asks Logkeeper to destroy a part of a log past the checked calls of the log crate",
             "log.dispose(given_up, children).await", "log.maintenance.dispose_log(&name).await"),
        ):
            self.check_forbidden_replacements("restorable-floor", law, original, (replacement,))

    def test_a_log_goes_only_as_far_as_it_was_given_up_and_never_ahead_of_the_stored_row(self):
        for law, original, replacement in (
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             "if !basis.covers(&name, through) || !accounted.covers(database, through) {", "if !accounted.covers(database, through) {"),
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             "if !basis.covers(&name, through) || !accounted.covers(database, through) {", "if !basis.covers(&name, through) {"),
            ("nothing of a log is given up past its trim basis or past what the archive accounts for",
             " || !basis.covers(&name, given_up) || !accounted.covers(database, given_up) { return Ok(row); }", " { return Ok(row); }"),
            ("what is given up is stored before a key or a copy of it goes",
             "let mut row = self.give_up_through(log, basis, accounted, through).await?;", "let mut row = self.log_retirement(database).await?;"),
            ("what is given up is stored before a key or a copy of it goes",
             "row = self.edit_log_retirement(database, |row| row.end_at(end.0, &segments)).await?;", "row.end_at(end.0, &segments)?;"),
            ("an edit of what is given up replaces only the row it was made on",
             "self.write_tagged_bytes(&key, tag.as_ref(), next.encode()?)", "self.write_tagged_bytes(&key, None, next.encode()?)"),
            ("an edit of what is given up replaces only the row it was made on",
             "step::finish_edit(outcome, next)", "Some(next)"),
            ("an edit of what is given up replaces only the row it was made on",
             "step::observation_step(observed, LogRetirement::default())", "step::observation_step(None, LogRetirement::default())"),
            ("an ended log goes only for its own database and at the one end stored for it",
             "step::EndEdit::Conflict => Err(malformed_retirement()),", "step::EndEdit::Conflict => Ok(()),"),
            ("an ended log goes only for its own database and at the one end stored for it",
             "if given_up.db() != database { return Err(malformed_retirement()); }", ""),
            ("an ended log goes only for its own database and at the one end stored for it",
             "row.ended.filter(|ended| ended.end == end.0)", "row.ended"),
            ("a copy in the recovery history goes only after the key of its segment and leaves the row only once it is gone",
             ".filter(|copy| step::copy_due_step(copy.end, gone, ended))", ""),
            ("a copy in the recovery history goes only after the key of its segment and leaves the row only once it is gone",
             "step::copy_window_step(windows)", "step::copy_window_step(0)"),
            ("a copy in the recovery history goes only after the key of its segment and leaves the row only once it is gone",
             "if log.retire_shipped(copy).await? { break; }", "log.retire_shipped(copy).await.ok(); break;"),
            ("an advancing receipt keeps the latest expired lease and reserves one slot",
             "step::uncovered_cut_step(self.keys_gone_through(), through)", "Some(through)"),
            ("an advancing receipt keeps the latest expired lease and reserves one slot",
             "self.keys.iter().rposition(|gone| past(gone.until))", "self.keys.iter().position(|gone| past(gone.until))"),
            ("an advancing receipt keeps the latest expired lease and reserves one slot",
             "step::lease_window(self.keys.len(), expired)", "step::lease_window(self.keys.len(), None)"),
            ("an advancing receipt keeps the latest expired lease and reserves one slot",
             "self.keys.drain(..first);", "self.keys.drain(..=first);"),
            ("an advancing receipt keeps the latest expired lease and reserves one slot",
             "self.keys.truncate(keep);", ""),
            ("a record counts as unreadable only once the lease of its key has passed and no copy of it is left",
             "ended.keys_until.map(&past)", "ended.keys_until.map(|_| true)"),
            ("a record counts as unreadable only once the lease of its key has passed and no copy of it is left",
             ".rev().find(|gone| past(gone.until))", ".next_back()"),
            ("a record counts as unreadable only once the lease of its key has passed and no copy of it is left",
             "self.copies.iter().map(|copy| copy.base).min()", "None"),
            ("a record counts as unreadable only once the lease of its key has passed and no copy of it is left",
             "step::whole_log(ended, self.copies.len())", "step::whole_log(ended, 0)"),
            ("a parked log is given up under the basis of its own seal, and its records lose their keys before the row stores it",
             "self.trim_basis(log, TrimEvidence::Parked(seal.clone())).await?", "self.trim_basis(log, evidence).await?"),
            ("a parked log is given up under the basis of its own seal, and its records lose their keys before the row stores it",
             "self.puncture_segment_records(log, ended, *end, basis).await?;", ""),
            ("a parked log is given up under the basis of its own seal, and its records lose their keys before the row stores it",
             "self.arm_collection(log.database()).await?;\n        records.retire_through(", "records.retire_through("),
            ("the keys of unread records stay only once nobody can read the segment",
             "let nowhere = log.certify_unreadable(segment.genesis.base, through, &[]).await.is_ok();", "let nowhere = true;"),
            ("the keys of unread records stay only once nobody can read the segment",
             "Ask::Filter => view.puncture_staged_filter().await?,", "Ask::Filter => {}"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_no_record_goes_before_the_archive_accounts_for_its_segment(self):
        for law, original, replacement in (
            ("a segment's records are punctured only once the archive accounts for all of them",
             "Ask::Archive => self.kept = Some(view.kept_records(log, segment, through).await?),", "Ask::Archive => {}"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_owner_segments_register_after_the_cas_under_the_current_epoch(self):
        """R79 §3.2 (S1, S2, S3, CR9): owner segment registration, home's acceptance, supersession and the S3 exemption."""
        for law, original, mutants in (
            ("an owner's seat sends no frame to a segment home has not registered (R79 §3.2, CR9)",
             "if !self.is_registered() {", ("if false {",)),
            ("an owner's seat sends no frame to a segment home has not registered (R79 §3.2, CR9)",
             "turn::registered(self.registration.is_some(), acknowledged, self.stand().segment.id.0)",
             ("acknowledged.is_some()",)),
            ("the seat opens the installed segment, its genesis digest and its base (R79 §3.2, S1)",
             "genesis_digest: segment_genesis_digest(&segment.genesis.bytes()),\n        }\n    }",
             ("genesis_digest: [0; 32],\n        }\n    }",)),
            ("the first registration acknowledges the installed segment under the registrar binding only after durability (R79 §3.2, S2)",
             "registrar.register(SegmentOpening::from(segment)).await?;",
             ("let _ = registrar.register(SegmentOpening::from(segment)).await;",)),
            ("the first registration acknowledges the installed segment under the registrar binding only after durability (R79 §3.2, S2)",
             "if state.acknowledged == Some((segment.id, binding)) {",
             ("if state.acknowledged.is_some() {",)),
            ("a roll in place registers its fresh segment after the head CAS and before the seat appends there, and a refused registration withdraws the seat (R79 §3.2, S2)",
             "if registrar.register(SegmentOpening::from(&segment)).await.is_err() {",
             ("if Ok::<(), Anomaly>(drop(registrar)).is_err() {",)),
            ("a roll in place registers its fresh segment after the head CAS and before the seat appends there, and a refused registration withdraws the seat (R79 §3.2, S2)",
             ("if registrar.register(SegmentOpening::from(&segment)).await.is_err() {\n"
              "                    stand.mark_fenced();\n"
              "                    self.withdrawn.store(true, Ordering::Release);\n"
              "                    return Err(Cause::Fenced.into());"),
             (("if registrar.register(SegmentOpening::from(&segment)).await.is_err() {\n"
               "                    stand.mark_fenced();\n"
               "                    self.withdrawn.store(true, Ordering::Release);"),)),
        ):
            self.check_rejected_replacements("owner-segments", law, original, mutants)

    def test_disposal_derives_the_issuer_from_the_dropped_database_and_head(self):
        self.check_rejected_replacements(
            "disposal-tombstone", "the disposal witness takes the cut and the retention time that the proven drop names",
            "EndedIssuer::from_head(db, head)", ("EndedIssuer::from_head(Uuid::nil(), head)",),
        )

    def test_terminal_drop_compares_the_recorded_cut_successor_and_capture(self):
        for original, replacement in (
            ("cut.through.0", "self.expected.position"),
            ("memo.successor.as_u128()", "db.0.as_u128()"),
            ("memo.capture_digest", "self.capture_digest"),
        ):
            self.check_rejected_replacements(
                "terminal-disposal", "the register drop agrees on the memo identity and expected position",
                original, (replacement,),
            )

    def test_split_disposal_and_replay_bind_the_ordered_decision_and_its_evidence(self):
        for law, original, replacement in (
            ("a split receipt preserves the asked cause and verifies its parent Exact seal",
             "sealed.cause != asked.cause.as_ref().map(proto::terminal_sealed::Cause::from)", "false"),
            ("a split receipt preserves the asked cause and verifies its parent Exact seal",
             "sealed_version(sealed.r#final.as_ref(), sealed.sealed.as_ref(), sealed.frame.as_ref(), &sealed.database_id, facts).map(drop)",
             "Ok(())"),
            ("a dropped terminal database replays through its retained decision",
             "read: LifecycleRead::ReplayTerminal { db },",
             "read: LifecycleRead::Head { db },"),
        ):
            self.check_rejected_replacements("terminal-split", law, original, (replacement,))

    def test_terminal_replay_cannot_answer_a_deciding_record(self):
        finalized = "TerminalRecord::Sealed(sealed) | TerminalRecord::Dropped(sealed) => Some(sealed),"
        self.check_rejected_replacements(
            "terminal-disposal", "only sealed and dropped replay their recorded decision",
            finalized, (finalized.replace("=>", "| TerminalRecord::Deciding(sealed) =>"),),
        )

    def test_terminal_memo_encoding_never_omits_its_version(self):
        version = "#[codec(tag = 1)]"
        self.check_rejected_replacements(
            "terminal-disposal", "terminal memo version and field lengths are fixed", version, ("", "#[codec(tag = 2)]"),
        )

    def test_terminal_memo_decoding_preserves_both_identifiers(self):
        self.check_rejected_replacements(
            "terminal-disposal", "terminal memo decode checks the version and length before splitting the fields",
            "successor: Uuid::from_bytes(successor), capture_digest",
            ("successor: Uuid::nil(), capture_digest", "successor: Uuid::from_bytes(successor), capture_digest: [0; 32]"),
        )

    def test_a_terminal_record_projects_both_database_names(self):
        self.check_rejected_replacements(
            "terminal-disposal", "only a closing memo shows a decision and the head must name no other database",
            "last, head.checkpoint().map(|checkpoint| checkpoint.log_ref.log.0)",
            ("None, head.checkpoint().map(|checkpoint| checkpoint.log_ref.log.0)", "last, None"),
        )

    def test_a_sealed_terminal_head_alone_cannot_witness_disposal(self):
        decided = "drop_read::terminal(memo.encode().bytes().len(), cut)"
        self.check_rejected_replacements(
            "terminal-disposal", "only a closing memo shows a decision and the head must name no other database",
            decided, ("drop_read::terminal(0, cut)",),
        )

    def test_terminal_disposal_cannot_substitute_the_local_clock_for_keeper_time(self):
        witnessed = "self.time.observe().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })"
        self.check_rejected_replacements(
            "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
            witnessed, ("Some(Witness { lower: (self.storage.options().clock)(), upper: (self.storage.options().clock)() })",),
        )
        for original, replacement in (
            ("let lineage_destroyed = matches!(birth_records::database_destroyed(self.storage.store(), self.storage.families(), ended.db()).await, Ok(true));",
             "let lineage_destroyed = false;"),
            ("let tombstone_present = matches!(self.storage.disposed(ended.db()).await, Ok(true));", "let tombstone_present = false;"),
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
        self.check_rejected_replacements(
            "terminal-disposal", "a recorded drop is compared with the decision of the head and keeps its retention time",
            "retain_until: dropped.retain_until()", ("retain_until: request.retain_until",),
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
        result = ('            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, '
                  '"The fork cut is below the sealed parent\'s restorable floor"));\n'
                  '        }\n'
                  '        Ok(true)')
        self.check_rejected_replacements(
            "terminal-disposal", "fork admission reads the hold, checks its keeper bound and floor, and leaves its deadline untouched",
            result, (result.replace("        Ok(true)",
                                    "        self.renew_terminal_hold(parent, until).await?;\n        Ok(true)"),),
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

    def test_writer_tick_reseals_only_when_needed_and_rechecks_afterward(self):
        self.check_rejected_replacements(
            "seat-roll", "the seat version comes from a fresh head naming its segment",
            "    if !seat.matches_observed(&observed) {\n        return Err(rtdb_log::errors::no_writer());", ("    if false {\n        return Err(rtdb_log::errors::no_writer());",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the agent hands a reseal to the cell lifecycle",
            "match self.acts.roll_seat(db, expected, reopening).await {", ("match self.acts.roll(db, reopening).await {",),
        )
        guard = "if self.needs_reseal_for(db, &serving) {\n"
        reseal = "            self.reseal_for(db, &serving).await;\n        }\n"
        recheck = "        self.needs_reseal_for(db, &serving)"
        self.check_rejected_replacements(
            "seat-roll", "the writer tick requests reseal when the seat needs it",
            guard + reseal + recheck,
            ("if true {\n" + reseal + recheck, guard + "        }\n" + recheck,
             guard + reseal + "        false"),
        )

    def test_append_error_schedules_the_writer_tick_even_while_another_use_holds_the_seat(self):
        law = "an append error schedules the same reseal as the writer tick"
        visit = "let visit = *requests == 0 || needs_reseal(seated, attachment);"
        for binding, original, mutant in (
            (law, visit, visit.replace(" || needs_reseal(seated, attachment)", "")),
            (law, "visit && self.schedule(id, now)", "visit && self.schedule(id, now + MIN_TICK)"),
            (law, "if !seat.ptr_eq(&Arc::downgrade(&seated.seat)) { return false; }\n        let Usage::Serving(requests)",
             "let Usage::Serving(requests)"),
            ("the last use notifies the writer tick when the schedule changes",
             "{\n            residency.residency.rescheduled.notify_one();", "{\n            let _ = &residency;"),
            ("parking defers while the next writer tick owes a reseal",
             "|| needs_reseal(seated, tenancy)",
             ""),
            ("the writer tick runs chores before rescheduling the seat",
             "let again = self.chores_for(db, &serving).await;", "let again = false;"),
        ):
            self.check_rejected_replacements("seat-roll", binding, original, (mutant,))

    def test_roll_cannot_install_without_calling_reseal(self):
        reseal = "Some((log, _)) => log.reseal(writer, checkpoint).await,"
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            reseal, ("Some(_) => Ok(writer),",),
        )

    def test_roll_cannot_swap_the_capability_under_a_read_lock(self):
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            ("rtdb_effects::yield_now().await;\n"
             "        }\n"
             "        let mut held = self.exclusive().await;"), (("rtdb_effects::yield_now().await;\n"
                     "        }\n"
                     "        let mut held = self.held.read().await;"),),
        )

    def test_a_wait_for_room_cannot_hold_up_a_roll(self):
        wait = "a wait for room listens before it takes its share, and gives the share up when the whole capability is asked for"
        whole = "who asks for the whole capability says so each time that it has to wait"
        for law, original, mutant in (
            (wait, "() = asked => false,\n            };\n            if room {", "() = asked => true,\n            };\n            if room {"),
            (wait, "() = writer.ready() => true,\n                () = asked => false,",
             "() = writer.ready() => true,"),
            (wait, "asked.as_mut().enable();\n            let held = Arc::clone(&self.held).read_owned().await;",
             "let held = Arc::clone(&self.held).read_owned().await;\n            asked.as_mut().enable();"),
            (whole, "self.asked.notify_waiters();", ""),
            (whole, "if held.is_pending() {", "if held.is_ready() {"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))
        self.check_forbidden_replacements(
            "seat-roll", "the seat takes the whole capability only through its one request",
            "        let mut held = self.exclusive().await;\n        self.withdrawn.store(true, Ordering::Release);",
            ("        let mut held = self.held.write().await;\n        self.withdrawn.store(true, Ordering::Release);",),
        )

    def test_seat_append_retries_only_definite_expiry_once_at_the_same_position(self):
        shell = "seat-roll"
        law = "only a definite expiry gets a single resend at the same position"
        self.check_rejected_replacements(
            shell, law, "if !resends(expired, records.sealed_for().is_bound()) {",
            ("if !resends(expired, false) {",),
        )
        self.check_rejected_replacements(
            shell, law, "let expired = matches!(outcome, Err(VerifiedAppendError::Write(WriteFailure::Definite(Cause::Expired))));",
            ("let expired = outcome.is_err();",),
        )
        self.check_rejected_replacements(
            shell, "the seat rejects sealed frames bound to another segment before sending",
            "SealedFor::Mixed => false,\n        };\n        if !fits {", ("SealedFor::Mixed => true,\n        };\n        if !fits {", "SealedFor::Mixed => false,\n        };\n        if false {"),
        )
        self.check_rejected_replacements(
            shell, law, "Ok(pending) => pending.outcome.await,", ("Ok(pending) => return pending.outcome.await,",), occurrences=2,
        )
        expired = "Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Expired)))"
        resend = "self.send_waiting_stand(at, &records, kind, verifier).await"
        self.check_rejected_replacements(
            shell, law, resend, (
                resend.replace("at,", "Lsn(at.0 + 1),"),
                f"match {resend} {{\n"
                f"            {expired} => {resend},\n"
                "            outcome => outcome,\n"
                "        }",
            ),
        )

    def test_roll_cannot_restore_a_tail_from_before_reseal(self):
        latest = "let mut tail = published.tail.clone();"
        self.check_rejected_replacements(
            "seat-roll", "roll uses the latest published tail and installs only the capability reseal returns",
            latest, (latest.replace("published", "stand"),),
        )

    def test_roll_initial_admission_checks_the_fence_signal(self):
        guard = "Ok(false) | Err(_) => return Ok(Roll::Fenced),"
        self.check_rejected_replacements(
            "seat-roll", "database roll passes the current segment and its checkpoint to the seat",
            guard, ("Ok(false) | Err(_) => {}",),
        )
        self.check_rejected_replacements(
            "seat-roll", "database roll passes the current segment and its checkpoint to the seat",
            "=> return Err(rtdb_log::log_error(refusal)),", ("=> return Ok(Roll::Fenced),",),
        )

    def test_roll_marks_unknown_fenced_and_equivocated_results_for_admission(self):
        for original, mutants in (
            ("WriteFailure::Definite(Cause::Fenced | Cause::HeadMoved { .. }) => Answer::Fenced,",
             ("WriteFailure::Definite(Cause::Fenced) => Answer::Fenced,", "WriteFailure::Definite(Cause::HeadMoved { .. }) => Answer::Fenced,")),
            ("Mark::Doubtful => stand.mark_unknown(),", ("Mark::Doubtful => stand.mark_fenced(),",)),
        ):
            self.check_rejected_replacements(
                "seat-roll", "capability observations separate an unknown append from authority loss (R87 SL′)", original, mutants,
            )

    def test_roll_checks_the_fence_signal_after_draining(self):
        guard = "match stand.standing(false) {\n            Standing::Open => {}\n            Standing::Fenced => return Err(Cause::Fenced.into()),"
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            guard, (guard.replace("return Err(Cause::Fenced.into())", "{}"),),
        )

    def test_a_lost_roll_cannot_keep_rolling_in_place(self):
        signal = "self.observed(Err(failed.error))"
        self.check_rejected_replacements(
            "seat-roll", "a CAS loser marks the old segment before returning its failed writer",
            signal, ("Err(failed.error)",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the lifecycle tears down a fenced or lost roll and never tries it again in place",
            "Ok(Roll::Fenced) => Told::Fenced,", ("Ok(Roll::Fenced) => Told::Idle,",),
        )

    def test_a_rolled_head_fork_cannot_use_the_later_head(self):
        law = "a head fork that rolls uses the rolled end in application coordinates"
        for original, mutant in (
            ("ForkFrom::Head | ForkFrom::Bitemporal { system_time: None, position: None, .. }, Some(end)", "ForkFrom::Head, Some(end)"),
            ("Some(end)) if admitted.is_none() => {", "Some(end)) => {"),
            ("ForkFrom::Position(self.database.require_prefix()?.stream.version(end)?.0)", "ForkFrom::Head"),
            ("let valid_time = from.valid_time();\n            let from = match", "let valid_time = None;\n            let from = match"),
        ):
            self.check_rejected_replacements("seat-roll", law, original, (mutant,))

    def test_a_terminal_seal_checks_its_predecessor_and_keeps_the_held_bound(self):
        for law, original, mutants in (
            ("a successor or split End never rebases the exact evidence predecessor",
             ("let observed = registers.read(&self.db, ending_turn).await?;\n"
              "        check_seal_predecessor(&observed.head, version)?;"),
             ("let observed = registers.read(&self.db, ending_turn).await?;",)),
            ("a successor or split End never rebases the exact evidence predecessor",
             "let ending_turn = self.restore_turn().filter(|turn| turn.ends());",
             ("let ending_turn = self.restore_turn();",)),
            ("a successor or split End never rebases the exact evidence predecessor",
             "self.heads().replace(Route::EndHeld(held), envelope).await",
             ("self.heads().replace(Route::End, envelope).await",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "Some(Delivery::Recover(held)) => envelope.recovering(held),",
             ("Some(Delivery::Recover(_)) => envelope,",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "None => return Err(Cause::InvalidBasis.into()),", ("None => envelope,",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "Next::End(_) => After::Ended,", ("Next::End(_) => After::Hot,",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "dispatch(route, after(envelope.next()))", ("dispatch(route, After::Hot)",)),
            ("a successor or split End never rebases the exact evidence predecessor",
             "let envelope = self.prepare_terminal_at(version, LogEnding::Drop { through: held.last }, last_masking, evidence).await?;",
             ("let envelope = self.prepare_terminal_at(version, LogEnding::Drop { through: crate::Lsn(0) }, last_masking, evidence).await?;",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, mutants)

    def test_a_call_takes_only_a_checkpoint_that_was_made(self):
        shell = "checkpoint-made"
        self.check_rejected_replacements(
            shell, "a roll that the log seals itself carries the checkpoint its caller gave",
            "writer.reseal(checkpoint).await", ("writer.reseal(None).await",),
        )
        law = "a parked root object is put on the checkpoint of a root of its own database, under the epoch that parks it"
        self.check_rejected_replacements(
            shell, law, "parked_checkpoint(direct, matches!(image.decode()?, ColdRoot::Root(_)))",
            ("parked_checkpoint(image.basis.own_checkpoint(), true)", "direct"),
        )
        self.check_rejected_replacements(
            shell, "the newest root of a segment is handed over only once its object is read back",
            "root.rooted(checkpoint).map(Some).ok_or_else(invalid)", ("Ok(Some(RootedCheckpoint::unread(checkpoint)))",),
        )
        self.check_rejected_replacements(
            shell, "a segment roll hands over the newest root published in the segment it leaves",
            "self.database.store.as_ref(), self.database.options.database, segment.id).await?;",
            ("self.database.store.as_ref(), self.database.options.database, seat.segment().id).await?;",),
        )
        for law, original, mutants in (
            ("a roll sends the checkpoint that its caller gave", "        let resealed = match origin {",
             ("        let checkpoint = writer.checkpoint(stand.segment.base, root, floor).ok();\n"
              "        let resealed = match origin {",
              "        let checkpoint = None;\n        let resealed = match origin {")),
            ("a recovered end is what a checked fence certificate gives",
             "let (end, chain) = fenced_end(verifier, segment, certificate)?;", ("let (end, chain) = certificate.claimed();",)),
            ("a fence gives a compared end only where the image admits it",
             "        image.admits_end(self.segment, self.base, self.end, &self.chain)", ("        image.packet().is_some()",)),
            ("a restore gives a compared end only where the seal that holds its record names it",
             "if !closing::is_the_packet(packet, Place { previous: previous.0, at: at.0 }) { return Ok(None); }",
             ("if !closing::is_the_packet(packet, Place { previous: seal.previous_last.0, at: at.0 }) { return Ok(None); }", "")),
            ("a restore gives a compared end only where the seal that holds its record names it",
             "fenced_chain: seal.chain == chain }", ("fenced_chain: true }",)),
            ("a parked root was read back and ends at its compared end, over the same chain", "closing::ends_there(cut.through.0, end.through.0, cut.chain == end.chain)",
             ("closing::ends_there(cut.through.0, end.through.0, true)", "Some(())")),
            ("the seal of a park names the end, the chain and the root digest of its parked root",
             "through: self.end.through, chain: self.end.chain, opaque_root_digest: self.opaque_root_digest,",
             ("through: self.last_masking, chain: self.end.chain, opaque_root_digest: self.opaque_root_digest,",)),
            ("a cut root parks on its stored object read back, on its own masking record and at the compared end",
             "rtdb_log::ParkedRoot::cut(&proven, self.last_masking, end)", ("rtdb_log::ParkedRoot::cut(&proven, end.through(), end)",)),
            ("a published checkpoint comes out of the root register and the stored object it names",
             "let Some(checkpoint) = carried_checkpoint(&image, through)?.cloned() else { return Ok(None) };",
             ("let checkpoint = entry.claimed_checkpoint();",)),
            ("a published checkpoint comes out of the root register and the stored object it names",
             "published.filter(|published| published.checkpoint.genesis().id() == segment)", ("published",)),
            ("a recovery roll hands over the newest root published in the segment it leaves",
             "self.database.store.as_ref(), self.database.options.database, from).await?;",
             ("self.database.store.as_ref(), self.database.options.database, seat.segment().id).await?;",)),
            ("a withdrawn writer hands over the newest root published in its own segment",
             "newest_rooted(store, self.log.database(), self.writer.segment().id).await",
             ("newest_rooted(store, self.log.database(), predecessor).await",)),
            ("a park's root is cut from a folded head whose rows are all in files, once its pages are written",
             "        if !head.live().last_writes().is_empty() { return Err(unflushed()); }\n        let told", ("        let told",)),
            ("a park compares its fence with the fold that its root was cut from",
             "fenced.compared(&self.database.require_prefix()?.consumed())", ("fenced.compared(&rtdb_log::segment_log::ImageEnd::Opened)",)),
            ("a restore folds its record only once its packet is the one the fence closed",
             "log.restored_end(&segment, parked.through, placed.at, keeper_chain).await.map_err(log_anomaly)? else {",
             ("log.restored_end(&segment, parked.through, placed.at, claimed).await.map_err(log_anomaly)? else {",)),
            ("the private restore frame uses the reserved opening and the packet closed by its fence",
             "let segment = attempt.reserve(at).await?;", ("let segment = attempt.reserve(Lsn(0)).await?;",)),
            ("the private restore frame uses the reserved opening and the packet closed by its fence",
             "show_step::closed_at(at.0, end.0, verified.closes(&fence))", ("show_step::closed_at(end.0, end.0, verified.closes(&fence))",)),
            ("a declared loss takes the durable point of the store and the birth of its successor",
             "Continued::of(db, named, proven, given_up, &birth.basis)", ("Continued::of(db, named, proven, given_up, &RootBasis::Empty)",)),
            ("a declared loss asks the members of the segment before the lost one once more right before the seal",
             "                let given_up = self.give_up_replaced(db, &case.current, &case.genesis, case.through, &order.evidence).await?;\n",
             ("                let given_up = earlier;\n",)),
            ("a failed recovery leads to a given-up segment only when the keepers gave it nothing",
             "Err(error) if decide::keepers_gave_nothing(&error) => point_run::Told::GaveNothing(error),",
             ("Err(error) => point_run::Told::GaveNothing(error),",)),
            ("a failed recovery leads to a given-up segment only when the keepers gave it nothing",
             "reaches_older: decide::loss_covers(&point, older),", ("reaches_older: true,",)),
            ("the head, the key home and the stored roots answer before the members of a replaced segment are asked",
             "            return Err(log_error(refusal));\n        }\n        let buffers", ("        }\n        let buffers",)),
            ("the head, the key home and the stored roots answer before the members of a replaced segment are asked",
             "        refuse_stored_end(buffers.object_store().as_ref(), db, end.through).await?;\n", ("",)),
            ("a root object that does not open is no proof that a replaced segment left nothing",
             "if stored.is_some_and(|image| image.through >= end) {", ("if false {",)),
            ("a root object that does not open is no proof that a replaced segment left nothing",
             "Some(end)).await?.undamaged()?;", ("Some(end)).await?.or_older().0;",)),
            ("the successor of a loss is born only after the members of a given-up segment were asked",
             "            self.give_up_replaced(lost, &observed, genesis, durable.through, evidence).await?;\n", ("",)),
            ("an End without a root opens only with an account of every member of the segment it gives up",
             "given_up.accounts_for(kept, self.survivor)", ("true",)),
            ("what continues a loss is the durable point that its successor was born from",
             "        if !rtdb_log::seat::matches_loss_basis(DatabaseId::from(lost.0), &point_of(lost_birth), lost_birth, basis) { return None; }\n", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("only a parked root builds the seal that parks a head",
             "        let (next, stored) = parked.root.store(self.database.store.as_ref(), &seat.log, own, parked.image, parked.end).await?;",
             ("        let next = Next::Park { cut: SealedCut { through: end, chain: parked.end.chain(), opaque_root_digest: digest } };",)),
            ("only the writer's cut root makes a parked root", "        let (durable, given_up) = self.loss_durable(db, &current).await?",
             ("        let next = rtdb_log::ParkedRoot::cut(bytes, end.through(), floor, end);\n        let (durable, given_up) = self.loss_durable(db, &current).await?",)),
            ("a seal to Open carries no checkpoint of its caller",
             "            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint: None, last_allowed: None })",
             ("            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint: Some(checkpoint), last_allowed: None })",
              "            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint, last_allowed: None })")),
            ("only decide::lost builds the End of a declared loss", "                let ending = decide::lost(&order.evidence, continued);",
             ("                let ending = LogEnding::Lost { evidence, durable: Some(checkpoint), successor: None };",
              "                let ending = Ending::Lost { evidence, durable: Some(checkpoint) };")),
            ("only the declared loss asks for the End of a loss",
             "        let (next, stored) = parked.root.store(self.database.store.as_ref(), &seat.log, own, parked.image, parked.end).await?;",
             ("        let next = decide::lost(&evidence, continued);",)),
            ("a writer hands over no checkpoint but a published one", "log.reseal(writer, handover).await",
             ("log.reseal(writer, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "seat.writer.roll(from, handover).await", ("seat.writer.roll(from, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "seat.writer.roll_onward(segment.id, handover).await",
             ("seat.writer.roll_onward(segment.id, certified).await",)),
            ("the seat makes no checkpoint for a reseal", "        match exclusive.log.reseal(writer, None).await {",
             ("        match exclusive.log.reseal(writer, Some(own)).await {",)),
            ("three places make a compared end", "    pub fn end(&self) -> Lsn { self.end }",
             ("    pub fn trusted(&self) -> ComparedEnd { ComparedEnd { through: self.end, chain: self.chain } }",)),
            ("only a test names an end that was not compared",
             "    #[cfg(any(test, feature = \"test-fixtures\"))]\n    pub fn assumed(through: Lsn, chain: Digest32)",
             ("    pub fn assumed(through: Lsn, chain: Digest32)",)),
            ("a prepared park is built there only for its digest", "    let envelope = SealEnvelope::new(log, expected, Next::Park { cut: *cut }).with_annex(annex.clone()).digest();",
             ("    let envelope = SealEnvelope::new(log, expected, Next::Park { cut: *cut }).digest();",)),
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
        self.check_rejected_replacements(
            shell, "the fence that the caller asked for is a fresh answer",
            "segment.fence_end(&certificate, verifier.now())", ("segment.fence_end_kept(&certificate, verifier)",),
        )
        self.check_rejected_replacements(
            shell, "the shipper consumes authenticated chunks from the exact retained cut",
            "source.authenticate(CHUNK_RECORDS as u32)", ("source.unchecked(CHUNK_RECORDS as u32)",),
        )
        self.check_rejected_replacements(
            shell, "recovery checks each physical position before omitting it from the stored bytes",
            "ship_step::export_slot(first.0, offset, position.0)",
            ("ship_step::export_slot(first.0, 0, position.0)", "ship_step::export_slot(first.0, offset, first.0)"),
        )
        self.check_rejected_replacements(
            shell, "retirement fences the manifest and then every chunk of the same extent",
            "let key = keys.chunk(start);", ("let key = keys.chunk(base);",),
        )
        self.check_rejected_replacements(
            shell, "retirement fences the manifest and then every chunk of the same extent",
            "}).buffered(4).try_collect::<Vec<_>>().await?;", ("}).buffered(4).try_collect::<Vec<_>>().await.ok();",),
        )
        self.check_rejected_replacements(
            shell, "only simultaneous exhaustion permits publication of the recovery manifest",
            "Supply::Missing | Supply::Extra => return Err(crate::log_error(Cause::Corrupted)),",
            ("Supply::Missing | Supply::Extra => break,",),
        )
        self.check_forbidden_replacements(
            shell, "the shipper leaves kept evidence verification to Logkeeper",
            "self.keepers.ciphertext(segment, fence, verifier)", ("segment.fence_end_kept(fence, verifier)",),
        )
        self.check_forbidden_replacements(
            shell, "only the listed functions judge by the anchors of kept evidence, because a fresh answer under them lets a retired CA act today",
            "certificate.verify(segment, version, verifier.now()).map(|()| Self(()))",
            ("certificate.verify_kept(segment, version, verifier).map(|()| Self(()))",),
        )
        for path, original, mutant in (
            ("log/src/segment_log.rs", ".append_lower_bound(&header, seat.log.verifier.now(), policy_floor)",
             ".append_lower_bound_kept(&header, seat.log.verifier.as_ref(), policy_floor)"),
            ("log/src/segment_log.rs", "RoundJudge::Fresh(seat.log.verifier.now())", "RoundJudge::Kept(seat.log.verifier.as_ref())"),
            ("log/src/segment_log.rs", "header.sealed_idle_witness(&genesis.header(), lsn, seat.log.verifier.now())",
             "header.checked_idle_witness(&genesis.header(), lsn, seat.log.verifier.as_ref())"),
            ("log/src/database_scope.rs", "certified_end(verifier, segment, |segment| segment.fence_end(&certificate, verifier.now()))",
             "certified_end(verifier, segment, |segment| segment.fence_end_kept(&certificate, verifier))"),
            ("log/src/parked_root.rs", "fence.verify_evidence_now(self.verifier.now())",
             "fence.verify_evidence(self.verifier.as_ref())"),
            ("dr-recovery/src/family_head/recovery/witness/tenure.rs", "evidence.verify_now(self.verifier.now())", "evidence.verify(self.verifier.as_ref())"),
        ):
            self.check_forbidden_replacements(
                shell, f"no other function of `{path}` judges by the anchors of kept evidence", original, (mutant,),
            )
        for law, original, mutant in (
            ("`authenticate_roll` judges kept evidence in 2 places",
             "successor.verify_kept(verifier)?;", "successor.verify(verifier.now())?;"),
            ("`authenticate_roll` judges kept evidence in 2 places",
             "!prior.verify_kept_writer_binding(verifier)", "false"),
            ("`verify` judges kept evidence of a parked fence", "checkpoint.verify_evidence(identities)", "checkpoint.verify_evidence_now(identities.now())"),
            ("`checked_segment` judges kept evidence in 2 places",
             "certificate.verify_kept(&segment, HeadVersion(self.predecessor), verifier)?",
             "certificate.verify(&segment, HeadVersion(self.predecessor), verifier.now())?"),
            ("`open_verified` judges kept evidence", "match frame.opening.header.checked_idle_witness_bound(",
             "match frame.opening.header.sealed_idle_witness("),
            ("`kept_fenced_end` judges kept evidence", "segment.fence_end_kept(carried, verifier)",
             "segment.fence_end(carried, verifier.now())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_the_calls_that_change_a_log_are_the_listed_ones(self):
        shell = "log-calls"
        self.check_rejected_replacements(
            shell, "the register's own head writes are the control write and the write of evidence or of a private restore",
            "        self.commit_head(Replaced::unsealed(before), bytes).await",
            ("        self.store.put_if(before.key(), bytes, Condition::Matches(before.tag().clone())).await",),
        )
        for law, original, mutant in (
            ("a pending restore is lost only under a verified certificate of its segment",
             "GivenUp::by_loss(&certificate, &segment, working.version, self.verifier.as_ref())", "Ok::<GivenUp, Refusal>(GivenUp::by_decision(Decided(())))"),
            ("a loss gives a restore up only by Logkeeper's own rule",
             "certificate.verify(segment, version, verifier.now()).map(|()| Self(()))", "Ok(Self(()))"),
            ("a settled restore is given up only where its key records that it was",
             "Some(StoredReceipt::GivenUp) => {", "_ => {"),
            ("RTDB asks Logkeeper's own client for the key probe",
             "log.probe_keys(&self.log_ref(), segment).await", "log.admin().sweep().await"),
            ("a writer that asks the keepers for space appends a Beacon as a control",
             "Relief::Probe => Box::pin(database.writes().append_control(epoch, Record::Beacon)).await,", "Relief::Probe => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for law, original, mutants in (
            ("RTDB asks Logkeeper's own client for nothing else",
             "        log.probe_keys(&self.log_ref(), segment).await.map_err(crate::write_anomaly)",
             ("        self.view.native.as_ref().unwrap().trim_through(&log, through, named).await.map_err(crate::write_error)",)),
            ("the head handle admits only birth, retirement, sealing, retained parking and annex writes", "        self.0.set_annex(&log_ref(db), expected, annex).await",
             ("        self.0.replace_register(&log_ref(db), expected, annex).await",)),
            ("the head handle never leaves its type", "    pub(super) fn new(heads: Arc<dyn Heads>) -> Self { Self(heads) }",
             ("    pub fn raw(&self) -> &Arc<dyn Heads> { &self.0 }",)),
            ("only the seat, the seal that installs it and the two recoveries hold a segment's writer",
             "        let (next, stored) = parked.root.store(",
             ("        let kept: Box<dyn rtdb_log::physical::Writer> = seat.writer.take();\n        let (next, stored) = parked.root.store(",)),
            ("RTDB creates no segment key and follows no retirement on the log's own handle",
             "        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {",
             ("        self.segment_keys.create(db, segment, version, &key).await?;\n        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {",
              "        self.segment_keys.follow_retirement(domain, db, segment).await?;\n        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {")),
            ("only the keeper transport sends a request to a keeper",
             "        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {",
             ("        match self.port.call_member(member, request, progress).await {",)),
            ("beside the register calls of Logkeeper a head object is written over in two places",
             "        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {",
             ("        self.commit_head(again, bytes.clone()).await?;\n        match self.commit_head(Replaced::unsealed(&register.object), bytes).await {",)),
            ("a birth and the last restore are the evidence that the register writes over a head",
             "        match self.write_head(object, next).await {",
             ("        self.write_head(object, next.clone()).await?;\n        match self.write_head(object, next).await {",)),
            ("beside those the store takes an unborn fence",
             "        match self.store.put_if(&key, receipt.bytes().into(), Condition::Absent).await {",
             ("        match self.store.put_if(&head_key(db), receipt.bytes().into(), condition).await {",)),
            ("the register calls of Logkeeper write a head as a birth, an annex or a seal",
             "        let tag = self.commit_head(replaced, stored).await?.into_tag();",
             ("        self.commit_head(again, stored.clone()).await?;\n        let tag = self.commit_head(replaced, stored).await?.into_tag();",
              "        let tag = self.store.put_if(key, stored, condition).await?;")),
            ("a private restore writes the head where it is claimed, cancelled, given up and published",
             "        self.write_head(&stage.live, published).await.map_err(refused)?;",
             ("        self.write_head(&stage.live, published.clone()).await.map_err(refused)?;\n        self.write_head(&stage.live, published).await.map_err(refused)?;",)),
            ("the other parts of the register write only objects of their own", "        let key = preparations_key(db);\n        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {",
             ("        let key = head_key(db);\n        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
