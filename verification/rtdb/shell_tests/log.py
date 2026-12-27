"""Mutation controls for the log shells (spec/log.allium)."""

import json
from pathlib import Path
import tempfile

from gate import ROOT
from shell_gate import RULES, SourceTree, check_shell
from shell_tests.base import ShellCase


class LogShellTests(ShellCase):
    def test_a_held_tail_opens_the_exact_signed_span(self):
        for original, replacement in (
            ("retained_frame_batch(&segment, at, Some(self.end))", "retained_frame_batch(&segment, at, None)"),
            ("batch.witness().genesis == segment.genesis && seal.previous == chain", "true"),
            ("linked, seal.reseals(held)", "linked, true"),
        ):
            self.check_rejected_replacements(
                "standing", "every retained read takes the next physical position under the fixed terminal cut",
                original, (replacement,),
            )
        for original, replacement in (
            ("log.head().await.map_err(crate::log_error)? != *head", "false"),
            ("!head.value.matches_held_terminal(&log.db, held)", "false"),
        ):
            self.check_rejected_replacements(
                "standing", "the exact observed terminal head and its held seal precede the batch walk",
                original, (replacement,),
            )
        for original, replacement in (
            ("through.0, seal.last.0, batch.frames().len()", "through.0, self.end.0, batch.frames().len()"),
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
            ("a node's handle reaches only the two logs of that node", "self.require(db, Act::Birth)?;", ""),
            ("a node's handle reaches only the two logs of that node", "self.require(envelope.db(), act)?;", ""),
            ("a node's handle reaches only the two logs of that node",
             "reach::own_log(*db == self.served, *db == self.probe),", "db.cell == self.served.cell,"),
            ("a running node's log is only rolled", "reach::seal_act(matches!(envelope.next(), Next::Hot { .. }))", "Act::Roll"),
            ("no log is born before the row of its node",
             "return Err(WriteError::Definite(Refusal::Unreachable));\n            }", "}"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_held_sender_binds_the_original_descriptors_and_ceiling(self):
        law = "the held sender binds the checked group and ceiling before accepting the writer claim"
        for original, replacement in (
            ("let (at, records) = group.claim()", "let (at, records) = SealedGroup(&group[..1]).claim()"),
            ("self.send_on(held, at, records, kind, max_wall_us, verifier).await",
             "self.send_on(held, at, records, kind, None, verifier).await"),
            ("AppendExpectation::for_records(sent_segment.id, at, &records, max_wall_us)",
             "AppendExpectation::for_records(sent_segment.id, at, &records, None)"),
            ("writer.append_with_ceiling(at, records, max_wall_us, start)", "writer.append_with_ceiling(at, records, None, start)"),
            ("caller_expected.refine(&pending.expectation())", "caller_expected.refine(&caller_expected)"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_group_ranges_are_validated_before_the_first_send(self):
        law = "the sender checks all group spans and sizes before the first send"
        for original, replacement in (
            ("let mut groups = append_group_ranges(&records).map_err(AppendFailure::Definite)?.into_iter();",
             "let mut groups = append_group_ranges(&records[..1]).map_err(AppendFailure::Definite)?.into_iter();"),
            ("let group = records.group(range.clone());", "let group = records.group(0..records.len());"),
            ("let group = records.group(range.clone());\n            match seat.send_group(group, kind, max_wall_us).await",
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
            ("records, packets, logkeeper_contract::EMPTY_CHAIN, ceiling, payload_size,",
             "records, packets, logkeeper_contract::EMPTY_CHAIN, None, payload_size,"),
            ("packet.receipt.expectation(), packet.sent_digest", "packet.receipt.expectation(), [0; 32]"),
            ("prepared::digest(group, logkeeper_contract::EMPTY_CHAIN, &logkeeper_contract::chain_step)",
             "logkeeper_contract::EMPTY_CHAIN"),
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
            "seat-roll", "keeper client metrics publish coherent acknowledgement totals in process scope",
            "sample.groups, sample.overlapping_groups", ("sample.overlapping_groups, sample.groups",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the hosted node registers metrics on its own log capacity",
            "own_log.append_capacity().map(|capacity|", ("None.map(|capacity|",),
        )

    def test_the_retained_annex_encodes_the_version_ceiling(self):
        """R60 RV2, RV3, §8: the retained head annex version ceiling and namespace prefix."""
        shell = "version-ceiling"
        encodes = "an annex with no version ceiling encodes the v4 tag and body, and one with a ceiling the v5 tag and the ceiling ahead of the same body"
        decodes = "the decoder reads a v5 ceiling ahead of the v4 body and a v4 annex as carrying none"
        tags = "the v4, v5 and v6 tags are distinct versions of the annex"
        wraps = "a nonempty namespace set prefixes the unchanged v4 or v5 annex with v6 and a counted ordered set"
        unwraps = "the decoder consumes one canonical v6 namespace prefix before decoding the same v4 or v5 ceiling and body"
        stride = "the ceiling rises in strides of 2^32"
        for law, original, replacements in (
            (encodes, "None => bytes.extend_from_slice(TAG),", ("None => bytes.extend_from_slice(TAG_V5),",)),
            (encodes, "bytes.extend_from_slice(TAG_V5);", ("bytes.extend_from_slice(TAG);",)),
            (encodes, "bytes.extend_from_slice(&ceiling.0.to_be_bytes());",
             ("", "bytes.extend_from_slice(&ceiling.0.to_le_bytes());")),
            (decodes, "None => (None, bytes.strip_prefix(TAG)?),",
             ("None => (None, bytes),", "None => (Some(Version(0)), bytes.strip_prefix(TAG)?),")),
            (decodes, "let (ceiling, body) = v5.split_first_chunk::<8>()?;", ("let (body, ceiling) = v5.split_last_chunk::<8>()?;",)),
            (decodes, "u64::from_be_bytes(*ceiling)", ("u64::from_le_bytes(*ceiling)",)),
            (tags, 'const TAG: &[u8] = b"rtdb/head-annex/v4\\0";', ('const TAG: &[u8] = b"rtdb/head-annex/v5\\0";',)),
            (tags, 'const TAG_V5: &[u8] = b"rtdb/head-annex/v5\\0";', ('const TAG_V5: &[u8] = b"rtdb/head-annex/v4\\0";',)),
            (tags, 'const TAG_V6: &[u8] = b"rtdb/head-annex/v6\\0";', ('const TAG_V6: &[u8] = b"rtdb/head-annex/v5\\0";',)),
            (wraps, "if !self.lineage_stamps.is_empty() {", ("if true {", "if false {")),
            (wraps, "bytes.extend_from_slice(TAG_V6);", ("",)),
            (wraps, "bytes.extend_from_slice(TAG_V6);\n            bytes.extend_from_slice(&count.to_be_bytes());",
             ("bytes.extend_from_slice(TAG_V6);\n            bytes.extend_from_slice(&count.to_le_bytes());",)),
            (wraps, "for namespace in &self.lineage_stamps {\n                bytes.extend_from_slice(namespace);",
             ("for namespace in self.lineage_stamps.iter().rev() {\n                bytes.extend_from_slice(namespace);",)),
            (wraps, "bytes.extend_from_slice(namespace);", ("",)),
            (unwraps, "bytes.strip_prefix(TAG_V6)", ("bytes.strip_prefix(TAG_V5)",)),
            (unwraps, "step::namespace_bytes(u16::from_be_bytes(*count), remaining.len())?",
             ("step::namespace_bytes(u16::from_le_bytes(*count), remaining.len())?", "0", "remaining.len()")),
            (unwraps, "remaining.split_at_checked(length)?", ("remaining.split_at_checked(32)?",)),
            (unwraps, "lineage_stamps.last().is_some_and(|last| !step::namespace_before(last, &namespace))",
             ("lineage_stamps.last().is_some_and(|last| *last > namespace)", "false")),
            (unwraps, "            remaining\n        } else {\n            bytes\n        };\n        let (version_ceiling, body)",
             ("            namespaces\n        } else {\n            bytes\n        };\n        let (version_ceiling, body)",)),
            (unwraps, "            lineage_stamps,",
             ("            lineage_stamps: BTreeSet::new(),",)),
            (stride, "Version(stride::over(through.0))", ("through",)),
            ("raises and successors both use the observed End tag",
             "stride::permits(access, matches!(head.value, Head::End { .. }))", ("stride::permits(access, false)",)),
            ("a raise refuses an End head, whose ceiling is final",
             "if !permits_ceiling_access(&head, stride::Access::Raise) {\n                return Err(Refusal::Ended { current: Box::new(head) }.into());\n            }\n", ("",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "stride::plan(annex.version_ceiling.map(|held| held.0), ceiling.0)", ("stride::plan(None, ceiling.0)",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "stride::Change::Keep(held) => return Ok(Version(held)),", ("stride::Change::Keep(_) => return Ok(ceiling),",)),
            ("a raise is monotone: a ceiling in force at or above the one asked is answered and nothing is written",
             "annex.version_ceiling = Some(Version(next)),", ("annex.version_ceiling = None,",)),
            ("a committed raise answers only a ceiling at or above the one asked",
             "return reaches(version_ceiling(&committed)?, ceiling).ok_or_else(|| Refusal::Corrupted.into());",
             ("return Ok(ceiling);",)),
            ("a successor reads only an ended head's ceiling",
             "if !permits_ceiling_access(head, stride::Access::Successor) {\n        return Err(Refusal::InvalidBasis);\n    }\n", ("",)),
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

    def test_both_annexes_use_the_collection_section(self):
        for law, original, changed in (
            ("the bounded deadline pair precedes collection in slots and fired order",
             "let (slots, fired) = read_deadlines(&mut input, flags)?;", "let (fired, slots) = read_deadlines(&mut input, flags)?;"),
            ("the bounded deadline pair precedes collection in slots and fired order",
             "flags |= write_deadlines(&mut out, annex.row_deadlines.slots, annex.row_deadlines.fired);",
             "flags = write_deadlines(&mut out, annex.row_deadlines.slots, annex.row_deadlines.fired);"),
            ("the bounded layout carries both collection positions and the deadline through the shared section",
             "collection::read(input, position, flags)?", "collection::read(input, u64::MAX, flags)?"),
            ("the bounded layout carries both collection positions and the deadline through the shared section",
             "flags |= collection::append", "flags = collection::append"),
            ("the inline layout opens the collection section at the committed floor",
             "step::collection_prefix(rest.len())?", "rest.len()"),
            ("the inline layout opens the collection section at the committed floor",
             "digest => Some(digest.try_into().ok()?)", "digest => None"),
            ("the inline layout opens the collection section at the committed floor",
             "collection::inline(rest, position)?", "collection::inline(rest, u64::MAX)?"),
            ("the inline layout opens the collection section at the committed floor",
             "collection::append(&mut bytes, self.collected_before, self.collection_candidate)",
             "collection::append(&mut bytes, self.collected_before, None)"),
        ):
            self.check_rejected_replacements("head-annex-budget", law, original, (changed,))

    def test_bounded_head_rejects_a_substituted_neutral_digest(self):
        read = "the bounded reader checks the complete word and takes precisely the named neutral digest"
        write = "the bounded writer emits the digest that supplies its pending bit"
        for law, original, changed in (
            ("the bounded body starts immediately after the v10 tag", "bytes.strip_prefix(TAG)", "Some(bytes)"),
            (read, "control::read_control_flags(flags)?", "control::read_control_flags(flags & 0x0fff)?"),
            (read, "digest: take(&mut input)?, pending_append", "digest: take(&mut input)?, pending_append: false"),
            (read, "control::complete(input.len(),", "control::complete(0,"),
            (write, "annex.neutral_digest.map(|neutral| neutral.pending_append)", "None"),
            (write, "out.extend_from_slice(&neutral.digest);", "out.extend_from_slice(&control.digest);"),
            (write, "&flags.to_be_bytes()", "&flags.to_le_bytes()"),
        ):
            self.check_rejected_replacements("head-annex-budget", law, original, (changed,))

    def test_bounded_head_annex_rejects_an_oversized_prefix(self):
        self.check_rejected_replacements(
            "head-annex-budget",
            "the bounded annex prefix is at most 19 bytes and the total budget stays at 238",
            'b"rtdb/head-annex/v10"',
            ('b"rtdb/head-annex/v10\\0"', 'b"rtdb/head-annex/v100"'),
        )

    def test_home_restore_records_and_chains_its_marker(self):
        shell = "restore-chain"
        home = "home's restore records its mark, evicts past MAX_RESTORES with the kept name, and names the kept fork"
        push = "let next = Restore { position, cap, marker_commit, at, through, root, kept: kept.as_ref().map(|kept| kept.child), scope_change, previous_marker };"
        for law, original, replacement in (
            (home, "self.kept_names.remove(&unpinned);", ""),
            (home, push, "let _ = kept;"),
            (home, "if !restore.link().follows(self.restore_links().next(), restore.previous_marker)", "if false"),
            ("an evicted restore keeps its link and names its predecessor", "previous_marker: whole.previous_marker", "previous_marker: None"),
            (home, "        self.kept_names.insert(child, name);", ""),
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
             "        if seat.names_owned(observed).is_none() { return Err(rtdb_log::no_writer()); }\n        let folded",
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
             "let db = restore.sealed.genesis.db.clone();\n    let at = address::publication_slot(database.as_u128(), db.db.0,",
             "let db = restore.sealed.genesis.db.clone();\n    let at = address::publication_slot(db.db.0, db.db.0,"),
            ("a slot is claimed only under the signed database before either write",
             "let db = &restore.sealed.genesis.db;\n    let at = address::publication_slot(database.as_u128(), db.db.0,",
             "let db = &restore.sealed.genesis.db;\n    let at = address::publication_slot(database.as_u128(), database.as_u128(),"),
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
             "self.verify(db, facts)?;", "self.verify(&self.sealed.genesis.db, facts)?;"),
            ("the scoped marker encoder binds the selected database and the decoder checks the issuer",
             "restore.verify(&restore.sealed.genesis.db, facts)?;", ""),
            ("a refusal says that no restore was missed only after it read the history",
             "mark.cap_time_micros().map(Timestamp)",
             "(mark.position != 0).then_some(mark.cap)"),
            ("a refusal says that no restore was missed only after it read the history",
             "FeedHistory::from_head(head).coverage(floor).map_or(Self::Never, |mark| Self::Last(mark.into()))",
             "Self::Never"),
            ("owner counter pages and expired cursors share the captured cap instant",
             "last_restore: last_restore.map(crate::protocol::pages::restore_marker),", "last_restore: None,"),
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
             "match log.reseal(writer, None).await {", "match writer.append(from, Vec::new()).await {"),
        ):
            self.check_rejected_replacements("control-writer", law, original, (replacement,))

    def test_a_shard_seat_feeds_the_nodes_capacity_estimator(self):
        seat = "a seat counts an acknowledged append for the database it is attributed to, else the one its segment names (SHARD-v2 R46)"
        for original, replacement in (
            ("self.attributed_to.map_or(stand.segment.genesis.db.db.0, |logical| logical.as_u128())", "stand.segment.genesis.db.db.0"),
            ("let database = self.demand_database(&stand);", "let database = stand.segment.genesis.db.db.0;"),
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
        self.check_rejected_replacements("terminal-disposal", law, "            match landed.commit(self.storage.units(), *ring, generation, &swap.edits, &swap.dependencies)", (
            "            match landed.commit(self.storage.units(), *ring, generation.saturating_add(1), &swap.edits, &swap.dependencies)",
        ))

    def test_an_erase_attempt_revives_no_end_and_counts_on_no_claim_that_is_not_written(self):
        law = "a rewrite counts on a later end only after every claim has it and the former end was still ahead"
        for original, changed in (
            ("attempt.uploads.renew(lease_until).await?;", "let _ = attempt.uploads.renew(lease_until).await;"),
            ("let former_ahead = rtdb_value::lapse::before(attempt.held.until().as_timestamp(), claimed.witnessed_upper());", "let former_ahead = true;"),
            ("if !attempt.held.move_to(send_deadline, former_ahead) { return Ok(false); }", "attempt.held.move_to(send_deadline, former_ahead);"),
        ):
            self.check_rejected_replacements("terminal-disposal", law, original, (changed,))

    def test_loss_witness_refuses_every_head_but_a_checked_loss_as_a_caller_error(self):
        law = "the loss witness requires a checked loss naming a successor"
        refusal = "_ => Err(Anomaly::from_code(crate::errors::MULTI_NOT_LOST,"
        self.check_rejected_replacements("lost-roots", law, refusal, (
            "_ => Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE,",
            "_ => Err(Anomaly::from_code(crate::errors::NOT_LOST,",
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
            ("the last segment of a lost log goes only once its loss is settled",
             "\n            && !super::owed_erase::holds_wait(self.storage.store().as_ref(), lost.db()).await?", ""),
            ("a loss whose start nobody can read is told by each pass",
             "if lost.is_none_or(|lost| lost.durable().is_some()) { return read; }", "return read;"),
            ("a loss whose start nobody can read is told by each pass",
             "            Err(error) => Some(error.code.name.to_string()),\n        };", "            Err(_) => return read,\n        };"),
            ("the last segment of a lost log goes only once its loss is settled",
             "            LostLog::Held if kept => {\n                records.retire_below_lost(log, &released, lost).await?;\n                Ok(false)\n            }\n", ""),
            ("the last segment of a lost log goes only once its loss is settled",
             "self.time.wall_time(self.storage.options().wall.now().as_micros()).await?.0;", "self.storage.options().wall.now().as_micros();"),
            ("the last segment of a lost log goes only once its loss is settled",
             "if !records.loss_leaves_objects(&holds).await? && log.lost", "if log.lost"),
            ("the last segment of a lost log goes only once its loss is settled",
             "            && !self.leaves_root_past(lost.db(), holds.end_at).await?\n", ""),
            ("a root past the start of the successor holds every deletion of a lost database until its loss is settled",
             "        if self.holds_leftover_root(db).await? {\n            return Ok(Collected { deleted: 0, pending: 1, revisit: None });\n        }\n", ""),
            ("a root past the start of the successor holds every deletion of a lost database until its loss is settled",
             "        if self.holds_leftover_root(db_id).await? {", "        if false {"),
            ("a root left past the start of the successor is found by its name, stored or claimed",
             "        keys.extend(durable_roots::root_keys(store, db).await?);\n        let roots", "        let roots"),
            ("the disposal of a lost database sweeps nothing before its loss is settled",
             "collection.loss_waits(&ended).await? || ", ""),
            ("the disposal of a lost database sweeps nothing before its loss is settled",
             "            collection.close_claims(db_id, ended.ending(), true).await?;\n", ""),
            ("the disposal of a lost database sweeps nothing before its loss is settled",
             "            // A writer can have got its claim since the question above and before the mark.\n"
             "            if self.leaves_lost_remains(db_id).await? { return Ok((collected, remaining)); }\n", ""),
            ("what is left before the last sweep counts every file, payload key and root",
             "records.loss_leaves_objects(&holds).await? || self.holds_leftover_root(db)", "self.holds_leftover_root(db)"),
            ("a sweep deletes nothing while a claim shows what only an undecided loss can name",
             "remains.keeps(claims).then_some(key)", "claims.is_empty().then_some(key)"),
            ("a root past the start of the successor holds every deletion of a lost database until its loss is settled",
             "                self.tell_late_remains(db).await?;\n", ""),
            ("the recorded loss takes the exact statement and time authorized by the verdict",
             "if standing == decision => Standing::Repeated", "if true => Standing::Repeated"),
            ("the recorded loss takes the exact statement and time authorized by the verdict",
             "Verdict::Record((decision, since_micros)) => Ok(Self { state: LossHoldState::Decided { decision, since_micros },",
             "Verdict::Record(_) => Ok(Self { state: LossHoldState::Decided { decision, since_micros: 0 },"),
            ("an empty sweep proposes its own time against the exact prior loss",
             "after_empty(self.recorded().stage, *self", "after_empty(Stage::Waiting, *self"),
            ("custody decisions compare end versions and stored loss records compare durable positions",
             "named.successor.as_u128(), named.end_version.0", "named.successor.as_u128(), self.end_at"),
            ("custody decisions compare end versions and stored loss records compare durable positions",
             "lost.successor().as_u128(), end_at(lost)?", "lost.successor().as_u128(), self.loss.end_version.0"),
            ("custody decisions compare end versions and stored loss records compare durable positions",
             "lost.sealed_at_end(), self.above_end == AboveEnd::NothingAcknowledged", "true, true"),
            ("custody decisions compare end versions and stored loss records compare durable positions",
             "self.loss.end_version.0, requested.map(|version| version.0)", "self.end_at, requested.map(|version| version.0)"),
            ("custody of the lost birth admits only the evidence of this exact decision",
             "LossHoldDecision::Standalone => Evidence::TargetOnly", "LossHoldDecision::Standalone => Evidence::Release"),
            ("custody of the lost birth admits only the evidence of this exact decision",
             "custody.admits(Operation::Loss, evidence)", "true"),
            ("a repeated opening checks its own version before returning any stored decision",
             "self.matching_loss(lost, Some(loss.end_version))", "self.matching_loss(lost, None)"),
            ("a repeated opening checks its own version before returning any stored decision",
             "!held.is_of(lost, requested)?", "false"),
            ("the first opening records the fenced end and never overwrites a concurrent decision",
             "above_end: if lost.sealed_at_end()", "above_end: if true"),
            ("the first opening records the fenced end and never overwrites a concurrent decision",
             "CreateOutcome::Occupied => Err(busy()),", "CreateOutcome::Occupied => Ok(opened),"),
            ("a reading of the successor is judged version against version, and a kept record by its position",
             "LossHoldState::NothingLeft { .. } | LossHoldState::SealedEmpty => Stage::NothingLeft,", "LossHoldState::NothingLeft { .. } | LossHoldState::SealedEmpty => Stage::Decided,"),
            ("a final retirement keeps what only an undecided loss can name",
             "walked, &BTreeSet::new(), remains)?;", "walked, &BTreeSet::new(), LossRemains::Free)?;"),
            ("a final retirement keeps what only an undecided loss can name",
             "        recorded.retain(|key| !claims.get(key).is_some_and(|claims| remains.keeps(claims)));\n", ""),
            ("only an access bit of its own over exactly the lost database, held in its audience, asks or decides about a loss",
             "admit(verb, ", "admit(Verb::Drop, "),
            ("only an access bit of its own over exactly the lost database, held in its audience, asks or decides about a loss",
             "        if self.capability.is_none() { return Err(Reason::Forbidden(Empty {})); }\n", ""),
            ("only an access bit of its own over exactly the lost database, held in its audience, asks or decides about a loss",
             "lost, binding.as_ref(), Wants::Order)", "lost, binding.as_ref(), Wants::Source)"),
            ("a segment that holds commits above the start of the successor waits for the decision about holds",
             ".filter(|segment| segment.end().0 <= end)", ""),
            ("the end of a loss is where its successor starts, and a loss that does not say it is refused",
             "lost.durable().ok_or_else(malformed_retirement) }", "Ok(lost.end()) }"),
            ("a decision names the version of the end on the line of the lost log",
             "let end_version = line.version(logkeeper_contract::Lsn(end_at(lost)?))?;", "let end_version = Version(end_at(lost)?);"),
            ("a reading of the successor is judged version against version, and a kept record by its position",
             "version.0, self.loss.end_version.0,", "version.0, self.end_at,"),
            ("a reading of the successor is judged version against version, and a kept record by its position",
             "end: self.end_at, end_version: self.loss.end_version.0", "end: self.loss.end_version.0, end_version: self.loss.end_version.0"),
            ("a reading of the successor is judged version against version, and a kept record by its position",
             "end: self.end_at, end_version: self.loss.end_version.0", "end: self.end_at, end_version: self.end_at"),
            ("every kind of claim reaches the rule about what an undecided loss keeps",
             "loss_step::writer_claim(\n            projected.0, Passthrough::roots(claim.db).ok().map(|roots| ObjectKey::below(claim.object.as_str(), roots.as_str())),\n        )",
             "Claimed::Patch"),
            ("every kind of claim reaches the rule about what an undecided loss keeps",
             "ObjectKey::below(claim.object.as_str(), roots.as_str())", "claim.object.is_under(&roots)"),
            ("every kind of claim reaches the rule about what an undecided loss keeps",
             "projected.0, Passthrough::roots(claim.db)", "1, Passthrough::roots(claim.db)"),
            ("every kind of claim reaches the rule about what an undecided loss keeps",
             "Claimant::Rewrite(_) => Claimed::Rewrite,", "Claimant::Rewrite(_) => Claimed::Patch,"),
            ("the record of a loss states the version of its start as the birth root of the successor states it",
             "ColdRoot::decode(birth_root)?.version_line()?.version(durable.through())?", "Version(durable.through().0)"),
            ("a loss leaves nothing only once no keeper of either segment that it gave up holds any of it",
             "[Some(last), replaced]", "[Some(last)]"),
            ("a loss read compares the requested cell to the desk before loading holds",
             "!loss_step::same_cell(&asked.cell, desk.cell().as_str())", "false"),
            ("a loss order compares the named cell to the desk before deciding",
             "!loss_step::same_cell(&order.cell, desk.cell().as_str())", "!loss_step::same_cell(&order.cell, &order.cell)"),
            ("both calls about a loss take their right first",
             "        self.reads().admit_loss_holds(Verb::DecideLossHolds, Db(order.loss.database)).await.map_err(WriteRefused::settled)?;\n", ""),
            ("both calls about a loss take their right first",
             "Verb::DecideLossHolds, Db(order.loss.database)", "Verb::ReadLossHolds, Db(order.loss.database)"),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))
        self.check_rejected_replacements("reclaim-wiring", "orphan collection deletes only on the kernel Delete",
            "if remains.keeps(claims_of_key) {", ("if false {",))
        for shell, law in (
            ("reclaim-wiring", "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner"),
            ("shared-reach", "an exact object the same record adds stays out of collection"),
        ):
            self.check_rejected_replacements(shell, law, "settlement.is_some() || remains.keeps(claims) || ", ("settlement.is_some() || ",))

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
            ("if !self.fork_uploads_in_flight(database).await? {\n"
             "            self.delete_root_register_with_leases(database).await?;"), (("if !self.fork_uploads_in_flight(database).await? {\n"
                                                                "            "),),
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
            "Claimant::WriterEpoch { epoch, expires, .. } => ClaimantKind::WriterEpoch {",
            ("Claimant::WriterEpoch { .. } => ClaimantKind::WriterEpoch { epoch: 0,",),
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
            (tenure, "Head::Hot { .. } => seen.writer_epoch.0,", "Head::Hot { .. } => seen.head.version.0,"),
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
             "let pending_keys = CollectionRecords::new(self.storage.store().as_ref()).reconcile_segment_drops(log).await?;",
             ""),
            ("a fresh lost head waits on the release marker",
             "if pending_keys != 0 && records.released_loss(lost).await?.is_none() {", "if false && records.released_loss(lost).await?.is_none() {"),
            ("a fresh lost head waits on the release marker",
             "} else if lost {\n            return Ok(Collected::default());\n        }",
             "}"),
            ("a fresh lost head waits on the release marker",
             "return match self.release_lost(lost).await {",
             "return match Ok(Collected::default()) {"),
            ("a fresh lost head waits on the release marker",
             "if matches!(head.value, Head::Hot { .. } | Head::Cold(_)) {\n            match self.ship_recovery_checkpoint(log).await {",
             "{\n            match self.ship_recovery_checkpoint(log).await {"),
            ("a fresh lost head waits on the release marker",
             "                    self.let_late_erases_go(log, head, &error).await?;\n                    return Err(error);",
             "                    self.let_late_erases_go(log, head, &error).await?;"),
            ("a fresh lost head waits on the release marker",
             "Err(error) if error.code == crate::errors::RECOVERY_POINT_INCOMPLETE => {",
             "Err(error) => {"),
            ("a fresh lost head waits on the release marker",
             ")) => Ok(Collected { deleted: 0, pending: 1, revisit: None }),\n                Err(error) => Err(error.into_anomaly(log.database())),",
             ")) => self.collect_after_head(log.database(), false, Some(head), Some(log)).await,\n"
             "                Err(error) => Err(error.into_anomaly(log.database())),"),
            ("a database without a head is not told as kept",
             "LossRead::NoHead => Err(crate::no_head()),", "LossRead::NoHead => Ok(None),"),
            ("a database without a head is not told as kept",
             "Err(Refusal::NotFound) => return Ok(LossRead::NoHead),", "Err(Refusal::NotFound) => return Ok(LossRead::NotLost),"),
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
            "Err(Refusal::NotFound) => return Ok(LossRead::NoHead),",
            ("Err(Refusal::NotFound) => return Ok(false),", "Err(Refusal::NotFound | Refusal::Lapsed) => true,"),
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
            ("FaultKind::KeyLost | FaultKind::PlainCommitment) => Self::Lost,", ("FaultKind::KeyLost | FaultKind::PlainCommitment | FaultKind::Regressed) => Self::Lost,",)),
            ("_ => Self::NotKnown,", ("_ => Self::Lost,", "_ => Self::Absent,", "Kind::Fault(_) => Self::Lost,\n            _ => Self::NotKnown,")),
            ("Kind::NotFound(NotFoundKind::MissingObject) => Self::Absent,", ("Kind::NotFound(_) => Self::Absent,",)),
        ):
            self.check_rejected_replacements(
                "error-as-answer", "a failed read says nothing of the thing unless the error is listed", original, mutants)

        for law, original, mutants in (
            ("a 404 is an absence only under a code that names the thing", "        (Some(400 | 404), Some(code)) => absent_codes.contains(&code),",
             ("        (Some(404), None | Some(\"NotFound\")) => true,\n        (Some(400 | 404), Some(code)) => absent_codes.contains(&code),",)),
            ("a HEAD that finds nothing asks whether the bucket is there", "acts::get_bucket_versioning(&client).bucket(&bucket).send().await.map_err(|error| Error::Remote {",
             ("let _ = acts::get_bucket_versioning(&client).bucket(&bucket).send().await.map_err(|error| Error::Remote {",)),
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
        local = "logkeeper_contract::Replication::LocalSingleKeeper"
        for shell, law, original, mutants in (
            ("inherited-restore", "the scoped birth decoder accepts the verified singleton for the same database across pools",
             "let birth = SealedBirth::decode_with_replication(bytes, replication)",
             ("let birth = SealedBirth::decode(bytes)", f"let birth = SealedBirth::decode_with_replication(bytes, {local})")),
            ("inherited-restore", "the carried fork birth decodes and verifies the original signed opening",
             "            replication,\n        };\n        let birth = Self { witness, frame };",
             (f"            replication: {local},\n        }};\n        let birth = Self {{ witness, frame }};",)),
            ("fork-filter-opening", "the retained birth verifies the singleton signed frame before matching ciphertext",
             "seal, &self.path, self.replication)",
             ("seal, &self.path, logkeeper_contract::Replication::Standard)",
              f"seal, &self.path, {local})")),
            ("row-deadline-head", "settling a row append verifies the end and whole authenticated group before selecting new roots",
             "!segment.genesis.well_formed_with_replication(replication)", (f"!segment.genesis.well_formed_with_replication({local})",)),
            ("restorable-floor", "the terminal entry checks its ending and the identity of each local predecessor",
             "!current.genesis.well_formed_with_replication(self.verifier.now().replication())",
             (f"!current.genesis.well_formed_with_replication({local})",)),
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
              "let frame = match commitment::verify_stored_frame(segment, at, record, batch, logkeeper_contract::Replication::LocalSingleKeeper) {")),
            ("only the installed interpreter can quarantine malformed opaque contents",
             "Some(Err(error)) if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED => Place::Uninstalled,",
             ("Some(Err(error)) if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED => Place::Malformed,",)),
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
             "Err(ScanError::Read(SegmentLogError::Extension { at, kind })) => {\n"
             "                        if verify.is_some() {",
             ("Err(ScanError::Read(SegmentLogError::Extension { at, kind })) => {\n"
              "                        if false {",)),
            ("base replay carries the authenticated prefix and exact stop position to its caller",
             "return Err(ReplayError::extension(state, at, end, kind, None));",
             ("return Ok(state);",)),
            ("a private cold rewind verifies and archives the exact source and its singleton marker",
             "log.restored_end(&segment, parked.through, placed.at, keeper_chain).await",
             ("log.restored_end(&segment, claimed, placed.at, keeper_chain).await",)),
            ("the head register preserves typed restore-evidence refusals",
             "if &reopened != next { return Err(crate::log_error(Refusal::Corrupted)); }",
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
            ("reader.writer_for_root(log, head, destroyed, &root, history).await", "Ok(HistoryWriter::NotNeeded)"),
            ("header.base.0, checkpoint.through.0,", "header.base.0, header.base.0,"),
            ("let settled = retirements.iter().all(", "let settled = retirements.iter().any("),
            ("if prune_journal(JournalCheck::Leases { pending })", "if false"),
            ("let cursor = records.key_sweep_cursor(db).await?.is_some();", "let cursor = false;"),
            ("candidate.0, already_collected.0, settled.0, bound.0", "candidate.0, already_collected.0, settled.0, candidate.0"),
            ("Version(required), Version(history.collected_before), settled_lsn, archive_bound,",
             "Version(required), Version(history.collected_before), settled_lsn, settled_lsn,"),
            ("root.root_publish.writer_history_floor, position, Some(root.root_publish.reader_lease_floor.0), time.0,",
             "root.root_publish.writer_history_floor, position, None, time.0,"),
            ("segment_collection_frontier(now, &retirements)",
             "logkeeper_contract::Lsn(history.collected_before)"),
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
             "before: floor.min(Lsn(rtdb_value::counter::next_or_last(passed.0)))", "before: floor"),
            ("a pack below the floor stays until every retry in it has expired",
             "whole_prefix(&manifest.packs, passed, manifest.seek(floor))", "manifest.seek(floor)"),
            ("a pack below the floor stays until every retry in it has expired",
             "if owed.contains(&segment) {", "if false {"),
            ("a segment that left the installed record is looked up in the journal after it",
             "chain(named), &journal)", "chain(named), &[])"),
            ("a pass keeps the packs of every segment of its own log that still owes a drop",
             "self.collect_retired(db, head, log, replication, &owed).await", "self.collect_retired(db, head, log, replication, &BTreeSet::new()).await"),
            ("a history is accounted for only through whole packs",
             "whole_through(&manifest.packs, manifest.retired_through, through)", "true"),
            ("the forget_deleted cursor preserves the manifest observation",
             "if !deleted.contains(&self.key(pack.range)?) { break; }", "if !deleted.contains(&self.key(pack.range)?) { continue; }"),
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
             "archive.signed_floor(rtdb_value::coord::Version(floor.position), head.value.recorded(), facts).await?",
             "archive.cut(Lsn(floor.position)).await?"),
            ("an archive upload at the floor is retained by its physical end",
             "range.last < floor", "range.last <= floor"),
            ("a floor's physical boundary has a distinct persisted annex tag",
             "bytes.extend_from_slice(TAG_V7);\n            bytes.extend_from_slice(&at.0.to_be_bytes());",
             ""),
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
            ("log freshness checks physical committed and masking positions",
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
             "step::birth_end(cut.position, cut.time_micros, point.basis.position(), point.system_time.0)",
             ("step::inherited_end(cut.position, cut.time_micros, point.basis.position(), point.system_time.0)",
              "step::birth_end(cut.position, Some(point.system_time.0), point.basis.position(), point.system_time.0)")),
            ("an inherited page never ends above the birth cut",
             "if !step::real_position(cut.position)", ("if false",)),
            ("an inherited page never ends above the birth cut",
             "step::inherited_end(cut.position, cut.time_micros, point.basis.position(), point.system_time.0)",
             ("step::inherited_end(cut.position, cut.time_micros, u64::MAX, point.system_time.0)",
              "step::inherited_end(cut.position, Some(point.system_time.0), point.basis.position(), point.system_time.0)")),
            ("a page with evidence never crosses the cut its database was born at",
             "cap = cap.into_iter().chain(inherited).min();", ("cap = cap.into_iter().min();",)),
            ("an ordinary read check refuses the evidence of a birth",
             "        _ => Err(invalid()),\n    }\n}\n\n/// The signed birth", ("        _ => Ok(None),\n    }\n}\n\n/// The signed birth",)),
            ("a stated version is compared with the version its frame states, never with a log position",
             "seal_evidence::exact_version_frame(&cut.database_id, rtdb_value::coord::Version(at), evidence, frame, facts)",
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
        atomic = "a prepared trim and physical floor share one hot head comparison"
        projected = "the policy checkpoint certifies the projected lane and reader lease"
        policy = "the policy floor checks the current writer and holds before the physical CAS"
        for law, original, replacement in (
            (atomic, "reserved, at.0, staged_here", "reserved, floor.position, staged_here"),
            (atomic, "(annex.floor, annex.floor_lsn), (floor, at),", "(annex.floor, None), (floor, at),"),
            (atomic, "(floor, at), annex.row_deadlines.slots,", "(floor, Lsn(floor.position)), annex.row_deadlines.slots,"),
            (atomic, "annex.row_deadlines.slots, trim.map(|trim| trim.to),", "annex.row_deadlines.slots, None,"),
            (atomic, "raise::trim_ready(version.0, trim.over.0,", "raise::trim_ready(version.0, version.0,"),
            (atomic, "trim.over.0, annex.has_pending_row_deadline_append()", "trim.over.0, false"),
            (atomic, "if !raise::reached(RestorableFloor::from_head(&committed)?.position, floor.position)", "if false"),
            (projected, "self.pin.map(|pin| pin.0)", "None"),
            (projected, "head.meta.oldest_pin().map(|pin| pin.0)", "None"),
            (policy, "same_holds: prepared.snapshot.still_applies(self.database),", "same_holds: true,"),
            (policy, "same_pin: self.database.pinned_floor_time() == prepared.pin,", "same_pin: true,"),
            (policy, "if !stays_in_force(now) { return Ok(false); }", ""),
            (policy, "RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)? == prepared.in_force,", "true,"),
            (policy, "== prepared.slots,", "!= prepared.slots,"),
            (policy, "observed, prepared.floor, at, prepared.trim.as_ref()", "observed, prepared.floor, Lsn(prepared.floor.position), None"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_floor_retry_checks_the_original_writer_and_seal_and_reads_back_the_committed_floor(self):
        retry = "a raise retries only under the same authority or direct park"
        committed = "a failed or unfinished raise cannot supply a new cut"
        for law, original, replacement in (
            (retry, "checked_epoch: epoch.0,", "checked_epoch: observed.writer_epoch.0,"),
            (retry, "annex_only: head.differs_only_by_annex(&original)", "annex_only: true"),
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
             "&& present_recovery_basis(head, newest)?", "&& true"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "pin_floor.map(|pin| pin.0), scoped_hold_floor.map(|held| held.0),", "None, None,"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "root_serves_pruned_floor(newest, &catalog, required, raised.time)",
             "root_serves_pruned_floor(newest, &catalog, 0, raised.time)"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             ".signed_floor(Version(required), newest.through, facts).await?.is_some()", ".signed_floor(Version(required), newest.through, facts).await?.is_none()"),
            ("root retirement receives the confirmed head", "self.witnessed_lower(db).await, head,",
             "self.witnessed_lower(db).await, &unconfirmed_head,"),
            ("archive retirement uses only the confirmed annex",
             "let archive_floor = archive_floor_bound(&archive, head, self.storage.frame_facts()).await?.unwrap_or(Lsn(0));",
             "let archive_floor = head.map_or(Lsn(0), |head| head.value.recorded());"),
            ("the writer passes the same log and head into reclamation", "self.reclaim.collect(&self.parked_floor(), log, head).await",
             "self.reclaim.collect(&self.parked_floor(), log, &log. head().await.map_err(rtdb_log::log_error)?).await"),
            ("the cell collection bridge forwards the same log and head", "self.reach.collect(&self.erasure_for(floor), log, head).await",
             "self.reach.collect(&self.erasure_for(floor), log, &log.head().await.map_err(rtdb_log::log_error)?).await"),
            ("the collection seam forwards the same log and head",
             "Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, head)",
             "Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, &log.head().await.map_err(rtdb_log::log_error)?)"),
            ("collection gets its database from the log whose head it used",
             "        log.check_head(&head.value).map_err(rtdb_log::log_error)?;\n        let pending_keys = CollectionRecords::new(self.storage.store().as_ref()).reconcile_segment_drops(log).await?;",
             "        \n        let pending_keys = CollectionRecords::new(self.storage.store().as_ref()).reconcile_segment_drops(log).await?;"),
            ("collection gets its database from the log whose head it used",
             "LostEnd::checked(log.database(), &head.value)",
             "LostEnd::checked(Uuid::nil(), &head.value)"),
            ("collection gets its database from the log whose head it used",
             "self.collect_after_head(log.database(), lost, Some(head), Some(log)).await",
             "self.collect_after_head(Uuid::nil(), lost, Some(head), Some(log)).await"),
            ("a retry reads the original receipt position",
             "        if !opens_frame(receipt) { return Ok(None); }\n        let lookup",
             "        let lookup"),
            ("a retry reads the original receipt position", "self.cut_lsn(receipt.basis.version())?",
             "self.cut_lsn(receipt.basis.position() + 1)?"),
            ("the readback takes the head and annex from the requested database key",
             "let reads_base = view.base_of().is_some() && restore::marked(bytes);",
             "let reads_base = false;"),
            ("a private restore exposes the original basis or a working head for its own turn",
             "restore::select(bytes, view.base_of().is_some())",
             "restore::select(bytes, true)"),
            ("a private restore exposes the original basis or a working head for its own turn",
             "turn.is_none_or(|t| t.db == head.db)", "true"),
            ("a private restore exposes the original basis or a working head for its own turn",
             "private.as_ref(), turn.map(|t| t.input.as_ref())", "None, None"),
            ("the readback takes the head and annex from the requested database key",
             "        let register = Some(ObservedRegister { raw: bytes.slice_ref(raw), reads_base, object });",
             "        let register = Some(ObservedRegister { raw: bytes.clone(), reads_base, object });"),
            ("the private restore can expose only a strictly later version of the same open database",
             "matches!(&head.head, Head::End { .. }), next.db == head.db,",
             "false, true,"),
            ("the public observation compares all fields against the full matched register",
             "if restore::marked(register.object.bytes()) {",
             "if false {"),
            ("the public observation compares all fields against the full matched register",
             "cut == self.cut,",
             "true,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "actual, expected, matches!(&record.head, Head::Cold(_)),",
             "expected, expected, true,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "ControlKind::Resume => ControlBasis::Resuming,",
             "ControlKind::Resume => ControlBasis::Unfenced,"),
            ("a control write uses the selected basis and retains the matched tag and evidence",
             "self.commit_head(Replaced::unsealed(&register.object), bytes, &KeepersOnRecord::nothing()).await",
             "self.commit_head(Replaced::nothing(register.object.key()), bytes, &KeepersOnRecord::nothing()).await"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "if !control::admitted(proposed.control_digest.map(|d| d.kind), false, false, false) {",
             "if false {"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "let annex = encode_with_birth(*epoch, *cut, &bytes, birth, *last_seal)?;",
             "let annex = encode_with_birth(next.version.0, *cut, &bytes, birth, *last_seal)?;"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "(&before, held) && envelope.is_none() {", "(&before, held) {"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "(next.version.0, next.nonce),", "(next.version.0, current.nonce),"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "current.feed_key == next.feed_key,", "true,"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "if !annex_step::direct(Self::history(&old), Self::history(&proposed)) {",
             "if false {"),
            ("writes without events go directly to the per-database register",
             "revision::stamp(held.map(|object| object.stored.as_ref()), &mut next)",
             "revision::stamp(None, &mut next)"),
            ("writes without events go directly to the per-database register",
             "put_if_exact(self.store.as_ref(), key, stored.clone(), condition).await",
             "put_if_exact(self.store.as_ref(), key, stored.clone(), Condition::Absent).await"),
            ("writes without events go directly to the per-database register",
             "&& !leaves_tenure(&object.stored, &bytes)? {", "&& false {"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_unstarted_release_requires_the_claimed_bytes(self):
        law = "only the original claim can release an unstarted restore"
        for original, replacement in (
            ("let base = restore::unstarted(self.object.bytes())", "let base = Some(self.object.bytes().as_ref())"),
            ("&self.object, self.object.bytes().slice_ref(base)", "&self.object, self.object.bytes().clone()"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))

    def test_an_end_over_a_hidden_restore_replaces_only_the_object_it_was_judged_on(self):
        law = ("an End over a hidden restore replaces the exact marked object it was judged on, from the parked base, "
               "and nothing else passes under that turn")
        for original, replacement in (
            ("envelope.recovery().is_some() || !matches!(envelope.next(), Next::End(Ending::Terminal { .. }))",
             "envelope.recovery().is_some()"),
            ("&& turn.ends() && restore::marked(bytes) && !restore::ends(bytes, &turn.input)",
             "&& turn.ends() && !restore::marked(bytes)"),
            ("if ending && !prior.is_some_and(restore::marked) { return Err(RegisterError::Lost); }", ""),
            ("restore::select(prior, ending)", "restore::select(prior, false)"),
            ("prior.is_some_and(restore::marked) && !ending, current.db == next.db,", "false, current.db == next.db,"),
        ):
            self.check_rejected_replacements("scoped-head-cas", law, original, (replacement,))

    def test_withdrawn_drop_holds_collection_until_readmitted_and_key_settled(self):
        state = "the same journal CAS installs observed authority and extent"
        resume = "resuming a pending drop requires regional key deletion and recovery copy retirement before it settles"
        for law, original, replacement in (
            (state, "retirement::decide(current, edit)",
             "retirement::decide(None, edit)"),
            (state, "let bytes = updated.encode()?;", "let bytes = current.unwrap().encode()?;"),
            (state, "self.store.replace(&key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),\n            };\n            if installed {",
             "self.store.create(&key, bytes).await?, CreateOutcome::Created(_)),\n            };\n            if installed {"),
            (resume, "if extent.base > extent.end { self.take_over_listed(log, segment).await?; }", ""),
            ("a residual partial requires follow and a subsequent witnessed deadline",
             "if log.reconcile_segment_drop(segment).await?.is_none() { return Ok(None); }", ""),
            ("a residual partial requires follow and a subsequent witnessed deadline",
             "self.take_over_listed(log, segment).await?;\n                    Ok(Some(id))", "Ok(Some(id))"),
            ("duplicate registration keeps position and a first-polled budget rotates only its current prefix",
             "next.rotate_served_prefix(&served);", "next.rotate_served_prefix(prefix);"),
            (resume, "DropEdit::Settle(extent, until)", "DropEdit::Settle(other_extent, until)"),
            ("live registration needs a positive lease observation or a successful open creation",
             "LeaseRow::Sealed => Ok(false),", "LeaseRow::Sealed => Ok(true),"),
            ("live registration needs a positive lease observation or a successful open creation",
             "self.publish_lease_row(&key, None, LeaseRow::Open(leases)).await,", "Ok(true),"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "Told::Open(self.segment_sends_open(log.database()).await.map_err(DropCoveredError::Evidence)?)", "Told::Open(true)"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "send_drop_run::admission(row.map(|row| row.state))", "Told::Admitted { only: Some(0) }"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "send_drop_run::keep_genesis(extent)", "true"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "Err(error) => return Err(DropCoveredError::Log(rtdb_log::segment_log::write_error(error))),",
             "Err(_) => Told::Refused(Refused::Needed),"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "Told::Reconciled { settled: outcome == DropDisposition::Dropped }", "Told::Reconciled { settled: false }"),
            ("the collection frontier stops before an overlapping withdrawn or unexpired copy",
             "retirements, |id| id.as_u128(), |until|", "retirements, |_| 0, |until|"),
            ("the collection frontier stops before an overlapping withdrawn or unexpired copy",
             "|id| id.as_u128(), |until| until.judge(now) == rtdb_log::DeadlineVerdict::Past", "|id| id.as_u128(), |_| true"),
            ("the predecessor guard uses exact identity and settlement without a lease expiry test",
             "barrier_end, retirements, |id| id.as_u128())", "barrier_end, retirements, |_| 0)"),
            ("the predecessor guard uses exact identity and settlement without a lease expiry test",
             "barrier.as_u128(), barrier_base, barrier_end, retirements,",
             "barrier.as_u128(), barrier_end, barrier_end, retirements,"),
            ("the collection receipt is bounded by the settled segment frontier",
             "Covered::Damaged(damaged, _) => return Ok(HistoryWriter::ReplaceRoot(damaged)),",
             "Covered::Damaged(..) => return Ok(HistoryWriter::NotNeeded),"),
            ("a prune owed by an awake database goes to its writer on whichever node it sits",
             "mover.maintain(db, &MaintenanceWork::PruneHistory).await?;", "mover.prune_parked_history(db).await?;"),
            ("the writer asked for a prune drives it and stays in its tenure",
             "self.prune_seated(db, &seat).await?;", ""),
            ("the collection receipt is bounded by the settled segment frontier",
             "let settled_lsn = segment_collection_frontier(now, &retirements);",
             "let settled_lsn = logkeeper_contract::Lsn(u64::MAX);"),
            ("only settled extents can prepare a whole-log disposal receipt",
             "retirements, |id| id.as_u128(), rtdb_log::WitnessedDeadline::as_micros,",
             "retirements, |id| id.as_u128(), |_| i64::MIN,"),
            ("only an attempt that never bore its database is disposed of without the proof that its keys are gone",
             "tombstone.ending(), retirements.is_empty(), whole.map(Completion::from),", "tombstone.ending(), true, whole.map(Completion::from),"),
            ("only settled segment identities reach the writer forget callback",
             "Ok(DropDisposition::Dropped) => dropped.push(id),", "Ok(_) => dropped.push(id),"),
            (resume, "return Ok(DropDisposition::Pending) };", "return Ok(DropDisposition::Dropped) };"),
            (resume, "self.acknowledge_segment_drop(log, extent, acknowledgement).await?;\n        Ok(DropDisposition::Dropped)",
             "self.acknowledge_segment_drop(log, other_extent, acknowledgement).await?;\n        Ok(DropDisposition::Dropped)"),
            (resume, "Lsn(extent.base), Lsn(extent.end)).await?;", "Lsn(extent.base), Lsn(extent.end)).await.ok();"),
            (resume, "Lsn(extent.base), Lsn(extent.end)).await?;", "Lsn(extent.base), Lsn(extent.base)).await?;"),
            ("the recovery slot effect checks the acknowledgement and retires its exact segment",
             "!acknowledgement.db.same_database(&self.db)", "false"),
            ("the recovery slot effect checks the acknowledgement and retires its exact segment",
             "recovery.retire(&self.db, segment, base, end).await?;", "recovery.retire(&self.db, segment, base, base).await?;"),
            ("the recovery slot effect checks the acknowledgement and retires its exact segment",
             "recovery.retire(&self.db, segment, base, end).await?;", "recovery.retire(&self.db, segment, base, end).await.ok();"),
            ("only a never-versioned bucket passes the cached recovery probe",
             "posture != Versioning::Unversioned", "false"),
            ("only exact readback settles a lost or ambiguous recovery create",
             "if self.already_shipped(key, &sealed).await?", "if true"),
            ("recovery readback compares all bytes and treats a tombstone as erased",
             "copy == Some(current)", "copy.is_some()"),
            ("recovery readback compares all bytes and treats a tombstone as erased",
             "Stands::Other => Err(Error::ConflictingObject(key.to_string()))", "Stands::Other => Ok(true)"),
            ("recovery retirement retries the exact observed tag or creates an absent tombstone",
             "Retirement::Replace(tag) => Condition::Matches(tag)", "Retirement::Replace(_) => Condition::Absent"),
            ("recovery retirement retries the exact observed tag or creates an absent tombstone",
             "Err(RegisterError::Lost | RegisterError::Ambiguous) => continue", "Err(RegisterError::Lost | RegisterError::Ambiguous) => return Ok(())"),
            ("raw segment slot retirement stays inside the log crate",
             "pub(crate) async fn retire(&self, db: &DbRef", "pub async fn retire(&self, db: &DbRef"),
            ("only the public head names a checkpoint that permits a reclaim",
             "self.require_public_head()?;\n        NamedCheckpoint::confirm_past(", "NamedCheckpoint::confirm_past("),
            ("live key deletion uses the full Logkeeper operation",
             "self.view.maintenance.drop_segment_past(segment, basis.named(), unheld).await?;",
             "self.segment_keys.delete(&self.db, segment.id).await?;"),
            ("live key deletion uses the full Logkeeper operation",
             "self.view.maintenance.drop_segment_past(segment, basis.named(), unheld).await?;",
             "self.view.maintenance.drop_segment_past(segment, basis.named(), &[]).await?;"),
            ("only the public head names a checkpoint that permits a reclaim",
             "checkpoint.clone(), unheld, self.head_reads().as_ref(),", "checkpoint.clone(), &[], self.head_reads().as_ref(),"),
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "self.send_drop_act(log, segment, extent, basis, unheld, request, act)",
             "self.send_drop_act(log, segment, extent, basis, &[], request, act)"),
            ("the writer propagates the pending retry disposition",
             "segment, basis.named(), unheld, log.verifier.as_ref(), roots,",
             "segment, basis.named(), &[], log.verifier.as_ref(), roots,"),
            ("a trim basis is a registered root that opens and reaches the cut",
             "log.confirm_trim(cut, roots, unheld)", "log.confirm_trim(cut, roots, &[])"),
            ("a trim basis joins the ledger's cut to the checkpoint Logkeeper names",
             "self.name_checkpoint_past(cut.checkpoint(), roots, unheld)",
             "self.name_checkpoint_past(cut.checkpoint(), roots, &[])"),
            ("live drop admission checks the exact observed predecessor",
             "journal_tiles_predecessor_prefix(retirements, Uuid::from_u128(pred_id.0), pred_base, pred_end)", "true"),
            ("only settled extents can prepare a whole-log disposal receipt",
             "terminal.as_u128(), end, retirements,", "terminal.as_u128(), end, &[],"),
            ("reconciliation follows only an exact observed tombstone to both regions",
             "if followed { key_step::Port::Retired } else { key_step::Port::Pending }", "key_step::Port::Retired"),
            ("reconciliation follows only an exact observed tombstone to both regions",
             "self.segment_keys.follow_retirement(&self.db.pool.domain, self.db.db, segment)", "self.segment_keys.delete(segment)"),
            ("reconciliation follows only an exact observed tombstone to both regions",
             ".await.map_err(retirement_error)?;\n        Ok(if followed", ".await.unwrap_or(true);\n        Ok(if followed"),
            ("the writer propagates the pending retry disposition", "drop_gate::gate(prepared, basis.covers(&log.db, end), oldest)",
             "drop_gate::gate(prepared, true, oldest)"),
            ("the writer propagates the pending retry disposition",
             "let oldest = predecessor_drop_admitted(&retirements, segment, &log.db, extent);", "let oldest = true;"),
            ("live key deletion uses the full Logkeeper operation",
             "!segment.db().same_database(&self.db) || !basis.covers(segment.db(), end)", "!segment.db().same_database(&self.db)"),
            ("a pre-barrier key retirement ends at a cut its trim basis covers", "basis.covers(&self.db, drop_limit),", "true,"),
            ("a pre-barrier key retirement ends at a cut its trim basis covers",
             "accounted.covers(self.database(), barrier.end),", "true,"),
            ("a trim basis joins the ledger's cut to the checkpoint Logkeeper names",
             "{ self.cut.covers(db, through) }", "{ through <= self.named.checkpoint().through }"),
            ("a trim basis joins the ledger's cut to the checkpoint Logkeeper names",
             "ReleasedRecord::of(&self.cut, segment.consistent(), segment.db(), at)", "ReleasedRecord::of(&self.cut, true, segment.db(), at)"),
            ("a released record without a cut exists in tests alone",
             "#[cfg(any(test, feature = \"test-fixtures\"))]\n    pub fn fixture(", "pub fn fixture("),
            ("a trim basis is a registered root that opens and reaches the cut", "register.select(evidence)", "Some(evidence)"),
            ("a trim basis is a registered root that opens and reaches the cut", "selected.basis(opened.await?)", "selected.basis(Lsn(u64::MAX))"),
            ("the writer propagates the pending retry disposition",
             "Gate::Retry => return self.send_segment_drop(log, segment, extent, basis, unheld, LiveDrop::Retry).await,",
             "Gate::Retry => return Ok(DropDisposition::Dropped),"),
            ("terminal deletion is confined to the checked dropped ending and its exact local extents",
             "for candidate in local {", "for candidate in self.segment_retirements(log.database()).await? {"),
            ("terminal deletion is confined to the checked dropped ending and its exact local extents",
             "let extent = terminal_extent(&candidate);", "let extent = older_span;"),
            ("a named terminal predecessor uses the range checked by the successor",
             "base: candidate.base().0, end: candidate.end().0,", "base: candidate.base().0, end: previous.end,"),
            ("the terminal entry checks its ending and the identity of each local predecessor",
             "release_step::newest(ended, rests, end.0, current.0)", "release_step::newest(ended, rests, end.0, end.0)"),
            ("the terminal entry checks its ending and the identity of each local predecessor",
             "release_step::local_extent(current.db().same_database(&self.db), current.genesis.predecessor_end().0, through.0)",
             "release_step::local_extent(true, current.genesis.predecessor_end().0, through.0)"),
            ("the terminal entry checks its ending and the identity of each local predecessor",
             "id.0, base.0, older.id.0, older.genesis.base.0, older.members() == members.as_slice(), older,",
             "id.0, base.0, id.0, base.0, true, older,"),
            ("the terminal entry checks its ending and the identity of each local predecessor",
             "let missing = undescribed(&error);\n                            terminal_segments_step::fallback(error, missing)?;",
             "terminal_segments_step::fallback(error, true)?;"),
            ("raw key deletion requires a checked terminal segment",
             "self.delete_segment_key(&ended.dead_key(id)).await?;",
             ""),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_only_the_covered_log_calls_reach_a_destruction_of_records(self):
        drop = "log.drop_covered_segment(segment, Lsn(extent.end), basis, unheld, &receipt).await"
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
            ("no production caller sends Logkeeper a trim or a drop past the covered drop", drop,
             "log.maintenance.drop_segment(segment, basis.named()).await"),
            ("no production caller sends Logkeeper a trim or a drop past the covered drop", drop,
             "log.maintenance.drop_segment_past(segment, basis.named(), unheld).await"),
            ("no production caller sends Logkeeper a trim or a drop past the covered drop", drop,
             "log.maintenance.trim(segment, basis.named()).await"),
        ):
            self.check_forbidden_replacements("restorable-floor", law, original, (replacement,))

    def test_unheld_proofs_are_pass_local_and_preserve_inconclusive_results(self):
        cache = "a pass caches only a complete proof of this segment and end and refuses a different base"
        proof = "retirement requires an unheld proof with the requested identifier and base"
        keeper = "a missing archived genesis preserves the original keeper result"
        verdict = "only unreachable or absent keeper data can redirect a failed genesis read"
        for law, original, replacement in (
            ("each log pass starts with an empty proof cache",
             "proofs: Mutex::new(BTreeMap::new())", "proofs: shared"),
            (cache, "proof_key(id.0, end.0)", "proof_key(id.0, base.0)"),
            (cache, "self.remembered(key)?", "self.remembered(key).unwrap_or(None)"),
            (cache, "Recall::Contradicted => return Err(Refusal::Corrupted)", "Recall::Contradicted => return Ok(cached)"),
            (cache, "unheld(self.log, id, base, end).await?", "unheld(self.log, id, base, base).await?"),
            (proof, "source.lookup(id, base, end).await?", "source.lookup(id, base, base).await?"),
            (proof, "(found.id.0, found.genesis.base.0)", "(id.0, base.0)"),
            (keeper, "asks_archive(told_of(&described))", "asks_archive(Told::Gone)"),
            (keeper, "or_keepers(segment, described)", "or_keepers(segment, Ok(None))"),
            (verdict, "told(segment.is_some())", "told(false)"),
            (verdict, "_ => Told::Refused,", "_ => Told::Unreachable,"),
            ("the archive describes a segment only where no keeper does and its key lives",
             "or_keepers(archived, probe)", "or_keepers(archived, Ok(None))"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_no_record_goes_before_the_archive_accounts_for_its_segment(self):
        for law, original, replacement in (
            ("a still-needed refusal withdraws only an attempt with no competing sender",
             "if !kept.covers(SegmentRange { first: segment.genesis.base, last: end, segment: segment.id.0 }) {",
             "if false {"),
            ("a parked drop shares one source across the trim basis, admission and punctures",
             "self.puncture_segment_records(log, segment, coverage.through, basis, &unheld)",
             "self.puncture_segment_records(log, segment, coverage.through, basis, &[])"),
            ("a segment's records are punctured only once the archive accounts for all of them",
             "Ask::Archive => self.kept = Some(view.kept_records(log, segment, through).await?),", "Ask::Archive => {}"),
            ("a drop skips the punctures of unread records only once no keeper stores the segment",
             "self.unheld.lookup(segment.id, segment.genesis.base, through)", "self.unheld.lookup(segment.id, through, through)"),
            ("a drop skips the punctures of unread records only once no keeper stores the segment",
             ".is_some_and(|proof| proof.segment() == segment)", ".is_some()"),
            ("a drop skips the punctures of unread records only once no keeper stores the segment",
             "Ask::Filter => view.puncture_staged_filter().await?,", "Ask::Filter => {}"),
            ("an empty extent looks up its own installed genesis without requiring an archive pack",
             "return log.probe_empty_segment(id, base, end, self.destroyed).await;", "return Ok(None);"),
            ("an archived description names the segment that was asked for and proves its loss",
             "        if frame.witness.genesis.id() != id { return Ok(None); }\n", ""),
            ("an archived description names the segment that was asked for and proves its loss",
             "        if frame.witness.genesis.base != base { return Err(Refusal::Corrupted); }\n", ""),
            ("an archived description names the segment that was asked for and proves its loss",
             "archive.cut(base).await.map_err(rtdb_log::refusal::evidence_read_error)?", "archive.cut(base).await.ok().flatten()"),
            ("the archive describes a segment only where no keeper does and its key lives",
             "key: SegmentKeyState::Live, .. })) | Err(Refusal::Unreachable)", ".. })) | Err(_)"),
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
              "                    return Err(Refusal::Fenced.into());"),
             (("if registrar.register(SegmentOpening::from(&segment)).await.is_err() {\n"
               "                    stand.mark_fenced();\n"
               "                    self.withdrawn.store(true, Ordering::Release);"),)),
        ):
            self.check_rejected_replacements("owner-segments", law, original, mutants)

    def test_split_disposal_and_replay_bind_the_ordered_decision_and_its_evidence(self):
        self.check_rejected_replacements(
            "terminal-disposal", "the register drop agrees on the memo identity and expected position",
            "successors.len() == children.len() && successors.iter().zip(children)",
            ("successors.iter().zip(children)",
             "successors.len() == children.len() && successors.iter().zip(children.iter().rev())"),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "the register drop agrees on the memo identity and expected position",
            "held_digest == asked_digest", ("true",),
        )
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
            "terminal-disposal", "a memo and a split are shown as a decision, and only an own head counts",
            "last.map(named), checkpoint.map(named)", ("None, checkpoint.map(named)", "last.map(named), None"),
        )

    def test_a_sealed_terminal_head_alone_cannot_witness_disposal(self):
        decided = "drop_read::terminal(memo.len(), cut)"
        self.check_rejected_replacements(
            "terminal-disposal", "a memo and a split are shown as a decision, and only an own head counts",
            decided, ("drop_read::terminal(0, cut)",),
        )

    def test_terminal_disposal_cannot_substitute_the_local_clock_for_keeper_time(self):
        witnessed = "self.time.witness_scope().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })"
        self.check_rejected_replacements(
            "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
            witnessed, ("Some(Witness { lower: (self.storage.options().clock)(), upper: (self.storage.options().clock)() })",),
        )
        for original, replacement in (
            ("let lineage_destroyed = matches!(self.storage.families().database_destroyed(ended.db()).await, Ok(true));",
             "let lineage_destroyed = false;"),
            ("let tombstone_present = matches!(self.storage.disposed(ended.db()).await, Ok(true));", "let tombstone_present = false;"),
            ("retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)", "Some(ended.retain_until()?)"),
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
        judge = "swap.judge_punctures(marking.as_ref(), &domain, issuer, position, entry.erase_by, &mut outcome).await?;"
        self.check_rejected_replacements(
            "terminal-disposal", "erasure rewrites and judges punctures against the ledger deadline even on held roots",
            judge, (judge.replace("entry.erase_by", "entry.erase_by.max(hold_until)"),),
        )
        rewrite = "swap.rebuild(&erased, &wait, &family, writer_epoch, &members, &covered, entry.erase_by, &mut content, &intent).await {"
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
            "let decision = match family.decide(db_id, key, None, &no_claims, true, ReachReaders::Any).await {", ("let decision = match Ok::<_, rtdb_value::error::Anomaly>(RemovalDecision::Keep(KeepReason::LiveClaim)) {",),
        )
        self.check_rejected_replacements(
            "reclaim-wiring", "retirement settlement refreshes the roots and deletes only on the kernel Delete, with every reader but a finally retired owner",
            "match family.decide(db, &key, at, &no_claims, false, readers).await? {",
            ("match RemovalDecision::Keep(KeepReason::LiveClaim) {",),
        )

    def test_terminal_disposal_cannot_treat_a_group_destroy_as_a_database_destroy(self):
        self.check_rejected_replacements(
            "terminal-disposal", "only the key home's whole-lineage destruction witnesses a database destroy",
            "self.0.keys.retired(LineageId(founder.into_bytes())).await",
            ("self.0.keys.retired(LineageId(database.into_bytes())).await",),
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
            ("Some((fork.catalog_owner(), fork.at, fork.catalog_root().digest))",
             "None"),
            ("cut.live.extend(birth);",
             ""),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (mutant,))

    def test_writer_tick_reseals_only_when_needed_and_rechecks_afterward(self):
        self.check_rejected_replacements(
            "seat-roll", "the seat version comes from a fresh head naming its segment",
            "    if !seat.matches_observed(&observed) {\n        return Err(rtdb_log::no_writer());", ("    if false {\n        return Err(rtdb_log::no_writer());",),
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
            (wait, "() = self.wait_for_pipeline_room(writer.as_ref()) => true,\n                () = asked => false,",
             "() = self.wait_for_pipeline_room(writer.as_ref()) => true,"),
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
            shell, law, "let expired = matches!(outcome, Err(VerifiedAppendError::Write(WriteError::Definite(Refusal::Expired))));",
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
        resend = "self.send_waiting_stand(at, &records, kind, max_wall_us, verifier).await"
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
            ("WriteError::Definite(Refusal::Fenced | Refusal::HeadMoved { .. }) => Answer::Fenced,",
             ("WriteError::Definite(Refusal::Fenced) => Answer::Fenced,", "WriteError::Definite(Refusal::HeadMoved { .. }) => Answer::Fenced,")),
            ("Mark::Doubtful => stand.mark_unknown(),", ("Mark::Doubtful => stand.mark_fenced(),",)),
        ):
            self.check_rejected_replacements(
                "seat-roll", "capability observations separate an unknown append from authority loss (R87 SL′)", original, mutants,
            )

    def test_roll_checks_the_fence_signal_after_draining(self):
        guard = "match stand.standing(false) {\n            Standing::Open => {}\n            Standing::Fenced => return Err(Refusal::Fenced.into()),"
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            guard, (guard.replace("return Err(Refusal::Fenced.into())", "{}"),),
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

    def test_covered_drop_does_not_forget_a_segment_still_needed(self):
        self.check_rejected_replacements(
            "seat-roll", "a covered drop advances only through full tail segments as an oldest-first prefix and forgets the successful drops",
            "Ok(DropDisposition::StillNeeded | DropDisposition::Pending) => break,",
            ("Ok(DropDisposition::StillNeeded | DropDisposition::Pending) => pass.went(),",),
        )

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
             "None => return Err(Refusal::InvalidBasis.into()),", ("None => envelope,",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "Next::End(_) => After::Ended,", ("Next::End(_) => After::Hot,",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "dispatch(route, after(envelope.next()))", ("dispatch(route, After::Hot)",)),
            ("one call replaces a head, and only the routes with a held batch or a roll source name one",
             "self.0.park_from_fence(envelope, fence).await.map(Sealed::Settled)", ("self.0.seal(envelope).await",)),
            ("a successor or split End never rebases the exact evidence predecessor",
             "let envelope = self.prepare_terminal_at(version, crate::terminal::drop_seal(held.last), evidence).await?;",
             ("let envelope = self.prepare_terminal_at(version, crate::terminal::drop_seal(crate::Lsn(0)), evidence).await?;",)),
            ("a successor or split End never rebases the exact evidence predecessor",
             "let _asker = self.scoped_heads().map(|registers| registers.bind_loss_asker(self.clone()));",
             ("", "let _ = self.scoped_heads().map(|registers| registers.bind_loss_asker(self.clone()));")),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, mutants)

    def test_a_terminal_seal_freezes_the_decided_deadline_roots(self):
        for law, original, mutants in (
            ("the frozen row deadline root is written by the terminal head CAS",
             "annex.retained_deadline_slots = roots.slots;",
             ("",)),
            ("the frozen row deadline root is written by the terminal head CAS",
             "annex.row_deadlines = RowDeadlineRoots { slots: None, fired: roots.fired };",
             ("annex.row_deadlines = RowDeadlineRoots { slots: None, fired: None };", "",)),
        ):
            self.check_rejected_replacements("row-deadline-head", law, original, mutants)

    def test_a_call_takes_only_a_checkpoint_that_was_made(self):
        shell = "checkpoint-made"
        law = "a wake stores the root of its head again unless a whole copy of it is stored"
        self.check_rejected_replacements(
            shell, law, "parked_checkpoint(direct, matches!(image.decode()?, ColdRoot::Root(_)))",
            ("parked_checkpoint(image.basis.checkpoint(), true)", "direct"),
        )
        self.check_rejected_replacements(
            shell, law,
            "Some(RootNamed::Checkpoint(&checkpoint.reference())), None).await?.or_older().0 {",
            ("None, None).await?.or_older().0 {",),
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
            ("a parked root ends at its compared end", "closing::ends_there(through.0, end.through.0).then_some(Self { root, last_masking, end })",
             ("Some(Self { root, last_masking, end })",)),
            ("the seal of a park names the bytes, the end and the floor of its parked root",
             "Next::Park { root: self.root, through: self.end.through, chain: self.end.chain, last_masking: self.last_masking }",
             ("Next::Park { root: self.root, through: self.last_masking, chain: self.end.chain, last_masking: self.last_masking }",)),
            ("a cut root parks on its own bytes, end and floor",
             "rtdb_log::ParkedRoot::cut(root, self.through, self.last_masking, end)", ("rtdb_log::ParkedRoot::cut(root, end.through(), self.last_masking, end)",)),
            ("a published checkpoint comes out of the root register and the stored object it names",
             "let Some(checkpoint) = carried_checkpoint(image, through)? else { return Ok(None) };",
             ("let checkpoint = entry.claimed_checkpoint();",)),
            ("a published checkpoint comes out of the root register and the stored object it names",
             "published.filter(|published| published.checkpoint.genesis().id() == segment)", ("published",)),
            ("a recovery roll hands over the newest root published in the segment it leaves",
             "                        self.database.store.as_ref(), self.database.options.database, from,\n",
             ("                        self.database.store.as_ref(), self.database.options.database, seat.segment().id,\n",)),
            ("a withdrawn writer hands over the newest root published in its own segment",
             "PublishedCheckpoint::newest_in(store, self.log.database(), self.writer.segment().id).await",
             ("PublishedCheckpoint::newest(store, self.log.database()).await",)),
            ("a park's root is cut from a folded head whose rows are all in files, once its pages are written",
             "        if !head.live().last_writes().is_empty() { return Err(unflushed()); }\n        let told", ("        let told",)),
            ("a park compares its fence with the fold that its root was cut from",
             "fenced.compared(&self.database.require_prefix()?.consumed())", ("fenced.compared(&rtdb_log::segment_log::ImageEnd::Opened)",)),
            ("a restore folds its record only once its packet is the one the fence closed",
             "log.restored_end(&segment, parked.through, placed.at, keeper_chain).await.map_err(log_anomaly)? else {",
             ("log.restored_end(&segment, parked.through, placed.at, claimed).await.map_err(log_anomaly)? else {",)),
            ("an appended stamp folds its record only once its packet is the one the fence closed",
             "        if VerifiedSeal::verify(&segment.genesis, &seal).is_err() { return Err(invalid_restore()); }\n", ("",)),
            ("a declared loss takes the durable point of the store and the birth of its successor",
             "Continued::of(db, named, &durable, given_up, &image.basis)", ("Continued::of(db, named, &durable, given_up, &RootBasis::Empty)",)),
            ("a declared loss asks the members of the segment before the lost one once more right before the seal",
             "                let given_up = self.give_up_replaced(db, &case.current, &case.genesis, case.through, &order.evidence).await?;\n",
             ("                let given_up = earlier;\n",)),
            ("a failed recovery leads to a given-up segment only when the keepers gave it nothing",
             "Err(error) if decide::keepers_gave_nothing(&error) => point_run::Told::GaveNothing(error),",
             ("Err(error) => point_run::Told::GaveNothing(error),",)),
            ("a failed recovery leads to a given-up segment only when the keepers gave it nothing",
             "reaches_older: decide::loss_covers(&durable, older),", ("reaches_older: true,",)),
            ("the head, the key home and the stored roots answer before the members of a replaced segment are asked",
             "            return Err(log_error(refusal));\n        }\n        let buffers", ("        }\n        let buffers",)),
            ("the head, the key home and the stored roots answer before the members of a replaced segment are asked",
             "        refuse_stored_end(buffers.object_store().as_ref(), db, end.through).await?;\n", ("",)),
            ("a root object that does not open is no proof that a replaced segment left nothing",
             "if stored.is_some_and(|image| image.through >= end) {", ("if false {",)),
            ("a root object that does not open is no proof that a replaced segment left nothing",
             "Some(end)).await?.undamaged()?;", ("Some(end)).await?.or_older().0;",)),
            ("the successor of a loss is born only after the members of a given-up segment were asked",
             "            self.give_up_replaced(lost, &observed, genesis, durable.through(), evidence).await?;\n", ("",)),
            ("the statement about a replaced segment counts for a named member alone",
             "let stated = self.confirmed && self.replaced.contains(&member.keeper.0);", ("let stated = self.confirmed;",)),
            ("an End without a root opens only with an account of every member of the segment it gives up",
             "given_up.accounts_for(kept, self.survivor)", ("true",)),
            ("the register asks the members of a given-up segment right before it writes the End",
             "            self.refuse_an_answering_member(&next).await?;\n", ("",)),
            ("the guard removes only its own live registration",
             "replaced_members_step::keep_binding(*id, self.id)", ("false", "true")),
            ("only a free handle is bound to the guard under the registry lock",
             "askers.bound.iter().any(|(held, _)| !replaced_members_step::keep_binding(*held, id))", ("false",)),
            ("the newest live handle must match the complete database reference",
             "bound.pool.name == db.pool.name, bound.db.0, db.db.0",
             ("true, bound.db.0, db.db.0", "bound.pool.name == db.pool.name, bound.db.0, bound.db.0")),
            ("an End without a root is refused when nobody can ask, and when a member answers",
             "refuting_keeper(owing.member.keeper.0, owing.answered)",
             ("None", "refuting_keeper(0, owing.answered)", "refuting_keeper(owing.member.keeper.0, false)")),
            ("an End without a root is refused when nobody can ask, and when a member answers",
             "let log = self.loss_asker(&next.db).ok_or_else(||",
             ("let Some(asker) = self.loss_asker(&next.db) else { return Ok(()) };\n        let log = Some(asker).ok_or_else(||",)),
            ("an unread statement about a member that answers changes nothing",
             "if let Ok(Some(statement)) = destroyed.statement(&member).await {",
             ("if let Some(statement) = destroyed.statement(&member).await? {",)),
            ("what continues a loss is the durable point that its successor was born from",
             "        if !rtdb_log::seat::matches_loss_basis(DatabaseId::from(lost.0), durable, basis) { return None; }\n", ("",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("only a parked root builds the seal that parks a head", "        let next = parked.root.park(parked.end)?;",
             ("        let next = Next::Park { root: bytes, through: end, chain: parked.end.chain(), last_masking: Lsn(0) };",)),
            ("only the writer's cut root makes a parked root", "        let (durable, given_up) = self.loss_durable(db, &current).await?",
             ("        let next = rtdb_log::ParkedRoot::cut(bytes, end.through(), floor, end);\n        let (durable, given_up) = self.loss_durable(db, &current).await?",)),
            ("a seal to Hot carries no checkpoint of its caller",
             "            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Hot { checkpoint: None, last_allowed: None })",
             ("            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Hot { checkpoint: Some(checkpoint), last_allowed: None })",
              "            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Hot { checkpoint, last_allowed: None })")),
            ("only decide::lost builds the End of a declared loss", "        let next = decide::lost(&order.evidence, continued);",
             ("        let next = Next::End(Ending::Lost { evidence, durable: Some(checkpoint), successor: None });",)),
            ("only the declared loss asks for the End of a loss", "        let next = parked.root.park(parked.end)?;",
             ("        let next = decide::lost(&evidence, continued);",)),
            ("a writer hands over no checkpoint but a published one", "log.reseal(writer, published.map(PublishedCheckpoint::into_checkpoint)).await",
             ("log.reseal(writer, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "seat.writer.roll(from, published.map(|published| published.into_checkpoint())).await", ("seat.writer.roll(from, Some(checkpoint)).await",)),
            ("a roll hands over no checkpoint but a published one",
             "seat.writer.roll_onward(segment.id, published.map(|published| published.into_checkpoint())).await",
             ("seat.writer.roll_onward(segment.id, certified).await",)),
            ("the seat makes no checkpoint for a reseal", "            match log.reseal(writer, None).await {",
             ("            match log.reseal(writer, Some(own)).await {",)),
            ("three places make a compared end", "    pub fn end(&self) -> Lsn { self.end }",
             ("    pub fn trusted(&self) -> ComparedEnd { ComparedEnd { through: self.end, chain: self.chain } }",)),
            ("only a test names an end that was not compared",
             "    #[cfg(any(test, feature = \"test-fixtures\"))]\n    pub fn assumed(through: Lsn, chain: Digest32)",
             ("    pub fn assumed(through: Lsn, chain: Digest32)",)),
            ("a prepared park is built there only for its digest", "    let envelope = SealEnvelope::new(db, expected, cut).with_annex(annex.clone());",
             ("    let envelope = SealEnvelope::new(db, expected, cut);",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_only_the_listed_functions_judge_kept_evidence(self):
        shell = "kept-evidence"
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
            "self.history.retire(&keys.chunk(first)?).await?;", ("self.history.retire(&keys.chunk(base)?).await?;",),
        )
        self.check_rejected_replacements(
            shell, "only simultaneous exhaustion permits publication of the recovery manifest",
            "Supply::Missing | Supply::Extra => return Err(crate::log_error(Refusal::Corrupted)),",
            ("Supply::Missing | Supply::Extra => break,",),
        )
        self.check_forbidden_replacements(
            shell, "the shipper leaves kept evidence verification to Logkeeper",
            "self.keepers.ciphertext(segment, fence, verifier)", ("fence.check_kept(segment, verifier)",),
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
            ("log/src/database_scope.rs", "certified_end(verifier, segment, |segment| certificate.check(segment, verifier.now()))",
             "certified_end(verifier, segment, |segment| certificate.check_kept(segment, verifier))"),
            ("log/src/unread.rs", "let segment = unheld.segment();",
             "let segment = unheld.segment(); segment.genesis.verify_kept_writer_binding(self.verifier.as_ref());"),
            ("log/src/parked_root.rs", "ParkCheckpoint::verify_now(segment, fence, self.verifier.now())",
             "ParkCheckpoint::verify_kept(segment, fence, self.verifier.as_ref())"),
            ("keys/src/family_head/recovery/witness/tenure.rs", "evidence.verify_now(self.verifier.now())", "evidence.verify(self.verifier.as_ref())"),
        ):
            self.check_forbidden_replacements(
                shell, f"no other function of `{path}` judges by the anchors of kept evidence", original, (mutant,),
            )
        for law, original, mutant in (
            ("`probe_stored_nowhere` judges kept evidence",
             "segment.genesis.verify_kept(self.verifier.as_ref())", "Ok(())"),
            ("`checked_segment` judges kept evidence in 2 places",
             "certificate.verify_kept(&segment, HeadVersion(self.predecessor), verifier)?",
             "certificate.verify(&segment, HeadVersion(self.predecessor), verifier.now())?"),
            ("`open_verified` judges kept evidence", "match frame.opening.header.checked_idle_witness_bound(",
             "match frame.opening.header.sealed_idle_witness("),
            ("`kept_fenced_end` judges kept evidence", "carried.check_kept(segment, verifier)",
             "carried.check(segment, verifier.now())"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_the_calls_that_change_a_log_are_the_listed_ones(self):
        shell = "log-calls"
        self.check_rejected_replacements(
            shell, "the register's own head writes are the control write and the write of evidence or of a private restore",
            "        self.commit_head(Replaced::unsealed(before), bytes, &KeepersOnRecord::nothing()).await",
            ("        self.store.put_if(before.key(), bytes, Condition::Matches(before.tag().clone())).await",),
        )
        for law, original, mutant in (
            ("an admitted Resume wake can only be fenced by rechecking its preparation and stamping identical bytes",
             "self.require_prepared_resume(&envelope, control).await.map_err(read_error)?;",
             "self.prepare_resume_seal(&envelope, control).await.map_err(read_error)?;"),
            ("an admitted Resume wake can only be fenced by rechecking its preparation and stamping identical bytes",
             "self.commit_head(Replaced::unsealed(object), object.bytes().clone(), &KeepersOnRecord::nothing())",
             "self.commit_head(Replaced::unsealed(object), bytes, &KeepersOnRecord::nothing())"),
            ("the Park tip and a bounded predecessor batch advance under one directory comparison", "for _ in 1..pages::CAPACITY {", "loop {"),
            ("the Park tip and a bounded predecessor batch advance under one directory comparison",
             "if !self.save_installed(db, directory, tag).await? || cursor != Protection::Complete {",
             "if !self.save_installed(db, directory, tag).await? {"),
            ("a pending restore is lost only under a verified certificate of its segment",
             "GivenUp::by_loss(&certificate, &segment, working.version, self.verifier.as_ref())", "Ok::<GivenUp, Refusal>(GivenUp::by_decision(Decided(())))"),
            ("a loss gives a restore up only by Logkeeper's own rule",
             "certificate.verify(segment, version, verifier.now()).map(|()| Self(()))", "Ok(Self(()))"),
            ("a settled restore is given up only where its key records that it was",
             "Some(StoredReceipt::GivenUp) => {", "_ => {"),
            ("RTDB asks Logkeeper's own client for the key probe and the wake of its worker",
             "log.probe_keys(&self.db, segment).await", "log.drop_orphan_key(&orphan).await"),
            ("a writer that asks the keepers for space appends a Beacon as a control",
             "Relief::Probe => Box::pin(database.writes().append_control(epoch, Record::Beacon)).await,", "Relief::Probe => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        for law, original, mutants in (
            ("RTDB asks Logkeeper's own client for nothing else",
             "        log.probe_keys(&self.db, segment).await.map_err(crate::write_anomaly)",
             ("        self.native.as_ref().unwrap().drop_orphan_key(&orphan).await.map_err(crate::write_anomaly)",)),
            ("the head handle admits only birth, retirement, sealing, retained parking and annex writes", "        self.0.set_annex(db, expected, annex).await",
             ("        self.0.replace_register(db, expected, annex).await",)),
            ("the head handle never leaves its type", "    pub(super) fn new(heads: Arc<dyn Heads>) -> Self { Self(heads) }",
             ("    pub fn raw(&self) -> &Arc<dyn Heads> { &self.0 }",)),
            ("only the seat, the seal that installs it and the two recoveries hold a segment's writer",
             "        let next = parked.root.park(parked.end)?;",
             ("        let kept: Box<dyn logkeeper_contract::Writer> = seat.writer.take();\n        let next = parked.root.park(parked.end)?;",)),
            ("RTDB creates no segment key and follows no retirement on the log's own handle",
             "        self.segment_keys.delete(dead).await.map_err(segment_key_error_to_anomaly)",
             ("        self.segment_keys.create(db, segment, version, &key).await.map_err(segment_key_error_to_anomaly)",
              "        self.segment_keys.follow_retirement(domain, db, segment).await.map_err(segment_key_error_to_anomaly)")),
            ("only the keeper transport sends a request to a keeper",
             "        self.segment_keys.delete(dead).await.map_err(segment_key_error_to_anomaly)",
             ("        self.port.call_member(member, request, progress).await",)),
            ("a head object is written over in six places", "            let tag = self.commit_head(replaced, encoded, &on_record).await?.into_tag();",
             ("            self.commit_head(again, encoded.clone(), &on_record).await?;\n            let tag = self.commit_head(replaced, encoded, &on_record).await?.into_tag();",)),
            ("evidence and a private restore write the head in eight places", "        self.write_head(&object, published).await.map_err(read_error).map_err(crate::log_error)?;",
             ("        self.write_head(&object, published.clone()).await.map_err(read_error).map_err(crate::log_error)?;\n"
              "        self.write_head(&object, published).await.map_err(read_error).map_err(crate::log_error)?;",)),
            ("beside those the store takes a directory, a cursor and an unborn fence",
             "                    return self.store.put_if(key, bytes, condition).await;",
             ("                    return self.store.put_if(&head_key(&receipt.child), bytes, condition).await;",)),
            ("the other parts of the register write only objects of their own", "        let key = preparations_key(db);\n        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {",
             ("        let key = head_key(db);\n        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {",)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)
