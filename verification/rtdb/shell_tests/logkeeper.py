"""Mutation controls for the dependency shells checked against the pinned Logkeeper source."""

from shell_gate import (
    LOGKEEPER_CHECKPOINT_MADE, LOGKEEPER_FRAME_COMMITMENT, LOGKEEPER_LOG_CALLS, LOGKEEPER_RESTORABLE_FLOOR, LOGKEEPER_ROLL,
    LOGKEEPER_SEGMENT_CONTINUITY,
    LOGKEEPER_UNBORN_RETIREMENT,
)
from shell_tests.base import ShellCase


class LogkeeperShellTests(ShellCase):
    def test_checkpoint_and_key_authority_are_not_interchangeable_with_bytes(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for manifest, law, original, changed in (
            (LOGKEEPER_FRAME_COMMITMENT, "writerless construction carries the next boundary and both masking floors",
             "self.base.0 == 0 || end.0 != self.base.0 - 1", "end.0 >= self.base.0"),
            (LOGKEEPER_FRAME_COMMITMENT, "writerless construction carries the next boundary and both masking floors",
             "masking.0 < sealed.genesis.masking_base.0 || ", ""),
            (LOGKEEPER_FRAME_COMMITMENT, "masking pages advance from a valid floor without wrapping",
             "if last.0 >= next.0 {", "if last.0 > next.0 {"),
            (LOGKEEPER_FRAME_COMMITMENT, "masking pages advance from a valid floor without wrapping",
             "next.0.checked_add(", "next.0.wrapping_add("),
            (LOGKEEPER_FRAME_COMMITMENT, "masking pages advance from a valid floor without wrapping",
             "after - 1 > end.0", "after - 1 >= end.0"),
            (LOGKEEPER_FRAME_COMMITMENT, "masking pages advance from a valid floor without wrapping",
             "if at.0 != expected {", "if false {"),
            (LOGKEEPER_FRAME_COMMITMENT, "a drop is decided only on a fenced slot whose own key this keeper read as retired",
             "|name| *name == key_name(live)", "|_| true"),
            (LOGKEEPER_FRAME_COMMITMENT, "a drop is decided only on a fenced slot whose own key this keeper read as retired",
             "refused(SegRefusal::NotFenced)", "refused(SegRefusal::KeyNotRetired)"),
            (LOGKEEPER_FRAME_COMMITMENT, "only authenticated nonempty references issue a request",
             "witness(self)?;", ""),
            (LOGKEEPER_FRAME_COMMITMENT, "only authenticated nonempty references issue a request",
             "if !self.has_root() { return Err(unavailable); }", ""),
            (LOGKEEPER_FRAME_COMMITMENT, "a root request authenticates the checkpoint evidence first",
             "|candidate| candidate.verify_evidence(verifier), CheckpointError::RootUnavailable,",
             "|_| Ok(()), CheckpointError::RootUnavailable,"),
            (LOGKEEPER_FRAME_COMMITMENT, "completion checks the requested reference and independent stored witness",
             "!key.matches_parts(&cp.db, cp.through, &cp.chain, &cp.root, cp.last_masking)", "key.through != cp.through"),
            (LOGKEEPER_FRAME_COMMITMENT, "completion checks the requested reference and independent stored witness",
             "if !loss(certificate) { return false; }", ""),
            (LOGKEEPER_FRAME_COMMITMENT, "completion supplies the original reference and both stored verifiers",
             "|stored| stored.verify_evidence(self.verifier).is_ok(),", "|_| true,"),
            (LOGKEEPER_FRAME_COMMITMENT, "a stored loss requires its loss certificate, whose attestation names the configured loss quorum",
             "!self.evidence.covers_with_replication(&self.members, policy)", "false"),
            (LOGKEEPER_FRAME_COMMITMENT, "a lost basis verifies its recorded certificate before its durable point",
             "if let Self::Lost { certificate, .. } = self {\n            certificate.verify_recorded(verifier)?;\n        }", ""),
            (LOGKEEPER_FRAME_COMMITMENT, "split release checks the enclosing basis and resolves a successor-owned request",
             "match head.value.basis_request(successor, verifier)", "match Ok(None)"),
            (LOGKEEPER_FRAME_COMMITMENT, "split release checks the enclosing basis and resolves a successor-owned request",
             "match basis.request(successor, *through, chain, current.genesis.masking_base, None, verifier)", "match Ok(None)"),
            (LOGKEEPER_FRAME_COMMITMENT, "split release checks the enclosing basis and resolves a successor-owned request",
             "if let BasisRequest::Own(request) = basis", "if let BasisRequest::Parent(request) = basis"),
            (LOGKEEPER_FRAME_COMMITMENT, "verification resolves the request with its own lookup and separates misses from outages",
             "RootLookup::Found(root) => self.finish(root)", "RootLookup::Found(root) => Ok(root)"),
            (LOGKEEPER_FRAME_COMMITMENT, "verification resolves the request with its own lookup and separates misses from outages",
             "RootLookup::Absent => Err(CheckpointError::RootAbsent)", "RootLookup::Absent => Err(CheckpointError::RootUnavailable)"),
            (LOGKEEPER_FRAME_COMMITMENT, "the fetched reference comes from its own decoded checkpoint and root bytes",
             "if !cp.names_with(&self.bytes, digest) { return None; }", ""),
            (LOGKEEPER_RESTORABLE_FLOOR, "only a followed covering revision yields a path receipt",
             "Turn::close(&path, generation)", "Turn::keep(&path)"),
            (LOGKEEPER_RESTORABLE_FLOOR, "confirmation checks scope and follows advances even at the same floor",
             "!std::ptr::eq(self, closure.buckets) || closure.path != path", "false"),
            (LOGKEEPER_RESTORABLE_FLOOR, "confirmation checks scope and follows advances even at the same floor",
             "if generation > *closed_through {", "if false {"),
            (LOGKEEPER_RESTORABLE_FLOOR, "a confirmed copy still stands at its followed revision and tag or is followed again",
             "at == *revision && *reuse", "*reuse"),
            (LOGKEEPER_RESTORABLE_FLOOR, "a confirmed copy still stands at its followed revision and tag or is followed again",
             "(!same_tag || floor != *closed_through)", "false"),
            (LOGKEEPER_RESTORABLE_FLOOR, "closure includes the boundary generation",
             "    closed_through < generation\n}", "    closed_through <= generation\n}"),
            (LOGKEEPER_RESTORABLE_FLOOR, "guarded replacement preserves the floor on its one primary base",
             "self.replace(&path, base, payload, Some(generation))?", "self.replace(&path, base, payload, None)?"),
            (LOGKEEPER_RESTORABLE_FLOOR, "guarded replacement preserves the floor on its one primary base",
             "if !base.source.authoritative() {", "if false {"),
            (LOGKEEPER_RESTORABLE_FLOOR, "only a copy read at the primary is authoritative",
             "authoritative(&self) -> bool {\n        matches!(self.place, Place::Primary)", "authoritative(&self) -> bool {\n        true"),
            (LOGKEEPER_RESTORABLE_FLOOR, "a read keeps the bucket it asked as its source",
             "Looked { source: Source { place, path: path.to_owned() }, reply }",
             "Looked { source: Source { place: Place::Primary, path: path.to_owned() }, reply }"),
            (LOGKEEPER_RESTORABLE_FLOOR, "a guarded replacement keeps the open floor it read and sends only over that tag",
             "let base = Base::Over { tag, says: Stored::Live { revision, closed_through } };\n        if base.successor()",
             "let base = Base::Over { tag, says: Stored::Live { revision, closed_through: 0 } };\n        if base.successor()"),
            (LOGKEEPER_RESTORABLE_FLOOR, "closure follows the selected revision and retries only the current payload",
             "At::Draw { base, kept: found } });", "At::Draw { base, kept: None } });"),
            (LOGKEEPER_RESTORABLE_FLOOR, "closure follows the selected revision and retries only the current payload",
             "                self.follow(found, false, false, #[cfg(verus_keep_ghost)] now)\n            }\n            Goal::Confirm",
             "                self.follow(None, false, false, #[cfg(verus_keep_ghost)] now)\n            }\n            Goal::Confirm"),
        ):
            self.check_rejected_replacements(
                manifest.stem, law, original, (changed,), source=self.logkeeper, manifest=manifest,
            )

    def test_genesis_rejects_bare_or_shifted_checkpoint_references(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        law = "wake and handover references require a real root in the same database at the admitted cut"
        for original, changed in (
            ("cp.has_root() && cp.db.same_database(&self.db)", "cp.db.same_database(&self.db)"),
            ("cp.last_masking == self.masking_base", "cp.last_masking <= self.masking_base"),
            ("c.has_root() && c.db.same_database(&self.db) && c.through <= *end", "c.through <= *end"),
            ("self.predecessor.ends_below(self.base)", "true"),
            ("self.header().well_formed_with_replication(replication) && continues", "self.header().well_formed_with_replication(replication)"),
        ):
            self.check_rejected_replacements(
                "logkeeper-segment-continuity", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_SEGMENT_CONTINUITY,
            )
        self.check_rejected_replacements(
            "logkeeper-segment-continuity", "a continued segment ends just below the base of its successor",
            "base.0 > 0 && end.0 == base.0 - 1", ("end.0 < base.0",),
            source=self.logkeeper, manifest=LOGKEEPER_SEGMENT_CONTINUITY,
        )

    def test_logkeeper_fence_counts_only_zone_matching_replies(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, changed in (
            ("a reseal preserves its batch span and both digests including the plain root",
             "logkeeper_law::digest_eq(&self.plain_root, &held.plain_root)", "true"),
            ("fence recovery checks identities under the predecessor segment and returns the certified quorum",
             "id, members, verifier.replication(), predecessor_end, Lsn(u64::MAX), &chain_base(id),", "id, members, verifier.replication(), Lsn(0), Lsn(u64::MAX), &chain_base(id),"),
            ("a certificate checks its quorum against the requested end and chain",
             "predecessor_end, end, &chain_base(id),", "predecessor_end, Lsn(u64::MAX), &chain_base(id),"),
            ("a full fence uses the segment identity, cutoff, genesis roster and its own chain seed",
             "request, SegmentGenesis::id, chain_base,", "request, |_| segment.id, chain_base,"),
            ("the derived segment id must agree before reading its predecessor",
             "before, g.last_allowed, &seed, request, check", "before, Lsn(u64::MAX), &seed, request, check"),
            ("only a checked fence with an available recovery source yields its cut",
             "self, verifier.replication(), SegmentGenesis::id, chain_base,", "self, verifier.replication(), |_| segment.id, chain_base,"),
            ("a recovery cut names the segment and the policy that its fence was checked under",
             "SelectedCut::of(self.id, policy, end)", "SelectedCut::of(other, policy, end)"),
            ("a cut is selected only from the recovery source of its own fence end",
             "match end.recovery_source() {", "match end.source {"),
            ("the derived segment id must agree before reading its predecessor",
             "self.id.0 != derived.0 || ", ""),
            ("the fence authenticates every fenced position before selecting its original quorum",
             "!matches!(stamp.state, PositionState::Fenced)", "false"),
            ("the fence authenticates every fenced position before selecting its original quorum",
             "stamp.certified_member(segment, members, base, cutoff, None, check)", "true"),
            ("the fence authenticates every fenced position before selecting its original quorum",
             "before.0, seed, policy.quorum(), read,", "before.0, seed, 1, read,"),
            ("certificate admission binds the inspected cut to both requested fields",
             "logkeeper_law::digest_eq(chain, &cut.chain)", "true"),
            ("every fenced signer names the same keeper, store and certified zone within bounds",
             "member.zone.same(&zone)", "true"),
            ("every fenced signer names the same keeper, store and certified zone within bounds",
             "store_answer_counts(member.store.0, self.store.0)", "true"),
            ("fence recovery counts only distinct verified members at or above the predecessor end",
             "seen_before(reply.keeper, i, &read, #[cfg(verus_keep_ghost)] replies)", "false"),
            ("the recovered chain agrees at the end and the recovered replies meet the quorum",
             "quorum: n >= quorum, source", "quorum: true, source"),
            ("no recovery source can be selected from a minority",
             "if self.quorum { self.source } else { None }", "self.source"),
            ("the member zone is checked on every connection before sending",
             "certified(&lease, keeper, zone)?;\n            let error = match exchange(", "let error = match exchange("),
            ("zone mismatch is a refused transport call",
             "if *member != lease.session.zone => Err(TransportError::ZoneMismatch",
             "if *member == lease.session.zone => Err(TransportError::ZoneMismatch"),
            ("the TLS port checks the member and maps zone mismatch to unreachable",
             "TransportError::ZoneMismatch { .. } => PortError::Unreachable",
             "TransportError::ZoneMismatch { .. } => PortError::TimedOut"),
        ):
            self.check_rejected_replacements(
                "logkeeper-segment-continuity", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_SEGMENT_CONTINUITY,
            )

    def test_logkeeper_annex_settles_against_the_attempted_version_and_bytes(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, changed in (
            ("an annex is prepared over the record read in its own pool and put over the tag of that read",
             "record.prepare_annex(expected, annex)", "record.prepare_annex(record.version, annex)"),
            ("an annex is prepared over the record read in its own pool and put over the tag of that read",
             "Condition::Matches(annexed.tag.clone())", "Condition::Any"),
            ("a head put under an envelope reaches the register with that envelope",
             "self.register.0.put_for_seal(&key, bytes.into(), condition, envelope).await",
             "self.register.0.put_if(&key, bytes.into(), condition).await"),
            ("a roll is allowed only from the segment this node wrote, on the proof of the writer it stopped",
             "proof.verifies(segment.id, &segment.genesis.segment_key)", "true"),
            ("a proposed head has a fresh nonce, names only the segment that was opened for it and passes its basis check",
             "|| rolled.from != envelope.roll()", ""),
            ("a proposed head has a fresh nonce, names only the segment that was opened for it and passes its basis check",
             "check_planned(&record.db, &record.head, verifier)?;\n", ""),
            ("the annex CAS returns the written version or a matching readback",
             "let verdict = annexed.record().settle_annex(&now);", "let verdict = now.settle_annex(&now);"),
            ("the native record stages and settles the same annex before projection",
             "self.stage(expected, requested, Head::shape, Bytes::len)",
             "self.stage(expected, requested, Head::shape, |_| 0)"),
            ("the native record stages and settles the same annex before projection",
             "self.judge(observed, Head::shape, Bytes::as_ref)",
             "self.judge(self, Head::shape, Bytes::as_ref)"),
            ("the seal CAS and ambiguous readback both carry the original envelope",
             "self.read_ambiguous_head(&record.db, envelope)", "self.read_ambiguous_head(&record.db, None)"),
            ("the resolved end supplies private replacement and parking through the head transition",
             "through: r.cut.through.0,", "through: 0,"),
            ("the resolved end supplies private replacement and parking through the head transition",
             "base: Lsn(base),\n                last_allowed: seal_cutoff(r.cut.through, last_allowed)?,", "base: segment.genesis.base,\n                last_allowed: seal_cutoff(r.cut.through, last_allowed)?,"),
            ("the resolved end supplies private replacement and parking through the head transition",
             "let masking = last_masking.max(r.cut.last_masking).min(through);", "let masking = last_masking;"),
            ("a seal CAS carries the annex chosen by the envelope",
             "current.prepare_nonce(self.heads.entropy.u128()?).ok_or(Refusal::Unreachable)?",
             "self.heads.entropy.u128()?"),
            ("a seal CAS carries the annex chosen by the envelope",
             "annex: envelope.annex_over(&current.annex),",
             "annex: current.annex.clone(),"),
            ("Keep copies the predecessor annex and Set writes the digest-bound bytes",
             "SealAnnex::Set(annex) => annex.clone(),", "SealAnnex::Set(_) => current.clone(),"),
            ("the canonical envelope refuses changed parts under a pinned digest",
             "if envelope.digest == digest {", "if true {"),
            ("the canonical envelope refuses changed parts under a pinned digest",
             "out.extend_from_slice(&control);", "out.extend_from_slice(&[0; 32]);"),
            ("the move target uses the record identity and only Move changes its pool",
             "let version = Versioned::from(record.clone()).seal_over(envelope.expected(), envelope.next())?;",
             "let version = Versioned::from(record.clone()).seal_over(record.version, envelope.next())?;"),
            ("a seal runs once at its expected revision and reads back a lost CAS",
             "Ok(None) | Err(Refusal::Unreachable) => Err(WriteError::unknown(UnknownCause::Register)),",
             "Ok(None) | Err(Refusal::Unreachable) => Err(lost_to(envelope.expected(), current).into()),"),
            ("the move target uses the record identity and only Move changes its pool",
             "let mut target = record.db.clone();", "let mut target = envelope.db().clone();"),
        ):
            self.check_rejected_replacements(
                "logkeeper-restorable-floor", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_RESTORABLE_FLOOR,
            )

    def test_logkeeper_birth_and_unborn_retirement_exclude_each_other(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, replacement in (
            ("birth publishes the initial head by a create-only write",
             "match self.put_head(HeadPut::Birth(&born), None).await? {",
             "match self.put_head(HeadPut::Seal(&born), None).await? {"),
            ("a birth is put over nothing and a seal over the tag that it read",
             "(born.record(), Write::birth(born))", "(born.record(), Write::other(born))"),
            ("a birth takes an empty slot and a seal the tag of the head that it leaves",
             "Self::of(&born.0, Condition::Absent)", "Self::of(&born.0, Condition::Any)"),
            ("a birth takes an empty slot and a seal the tag of the head that it leaves",
             "Condition::Matches(departed.condition().clone())", "Condition::Any"),
            ("a retirement receipt takes an empty slot at the head key of a database of this pool",
             "key: head_key(&receipt.child),", "key: format!(\"{}/retired\", head_key(&receipt.child)),"),
            ("unborn retirement occupies the same head key by a create-only write",
             "HeadSlot::RetiredUnborn(prior) if prior == receipt => CasOutcome::Won(prior),",
             "HeadSlot::RetiredUnborn(prior) => CasOutcome::Won(prior),"),
            ("the retirement receipt is derived from the child, feed key, reservation and decision alone",
             "reservation: self.reservation, decision: self.decision,",
             "reservation: self.decision, decision: self.decision,"),
        ):
            self.check_rejected_replacements(
                "logkeeper-unborn-retirement", law, original, (replacement,),
                source=self.logkeeper, manifest=LOGKEEPER_UNBORN_RETIREMENT,
            )

    def test_logkeeper_keeps_commits_at_their_positions_below_the_window(self):
        if self.logkeeper is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, replacement in (
            ("trimmed and held commitments resolve at their original positions",
             "Source::Incoming(i) => incoming.get(i),", "Source::Incoming(_) => incoming.first(),"),
            ("the keeper checks the captured commitments against the seal",
             "super::history::open_plan(seal, plan)", "Ok(plan?.finish()?)"),
            ("a captured plan is opened by the plaintext root of its own seal",
             "BatchSeal::matches_plain_slice)", "|_, _| true)"),
            ("an opened plan whose root differs is refused", "if !opens {", "if false {"),
            ("the trimmed prefix indexes history from genesis and the suffix from the accepted frontier",
             "first - genesis.0", "first - history_base.0"),
            ("the suffix extends precisely the pinned cold prefix or refuses",
             "self.plan(batch.from, batch.prefix)", "self.plan(0, batch.prefix)"),
            ("an extension begins immediately after the accepted cut and covers every record",
             "|| !covered(at, count, seals)", "|| false"),
            ("live extension refuses incomplete ordered seal coverage",
             "self.check_batch(seal, records).err()", "None"),
            ("rows that no seal of the request covers are refused as forged",
             "ExtensionError::Coverage => SegRefusal::Forged,\n        ExtensionError::Plain(refusal)",
             "ExtensionError::Coverage => SegRefusal::Malformed,\n        ExtensionError::Plain(refusal)"),
            ("a tree is released only at the exact count and signed root",
             "if !logkeeper_law::digest_eq(&root, &self.plain_root) {", "if false {"),
            ("point and ordered paths share the span checked tree",
             "self.path_at_index(self.seal.plain_index(at)?)", "self.path_at_index(0)"),
            ("the opening checks signature position and signed root",
             "genesis.base, genesis.last_allowed, genesis.id(), &genesis.segment_key,",
             "genesis.base, Lsn(u64::MAX), genesis.id(), &genesis.segment_key,"),
            ("an opening folds from its exact position to the signed root",
             "if path.index != index as u64 {", "if false {"),
            ("the signed leaf hashes the position and commitment",
             "hash.update(at.0.to_be_bytes());", ""),
            ("the opening checks signature position and signed root",
             "genesis.well_formed_with_replication(replication)", "genesis.well_formed()"),
        ):
            self.check_rejected_replacements(
                "logkeeper-frame-commitment", law, original, (replacement,),
                source=self.logkeeper, manifest=LOGKEEPER_FRAME_COMMITMENT,
            )

    def test_logkeeper_reseals_only_its_own_segment_and_reprepares_annex_moves(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        for law, original, changed in (
            ("reseal returns a fresh writer only from the seal of its own head version",
             "if *current == segment.id => {}", "if true => {}"),
            ("reseal returns a fresh writer only from the seal of its own head version",
             "if current.differs_only_by_annex(&head) =>", "if current.version > head.version =>"),
            ("reseal returns a fresh writer only from the seal of its own head version",
             ".rolling_from(segment.id)", ""),
            ("reseal returns a fresh writer only from the seal of its own head version",
             "envelope = envelope.with_register_input(input.clone());", ""),
            ("sixteen displaced reseals refuse Busy and consume the writer only after sending",
             "for _ in 0..MAX_RESEAL_ATTEMPTS {", "loop {"),
            ("sixteen displaced reseals refuse Busy and consume the writer only after sending",
             "ResealRefusal::Retain(busy)", "ResealRefusal::Consume(busy)"),
            ("writer reseal admits at most sixteen envelopes",
             "pub const MAX_RESEAL_ATTEMPTS: usize = 16;", "pub const MAX_RESEAL_ATTEMPTS: usize = 17;"),
            ("each fence response signs the keeper's accepted prefix for this segment",
             "None => self.sign_fence(read, sign),", "None => self.attest(true, ZERO_NONCE, read, sign),"),
            ("a position is answered from the live slot under its own writer key",
             "proof.verifies(id, &genesis.segment_key)", "true"),
            ("the segment key envelope retains the expected head version",
             "out.extend_from_slice(&big_endian::bytes(expected));\n    out.extend_from_slice(&big_endian::bytes32(kek_gen));",
             "out.extend_from_slice(&big_endian::bytes32(kek_gen));"),
            ("the segment key write is create only", "Change::Create(&payload)", "Change::Keep"),
            ("only the head this process's own CAS installed is an election",
             "if installs(true, after.install) { Some(Elected(sent.into_record())) } else { None }", "Some(Elected(sent.into_record()))"),
            ("a writer sends only when its election names its segment",
             "if writer_epoch(&elected.record().head) != Some(id) || key.segment() != id {",
             "if writer_epoch(&elected.record().head) != Some(id) {"),
            ("a roll must name the exact Hot predecessor segment",
             "-> bool {\n    match from {\n        None => true,\n        Some(from) => match current {\n            Some(segment) => segment == from,",
             "-> bool {\n    match from {\n        None => true,\n        Some(from) => match current {\n            Some(_) => true,"),
            ("seal checks scope before reading and validates the recorded pool again on retry",
             "let basis = self.heads.scope().predecessor(&current, envelope)?;", ""),
        ):
            self.check_rejected_replacements(
                "logkeeper-seat-roll", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_ROLL,
            )

    def test_logkeeper_cannot_prepare_the_key_after_the_cas(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        prepare = ("let (segment, key, data_key, stored) = self\n"
                   "                    .prepare(&target, &current.feed_key, current.version, base, last_allowed, *predecessor, masking)\n"
                   "                    .await?;")
        cas = "self.heads.put_head(HeadPut::Seal(&departed), Some(envelope)).await;"
        self.check_rejected_replacements(
            "logkeeper-seat-roll", "the hot seal prepares its fresh segment and key before the register CAS",
            prepare, (f"{cas}\n                {prepare}",), source=self.logkeeper, manifest=LOGKEEPER_ROLL,
        )

    def test_logkeeper_competing_seals_must_use_the_expected_tag(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        over = "standing(current), tag, record, |next: &Proposed| standing(next), closed, keyed, &given,"
        self.check_rejected_replacements(
            "logkeeper-seat-roll", "the hot seal prepares its fresh segment and key before the register CAS",
            over, (over.replace("tag", "other"),),
            source=self.logkeeper, manifest=LOGKEEPER_ROLL,
        )

    def test_logkeeper_counts_only_append_positions_on_its_writer_chain(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        append = "an append position matches the writer chain before the keeper can count toward its quorum"
        member = "signed member positions honor the requested nonce and the certified zone"
        for law, original, mutant in (
            ("an append accepts only an open signed endpoint from the addressed lane with zero nonce",
             "id, one, base, cutoff, Some(&ZERO_NONCE), check", "id, one, base, cutoff, None, check"),
            ("the endpoint projection preserves both the position and the original chain",
             "(end.last.0, &end.chain)", "(end.last.0, &ends[0].chain)"),
            ("reply verification binds the segment, lane, observed position and retained endpoints",
             "self.certified_append(\n            segment.id,", "self.certified_append(\n            other.id,"),
            (append, "stamp.verifies_append_reply(", "true || stamp.verifies_append_reply("),
            ("an accepted reply that its position does not certify counts no vote",
             "if !certified(*accepted, stamp)", "if false && !certified(*accepted, stamp)"),
            ("an admitted reply is stored with the one position it signed", "lane, reply, vote::<E>)", "lane, reply, other)"),
            (member, "if !digest_eq(&self.nonce, nonce)", "if false"),
            (member, "member.zone.same(&zone)", "true"),
        ):
            self.check_rejected_replacements(
                "logkeeper-seat-roll", law, original, (mutant,),
                source=self.logkeeper, manifest=LOGKEEPER_ROLL,
            )

    def test_logkeeper_certifies_its_own_fence_end(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        end = "Recovering::check(FenceCertificate { replies }, segment, verifier)?"
        verifies = "&& digest_eq(&tip.chain, chain)"
        certificate = "fence: r.certificate,\n                    checkpoint: checkpoint.map(Box::new),"
        move_certificate = "fence: r.certificate,\n                    checkpoint: None,"
        for law, original, changed in (
            ("each attempt derives the recovered end from its own fenced quorum", end, "Recovering::check(other, segment, verifier)?"),
            ("a repair is asked for only over a certificate that selected its own cut",
             "let cut = certificate.check_recovery(segment, verifier)?;", "let cut = other.check_recovery(segment, verifier)?;"),
            ("each attempt derives the recovered end from its own fenced quorum", "let quorum = self.reader.quorum();\n        let members = &segment.genesis.members;\n        // A segment",
             "let quorum = 1;\n        let members = &segment.genesis.members;\n        // A segment"),
            ("a recovered tip is the signed seal at exactly the certified end and chain", verifies, ""),
            ("recovery verifies its certificate against the chosen segment chain and end", "end, &chain, verifies)", "end, &chain, |_| true)"),
            ("the hot successor carries this attempt's certificate for its predecessor", certificate, certificate.replace("r.certificate", "other_certificate")),
            ("the moved successor carries this attempt's certificate for its predecessor", move_certificate, move_certificate.replace("r.certificate", "other_certificate")),
        ):
            self.check_rejected_replacements(
                "logkeeper-seat-roll", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_ROLL,
            )

    def test_logkeeper_uses_the_configured_quorum_to_prepare_and_acknowledge(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        for law, original, changed in (
            ("prepare waits for the segment key before it can return ready",
             "attempt + 1 == GENESIS_ATTEMPTS, replication.quorum());", "attempt + 1 == GENESIS_ATTEMPTS, 1);"),
            ("a segment key is held only once its create was answered inside the lease",
             "        stored?;\n", ""),
            ("a genesis round counts the stored key of its own segment and the members that created it",
             ".filter(|key| key.segment() == self.segment)", ""),
            ("an append acknowledges only after a quorum has accepted its batch",
             "queue::candidate(entries, self.segment.id, policy)", "queue::candidate(entries, self.segment.id, other)"),
            ("an append acknowledges only after a quorum has accepted its batch",
             "front::next(entries.front(), failed.is_some(), candidate)", "front::next(entries.front(), false, candidate)"),
            ("a candidate acknowledgement takes its front batch, quorum stamps and covering links",
             "receipts::take(sent.acks.as_mut_slice(), policy)", "receipts::take(sent.acks.as_mut_slice(), other)"),
            ("an acknowledgement takes the policy quorum from signed slots",
             "votes::take_quorum(slots, policy.quorum(), end,", "votes::take_quorum(slots, 1, end,"),
        ):
            self.check_rejected_replacements(
                "logkeeper-seat-roll", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_ROLL,
            )

    def test_logkeeper_recovery_binds_the_original_signed_span(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        packet = "the signed path uses the original entire packet and exact position"
        cut = "an installed cut cannot split the packet or substitute a batch"
        span = "an authentic packet spans exactly the claim under the segment key"
        walk = "an installed cut reads no packet past its end and walks only linked seals"
        for law, original, changed in (
            (packet, "if !self.packet_matches(origin, batch) {", "if false {"),
            (span, "seal.last.0 == self.last().0", "seal.last.0 >= self.last().0"),
            (span, "seal.previous_last.0 == self.at().0 - 1", "true"),
            (packet, "batch.commit(pos)", "batch.commit(self.at())"),
            (cut, "let Some(at) = claim.lookup(end) else {", "let Some(at) = Some(claim.at()) else {"),
            (cut, "if !claim.packet_matches(origin, &batch) {", "if false {"),
            (walk, "if end.0 < self.last().0 { None }", "if end.0 < self.at().0 { None }"),
        ):
            self.check_rejected_replacements(
                "logkeeper-frame-commitment", law, original, (changed,),
                source=self.logkeeper, manifest=LOGKEEPER_FRAME_COMMITMENT,
            )

    def test_a_checkpoint_has_a_stored_root_before_a_call_uses_it(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        for law, original, changed in (
            ("a checkpoint verifies only over the stored root that its request found",
             "RootLookup::Unavailable => Err(CheckpointError::RootUnavailable),", "RootLookup::Unavailable => Ok(FetchedRoot::default()),"),
            ("a named checkpoint had its root fetched before the head was asked", "        checkpoint.verify(verifier, fetch).await?;\n", ""),
            ("a seal's own checkpoint is fetched with the inputs, and so is the basis of a parked head",
             "(Some(cp), _) => Some(cp.verify(verifier, roots).await?.bytes),", "(Some(cp), _) => None,"),
            ("the inputs of a seal name every checkpoint that a caller can give",
             "        Next::End(Ending::Lost { durable, .. }) => durable.as_ref(),\n", ""),
            ("the durable point of a loss is fetched before its End can be committed",
             "                Some(checkpoint.verify(verifier, roots).await?.bytes)\n", "                Some(checkpoint.root_bytes())\n"),
            ("a seal checks its inputs before it fences or commits",
             "check_seal_inputs(db, &observed, &next, self.verifier(), roots.as_ref()).await?;", "None;"),
        ):
            self.check_rejected_replacements(
                "logkeeper-checkpoint-made", law, original, (changed,), source=self.logkeeper, manifest=LOGKEEPER_CHECKPOINT_MADE,
            )

    def test_a_new_call_of_the_log_breaks_the_list(self):
        if self.logkeeper is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        for trait, original in (
            ("Heads", "    fn retire_unborn(&self, order: RetireUnborn)"),
            ("Writer", "    fn needs_reseal(&self) -> bool;"),
            ("Maintenance", "    fn release<'a>("),
            ("SegmentKeys", "    fn retirement_database<'a>("),
            ("KeeperPort", "    fn key(&self) -> KeyDigest;"),
        ):
            self.check_rejected_replacements(
                "logkeeper-log-calls", f"{trait} has these calls and no other", original, ("    fn rewrite(&self);\n" + original,),
                source=self.logkeeper, manifest=LOGKEEPER_LOG_CALLS,
            )
