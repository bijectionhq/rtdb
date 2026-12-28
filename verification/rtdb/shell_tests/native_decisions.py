"""Mutate the Rust callers independently of the scalar fold links."""

from shell_tests.base import ShellCase


class NativeDecisions(ShellCase):
    def test_retry_budget(self):
        bound = "the session binds the supplied statement timeout to the key horizon before admission"
        plan = "the planned wait uses the full retry floor against the remaining duration"
        sample = "each monotonic interval is consumed once and a completed wait charges its full request"
        for law, original, changed in (
            (bound, "budget::start(now, key.not_after(), timeout_ns)", "budget::start(now, Timestamp::MAX, 0)"),
            (bound, "if !self.budget.allows(now, 0)", "if false"),
            (plan, "Duration::from_micros(self.budget.backoff())", "Duration::from_nanos(self.budget.backoff())"),
            (plan, "self.budget.delay(self.backoff(), hint)", "self.budget.delay(self.backoff(), None)"),
            (plan, "self.budget.allows(now, ns)", "self.budget.allows(now, 0)"),
            (sample, "checked_duration_since(prior.into_std()).unwrap_or(Duration::MAX)",
             "checked_duration_since(prior.into_std()).unwrap_or(Duration::ZERO)"),
            (sample, "self.machine.budget.charge(elapsed.as_nanos());", "self.machine.budget.charge(0);"),
            (sample, "self.machine.on_wait_completed(elapsed);", "self.machine.on_wait_completed(Duration::ZERO);"),
            (sample, "self.budget.complete(elapsed.as_nanos(), floor_ns);", "self.budget.complete(elapsed.as_nanos(), 0);"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (changed,))

    def test_pending_call(self):
        law = "an unanswered poll and an uncertain reply both arm before the next yield"
        for original, changed in (
            ("let prior = self.machine.standing.mark_uncertain();", "let prior = self.machine.standing;"),
            ("self.machine.standing = prior.after(&outcome);", "self.machine.standing = prior;"),
            ("Outcome::of(start().await, Anomaly::fate_after_send)", "Outcome::of(start().await, |_| Fate::Refused)"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))
        law = "occupied status and unsettled termination use the same standing"
        for original, changed in (
            ("self.standing.settle(error, Anomaly::with_prior_use_unknown)", "error"),
            ("fn unasked(&mut self) -> Standing {\n        self.machine.standing.mark_uncertain()", "fn unasked(&mut self) -> Standing {\n        self.machine.standing"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))
        law = "only a definite comparison attests a taken key, and a stopped turn sends nothing"
        for original, changed in (
            ("Next::Stop => return Err(error),", "Next::Stop => {}"),
            ("Fated::UnknownFate { recourse, evidence } => (Fate::Unknown { recourse }, evidence),",
             "Fated::UnknownFate { evidence, .. } => (Fate::Refused, evidence),"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))
        law = "a client reads the error of an undecided call only through the redaction"
        self.check_rejected_replacements("multi-replay", law, "told(submitting.settle(error))", ("submitting.settle(error)",))

    def test_selected_receipt_status(self):
        for law, original, changed in (
            ("anomaly uncertainty is carried by the original diagnostics",
             "self.diagnostics.mark_prior_use_unknown();",
             "self.diagnostics = Diagnostics::default();"),
            ("the selected receipt rule compares the exact code and prior uncertainty",
             "error.code == crate::errors::UNKNOWN_TRANSACTION, error.prior_use_unknown()",
             "error.kind == crate::errors::UNKNOWN_TRANSACTION.kind, false"),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             "let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;\n        let receipt = self.database.write_view().current_tx_status",
             "let current = self.database.refresh().await?;\n        let receipt = self.database.write_view().current_tx_status"),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             'current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status)?;\n'
             '        Ok(self.tell(receipt).await?)', 'current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status)?;\n        Ok(receipt)'),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             "async fn tell(&mut self, receipt: Receipt) -> AfterApply<Receipt> {", "async fn tell(&mut self, receipt: Receipt) -> Result<Receipt> {"),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             'Recorded::at(applied, found).answer(&current)?.map_err(unread_status)?;\n'
             '        Ok(self.tell(receipt).await?)',
             'Recorded::at(applied, found).answer(&current)?.map_err(unread_status)?;\n        Ok(receipt)'),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             "current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status)?;",
             "current_tx_status(key, scope).await?.answer(&current)??;"),
            ("resumable requests stop on an uncertain status before resolution",
             "rtdb_tx_contract::receipt_status::optional_receipt(status)",
             "Ok(status.ok())"),
            ("resumable requests stop on an uncertain status before resolution",
             "Probe::First => Some(submitting.unasked())",
             "Probe::First => Some(submitting.standing())"),
            ("resumable requests stop on an uncertain status before resolution",
             "step::RetryStatus::Unknown(error) => return Err(error.with_prior_use_unknown())",
             "step::RetryStatus::Unknown(_) => submitting.missed(before)"),
            ("simulated status checks seat and receipt identity around the common projection",
             "match rtdb_tx::transact::optional_receipt(result)? {",
             "match result.ok() {"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))

    def test_failed_refresh(self):
        law = "a failed refresh probes only the surviving seat and withdraws before returning a fenced current error"
        for before, after in (
            ("let applied = self.seat.phase.prefix().map(|state| state.head.0);", "let applied = Some(0);"),
            ("self.seat.phase.serving().and(self.db_log.seat())", "self.db_log.seat()"),
            ("SegmentStart::of(&stand.segment.genesis)", "SegmentStart::of(&another.genesis)"),
            ("purpose.failed(error, fenced, applied, active)", "purpose.failed(error, true, applied, active)"),
            ("AfterFailure::Withdraw(result) => Err(result)", "AfterFailure::Withdraw(_) => Err(Ok(()))"),
            ("seat.holds_segment(expected)", "seat.owned_head()"),
            ("&head, self.seat.phase.serves_now().as_ref(), None", "&head, Some(&token), None"),
            ('self.writes().withdraw_writer();\n                result?;', 'result?;\n                self.writes().withdraw_writer();'),
        ):
            self.check_rejected_replacements("multi-replay", law, before, (after,))

    def test_opening_and_reservation(self):
        self.check_rejected_replacements(
            "boundary-basis", "the applied prefix selects the segment opening",
            "SegmentStart::of(&stand.segment.genesis).opening(rtdb_storage_encoding::coord::Lsn(head.0))",
            ("SegmentStart::of(&stand.segment.genesis).opening(rtdb_storage_encoding::coord::Lsn(stand.segment.genesis.base.0))",))
        admission = "receipt refresh requires a current prefix before consulting the cold head or replaying"
        self.check_rejected_replacements(
            "multi-replay", admission, "self.refresh_as(Refresh::Current).await.map_err(", ("self.refresh_as(Refresh::Read).await.map_err(",))
        self.check_rejected_replacements(
            "multi-replay", admission, "self.seat.phase.recovering()) else {", ("false) else {",))
        self.check_rejected_replacements(
            "multi-replay", admission, "Refresh::Current => Some(self.opened_root_receipts().await?),", ("Refresh::Current => None,",))
        self.check_rejected_replacements(
            "staged-publication", "a settled epoch checks the live serving opening and the entire reservation frontier",
            "writer.next, writer.pipeline.in_flight()).then_some(epoch)",
            ("writer.next, 0).then_some(epoch)", "next(state.head)?, writer.pipeline.in_flight()).then_some(epoch)"))

    def test_root_publication(self):
        law = "the cut binds both digests even when its publication repeats"
        for before, after in (
            ("image.matches_publication(publish).ok() != Some(true)", "false"),
            ("image.for_publication(base, publish)", "image.for_publication(0, publish)"),
            ("head.with_checkpoint_image(&image,", "head.with_checkpoint_image(head.catalog(),"),
        ):
            self.check_rejected_replacements("boundary-basis", law, before, (after,))

    def test_image_chain(self):
        for law, before, after in (
            ("only a whole verified packet gives a fold its keeper chain", "Self::read(page.segment, page.base, before, &batch.seal(), at)", "Self::read(page.segment, page.base, None, &batch.seal(), at)"),
            ("an image admits only the end its records reach", "image_end::names(self.end(), segment.0, base.0, through.0, *chain)", "through == self.last"),
            ("a packet continues the last one only by the checked comparison",
             "StartChain::Of { segment: segment.0, chain },\n            None => StartChain::Fresh,",
             "StartChain::Of { segment: segment.0, chain },\n            None => return false,"),
            ("a page gives each record it opened the packet end that admitted it",
             "ends.push(ConsumedTo::of(&page, batch, at));", "ends.push(None);"),
            ("a packet on another chain is another history", "self.consumed.map(|prior| end.is(&prior) || end.extends(&prior))", "None"),
            ("both replays stand on every packet they apply",
             "state.stand_on(consumed).map_err(ReplayError::Regressed)?;", ""),
            ("a boundary root is certified by the fence of its sealed segment, never by a seal of the writer",
             "Certificate::Sealed => boundary_checkpoint(seat, through, digest).await?,",
             "Certificate::Sealed => seat.writer.checkpoint(through, digest).await?,"),
            ("certification compares the checkpoint with the cut and with the fold",
             "same_chain: seal.chain == checkpoint.chain }", "same_chain: true }"),
            ("certification compares the checkpoint with the cut and with the fold",
             "CertifiedRoot::of(root, checkpoint, consumed)?", "CertifiedRoot::of(root, checkpoint, ImageEnd::Opened)?"),
            ("a root is certified only by a checkpoint that names what its image folded",
             "if !consumed.admits(&checkpoint) { return Ok(None); }", ""),
            ("a writerless boundary compares its fence with the fold",
             "self.require_prefix()?.consumed())?", "ImageEnd::Opened)?"),
            ("an acknowledged packet gives a fold the chain a quorum signed over it",
             "below(&packet.stand)", "None"),
            ("an image that no packet names is refused", "self.admits_named(genesis.id(), genesis.base, checkpoint.through, &checkpoint.chain)",
             "self.admits_end(genesis.id(), genesis.base, checkpoint.through, &checkpoint.chain)"),
            ("a state is opened only where it took no record", "_ if self.opened == at => ImageEnd::Opened,", "_ if true => ImageEnd::Opened,"),
            ("the writer's own group moves the fold over the packets a quorum acknowledged",
             "state.stand_on_acknowledged(&self.packets)\n    }", "Ok(())\n    }"),
        ):
            self.check_rejected_replacements("image-chain", law, before, (after,))

    def test_cut_replay(self):
        self.check_rejected_replacements(
            "boundary-basis", "a segment that continues a sealed one opens with its boundary cut unless it holds a birth",
            "segment.required(physical, entry.fork.is_some())", ("segment.required(physical, true)",))
        self.check_rejected_replacements(
            "boundary-basis", "a continuing segment names its sealed predecessor end",
            "matches!(genesis.predecessor, rtdb_log::physical::Predecessor::Segment { .. })", ("true", "false"))
        self.check_rejected_replacements(
            "boundary-basis", "a seated reader distinguishes the first frame from later frames",
            "SegmentStart::of(&segment.genesis).locate(rtdb_storage_encoding::coord::Lsn(lsn.0))",
            ("SegmentStart::of(&segment.genesis).locate(rtdb_storage_encoding::coord::Lsn(segment.genesis.base.0))",))
        self.check_rejected_replacements(
            "boundary-basis", "a seated reader distinguishes the first frame from later frames",
            "stand.segment_holding(lsn)", ("stand.segment_holding(Lsn(1))",))
        fence = "boundary evidence comes from the newest segment holding the first record"
        self.check_rejected_replacements(
            "boundary-basis", fence, "stand.segment_holding(first)", ("stand.segment_holding(end)",))
        self.check_rejected_replacements(
            "boundary-basis", fence, 'boundary_matches(continuing.genesis.base.0, first.0, sealed.0, end.0)',
            ('boundary_matches(first.0, first.0, sealed.0, end.0)', 'boundary_matches(continuing.genesis.base.0, first.0, end.0, end.0)'))
        self.check_rejected_replacements(
            "seat-roll", "page reads use the published current segment and its tail",
            "stand.segment_holding(from)", ("stand.segment_holding(floor)",))
        self.check_rejected_replacements(
            "boundary-basis", "a boundary cut supersedes any pending cut and freezes every row not yet in files",
            "live.boundary().replay(through_tx)", ("Some(live.latest_completed_tx())",))
        label = "the cut replay action controls both the opening and pending state"
        self.check_rejected_replacements(
            "boundary-basis", label, "&cut, physical, frame_version, self.rooted_through(),",
            ("&cut, physical, Version(physical.0), self.rooted_through(),",))
        self.check_rejected_replacements(
            "boundary-basis", label, "self.opened_before_publish || self.rooted_catalog(lsn),",
            ("self.opened_before_publish,",))
        self.check_rejected_replacements(
            "boundary-basis", label, "self.opened_before_publish = replay_w50_step::keep_opening(rooted, self.opened_before_publish, matches!(action, CutReplay::Opening));",
            ("self.opened_before_publish = true;",))
        self.check_rejected_replacements(
            "boundary-basis", label, "if !rooted && matches!(action, CutReplay::Pending) {",
            ("if matches!(action, CutReplay::Pending) {", "if !rooted {"))

    def test_native_callers(self):
        cases = (
            ("staging retains the checked transaction order",
             "boundary::stage(predecessor, tx_key)", "boundary::stage(None, tx_key)"),
            ("one write is applied as a group of one",
             "{ self.apply_group(&[staged]) }", "{ self.apply_group(&[]) }"),
            ("all grouped positions come from the stored orders",
             "self.clock.group(staged_writes, |staged| staged.order)",
             "self.clock.group(staged_writes, |_| first.order)"),
            ("the reply is verified against the sending segment",
             "pending.resolve_verified(&sent_segment, &bound, verifier.as_ref()).await",
             "pending.resolve_verified(&stand.segment, &bound, verifier.as_ref()).await"),
            ("the captured writer is locally clear and serving",
             "fn authorized_writer(&self) -> Result<&Speculation> {\n        self.require_locally_clear()?;",
             "fn authorized_writer(&self) -> Result<&Speculation> {"),
            ("verified packet ends exactly at the expected record",
             "verified.end().0, at.0, expected.0)", "expected.0, at.0, expected.0)"),
            ("historical packets and sibling origins have no sending authority",
             "            packet.authority,\n            packet.writer", "            ObservedAuthority::CurrentActive,\n            packet.writer"),
            ("coverage precedes current sending authority",
             "self.require_sending_authority(packets, self.stand())?;", ""),
            ("the successor uses checked replay order",
             "replay_order::following(lsn.0)", "Some(lsn.0.wrapping_add(1))"),
            ("unknown settlement cannot publish prepared effects",
             "seat.settle_prepared(&packets, &self.records)",
             "seat.settle_prepared(&packets, &self.records, None)"),
            ("the sending writer and packet authority survive application",
             "        self.still_owned(database)?;\n        // The served identity", "        // The served identity"),
            ("boundary checks both ends before appending",
             "let applied = rtdb_storage_encoding::coord::Lsn(state.head.0);", "let applied = rtdb_storage_encoding::coord::Lsn(end.0);"),
            ("boundary checks both ends before appending",
             "segment.boundary(applied, promised, live.boundary())", "segment.boundary(applied, applied, live.boundary())"),
            ("unsettled cuts defer policy and refuse park",
             "if !self.database.flush_read().settled_for_flush(writer_epoch)? {", "if false {"),
            ("pending precedes the fresh due decision",
             "if state.cut.is_some() {", "if state.cut.as_ref().is_some_and(|cut| cut.hi.is_some()) {"),
            ("only fresh cuts sample a seal",
             "if let FlushStart::Fresh = start {", "if let FlushStart::Resume = start {"),
            ("own seal and completed version share the sampled prefix",
             "seat.writer.committed_seal(head).await", "seat.writer.committed_seal(next(head)?).await"),
            ("own seal and completed version share the sampled prefix",
             "segment.own_tip(rtdb_storage_encoding::coord::Lsn(head.0), through_tx)",
             "segment.own_tip(rtdb_storage_encoding::coord::Lsn(through_tx.0), through_tx)"),
            ("own seal and completed version share the sampled prefix",
             "tip.with_seal(&seal)", "tip.with_seal(&another)"),
            ("section append rechecks the supplied authority",
             "RecordSections::root(admitted, ready, next,", "RecordSections::root(admitted, ready, at,"),
            ("a record that names stored objects is made only from their evidence",
             "if sections.any_in(SectionFamily::names_stored_objects) {", "if false {"),
            ("a record that names stored objects is made only from their evidence",
             "let publish = admitted.record_at(at)", "let publish = Some(named)"),
            ("a record that names stored objects is made only from their evidence",
             "        self.admit_before = record.until;\n", ""),
            ("a record that names stored objects is made only from their evidence",
             ".filter(|admitted| *admitted == named)", ""),
            ("a record that names stored objects is made only from their evidence",
             "ready.append_by(database, epoch)", "ready.append_by(database, WriterEpoch(0))"),
            ("a record that names stored objects is made only from their evidence",
             "Ok((named, until.map(Timestamp)))", "Ok((named, None))"),
            ("a record that names stored objects is made only from their evidence",
             "self.claim_end = record.until;", "self.claim_end = None;"),
            ("a record that names stored objects is made only from their evidence",
             "RootPublish(publish))?, until }", "RootPublish(publish))?, until: None }"),
            ("section append rechecks the supplied authority",
             "self.database.require_settled_epoch(writer_epoch)?;\n        let next = ", "let next = "),
            ("section append rechecks the supplied authority",
             "self.database.require_settled_epoch(writer_epoch)?;\n        let mut writes = ", "let mut writes = "),
            ("an empty boundary still installs pending state",
             "self.cut = Some(PendingCut { at: position, hi,", "self.cut = hi.map(|_| PendingCut { at: position, hi,"),
            ("own cut replay checks the completed transaction version",
             "latest_completed_tx(), through_tx, self.cut.is_some(), &seal,",
             "latest_completed_tx(), Version(physical.0), self.cut.is_some(), &seal,"),
            ("unpublished cuts block own and the seal must be adjacent",
             "through_tx, self.cut.is_some(), &seal,", "through_tx, false, &seal,"),
            ("unpublished cuts block own and the seal must be adjacent",
             "physical, self.transactions.head().live().latest_completed_tx(),",
             "rtdb_value::coord::Lsn(through_tx.0), self.transactions.head().live().latest_completed_tx(),"),
            ("unpublished cuts block own and the seal must be adjacent",
             "through_tx, self.cut.is_some(), &seal,", "through_tx, self.cut.is_some(), &another,"),
            ("retained publications enter the checked scan",
             "checkpoint::prepare(decoded, predecessor.0, end.0, extension, |frame|",
             "checkpoint::prepare(decoded, floor.0, end.0, extension, |frame|"),
            ("retained publications enter the checked scan",
             "frame.at.0, published.map(|published| published.0), |root| root.through.0,", "frame.at.0, published.map(|published| published.0), |root| root.frontier.0,"),
            ("retained publications enter the checked scan",
             "&& entry.coordinates.earlier_cut(frame.at, Lsn(root.through.0), root.frontier)?", ""),
            ("the chosen image keeps its anchor and publication status",
             "let before_publish = selected.as_ref().is_some_and(|image| image.before_publish);",
             "let before_publish = false;"),
            ("the chosen image keeps its anchor and publication status",
             "let (selected, earlier) = (opened.image, opened.basis);",
             "let (selected, earlier) = (opened.image, None);"),
            ("short recovery cannot install", "replay_order::resume(self.head.0, end.0, pending_anchor)",
             "replay_order::Resume::Current"),
            ("quarantine precedes installation of the returned state",
             "if let Err(error) = self.require_quarantine_clear().await {", "if let Err(error) = Ok(()) {"),
            ("first prefetch and repair consume the write read plan",
             "let mut keys = dispatch_read_keys(&self.head, &kernel, authority)?;", "let mut keys = BTreeSet::new();"),
            ("selection requests both change evidence and ordinary seeks",
             "GuardRows::Seek(None) => keys.extend(sought_keys(predicate, meta.visibility(&predicate.table.table_ref()))),",
             "GuardRows::Seek(None) => {},"),
            ("a retained adapter request bypasses fresh judgment",
             "return adapter_resolve::retry_adapter(view.cut, view.meta(), request, stored, adapter_receipt_retention)\n                    .map(Decision::Answer);", ""),
            ("adapter retry checks the slot before comparison and refuses an impossible miss",
             "check_slot(cut, adapter, &request.key).and_then", "Ok(()).and_then"),
            ("receipt history includes sought rows", "self.ranges.iter().chain(&self.seeks)", "self.ranges.iter()"),
            ("unread receipt is a miss in the read set",
             ".map_err(|(anchor, namespace, key)| ReadKey::Receipt { anchor, namespace, key })?;", ".unwrap_or_default();"),
            ("the publication row carries the bound units", "tx.bind_receipt_units(set)?;", ""),
            ("receipt closure uses the recorded position",
             "masks.closes_dependency(&unit.0, recorded)", "masks.closes_dependency(&unit.0, 0)"),
            ("receipt closure uses the recorded position",
             "event_step::seen_of(is_receipts_table(table), header.version().transaction_version().0)",
             "event_step::seen_of(is_receipts_table(table), 0)"),
            ("only receipts supply their decision position",
             "\n    if receipt { Some(recorded) } else { None }", "\n    Some(recorded)"),
            ("receipt routing checks both names used to construct the receipt table",
             "matches_name(table, RECEIPTS_TABLE.0, RECEIPTS_TABLE.1)",
             "matches_name(table, RECEIPTS_TABLE.0, super::table_class::BATCHES)"),
            ("receipt reads select the winner at the requested valid time",
             "visible::selected_event(&self.events, self.at, None)", "self.events.first()"),
            ("a redacted receipt remains occupied at its recorded time",
             "visible::selected_receipt(&event.operation, event.header().version().transaction_version().0, event.system_from)",
             "visible::selected_receipt(&event.operation, 0, event.system_from)"),
            ("repair precedes disclosure or absence",
             "query::answer(result, reads.into_misses())", "result.map(Lookup::Found)"),
            ("the read footprint seeds the attachment", "let mut entries = set.dependencies();", "let mut entries = BTreeSet::new();"),
            ("redaction cannot enter the absent arm",
             "Some(Retained::Redacted { position, .. }) => ReceiptState::Redacted { position },",
             "Some(Retained::Redacted { .. }) => ReceiptState::Absent,"),
            ("settling a retained publication finishes its erasure",
             "        self.erasure_work().finish_owed_erasure().await?;\n        self.retire_staged_payload_keys().await\n",
             "        self.retire_staged_payload_keys().await\n"),
        )
        for law, original, mutant in cases:
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("native-decisions", law, original, (mutant,))
        self.check_forbidden_replacements(
            "native-decisions", "a control record takes its sections only as RecordSections",
            "            write.carry(sections);\n            writes.push(write);",
            ("            write.entry.sections = sections;\n            writes.push(write);",))
        self.check_forbidden_replacements(
            "native-decisions", "a restore makes its record only from RecordSections",
            "let mut entry = RecordSections::plain(sections)?.into_beacon(successor);\n            return self.seal_restore_entry",
            ("let mut entry = Entry { epoch: successor, record: Record::Beacon, sections };\n            return self.seal_restore_entry",))
        self.check_rejected_replacements(
            "native-decisions", "a record that names stored objects cannot be sealed without a writer",
            "    pub(super) fn files(", ("    pub(in crate::pipeline) fn files(",))
