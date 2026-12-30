"""Mutate the Rust callers independently of the scalar fold links."""

from shell_tests.base import ShellCase


class NativeDecisions(ShellCase):
    def test_retry_budget(self):
        bound = "the session binds the supplied statement timeout to the key horizon before admission"
        gate = "cancellation precedes the zero-wait budget check for each send"
        plan = "the planned wait uses the full retry floor against the remaining duration"
        started = "a submission budget ends at the statement timeout or the key horizon"
        retried = "a planned retry remembers the newest hint and waits at least that long"
        charged = "a completed wait charges at least its retry hint"
        sample = "each monotonic interval is consumed once and a completed wait charges its full request"
        for law, original, changed in (
            (bound, "let timeout_ns = statement_timeout.map(|duration| duration.as_nanos());", "let timeout_ns = None;"),
            ("the initial retry budget uses the submission key horizon and the statement timeout", "key_step::submission_budget(now, self.not_after(), timeout)",
             "key_step::submission_budget(now, Timestamp::MAX, timeout)"),
            (bound, "key.initial_budget(now, timeout_ns)", "key.initial_budget(now, None)"),
            (started, "client_step::statement_budget_ns(timeout)", "0"),
            (started, "budget::start(now, horizon, client_step", "budget::start(now, Timestamp::MAX, client_step"),
            (bound, "self.budget.send_gate(now, cancelled)", "self.budget.send_gate(now, false)"),
            (bound, "budget::SendGate::Cancelled => Err(self.finish_cancelled())",
             "budget::SendGate::Cancelled => Err(self.finish_budget_lapsed())"),
            (bound, "budget::SendGate::Lapsed => Err(self.finish_budget_lapsed())", "budget::SendGate::Lapsed => Ok(())"),
            (gate, "if cancelled { SendGate::Cancelled }", "if false { SendGate::Cancelled }"),
            (gate, "self.allows(wall, 0)", "true"),
            (gate, "self.allows(wall, 0)", "self.allows(wall, 1)"),
            (gate, "else { SendGate::Lapsed }", "else { SendGate::Send }"),
            (plan, "Duration::from_micros(self.budget.backoff())", "Duration::from_nanos(self.budget.backoff())"),
            (plan, "key_step::plan_retry(&mut self.budget, now, backoff, &mut self.last_retry_after, hint)",
             "key_step::plan_retry(&mut self.budget, now, backoff, &mut self.last_retry_after, None)"),
            (retried, "client_step::remember_hint(last, hint)", "hint"),
            (retried, "limit.planned_delay(now, backoff, floor)", "limit.planned_delay(now, backoff, None)"),
            (retried, "client_step::retry_wait(allowed, wait)", "client_step::retry_wait(true, wait)"),
            (sample, "checked_duration_since(prior.into_std()), Duration::MAX)",
             "checked_duration_since(prior.into_std()), Duration::ZERO)"),
            (sample, "self.machine.budget.charge(elapsed.as_nanos());", "self.machine.budget.charge(0);"),
            (sample, "self.machine.on_wait_completed(elapsed);", "self.machine.on_wait_completed(Duration::ZERO);"),
            (sample, "_ = cancellation.cancelled() => false,", "_ = cancellation.cancelled() => true,"),
            (sample, "client_step::wait_completed(slept).map_err(|()| self.machine.on_wait_cancelled())?;", "let _ = slept;"),
            (sample, "elapsed.as_nanos(), self.last_retry_after.map(|floor| floor.as_nanos())", "elapsed.as_nanos(), None"),
            (charged, "client_step::wait_floor_ns(hint)", "0"),
        ):
            self.check_rejected_replacements("window-pending", law, original, (changed,))

    def test_pending_call(self):
        law = "an unanswered poll and an uncertain reply both arm before the next yield"
        for original, changed in (
            ("let prior = self.machine.standing.mark_uncertain();", "let prior = self.machine.standing;"),
            ("undecided::answered_send(&mut self.machine.standing, prior, &outcome);", "self.machine.standing = prior;"),
            ("Outcome::of(start().await, Anomaly::fate_after_send)", "Outcome::of(start().await, |_| Fate::Refused)"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))
        self.check_rejected_replacements(
            "multi-replay", "occupied status and unsettled termination use the same standing",
            "self.standing.settle(error, Anomaly::with_prior_use_unknown)", ("error",),
        )
        self.check_rejected_replacements(
            "multi-replay", "a receipt lookup arms and restores the submission standing",
            "undecided::begin_lookup(&mut self.machine.standing)", ("self.machine.standing",),
        )
        self.check_rejected_replacements(
            "multi-replay", "a receipt lookup arms and restores the submission standing",
            "undecided::lookup_missed(&mut self.machine.standing, before);", ("self.machine.standing = Standing::Clean;",),
        )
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
             "let current = self.database.refresh_receipts().await.map_err(Anomaly::with_prior_use_unknown)?;\n        let answer = self.database.write_view().current_tx_status",
             "let current = self.database.refresh().await?;\n        let answer = self.database.write_view().current_tx_status"),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             'current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status);\n'
             '        self.tell_status(answer).await', 'current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status);\n        answer'),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             "async fn tell(&mut self, receipt: Receipt) -> AfterApply<Receipt> {", "async fn tell(&mut self, receipt: Receipt) -> Result<Receipt> {"),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             'Recorded::at(applied, found).answer(&current)?.map_err(unread_status);\n'
             '        self.tell_status(answer).await',
             'Recorded::at(applied, found).answer(&current)?.map_err(unread_status);\n        answer'),
            ("current and anchored receipt reads propagate refresh failure before looking up the key",
             "current_tx_status(key, scope).await?.answer(&current)?.map_err(unread_status);",
             "current_tx_status(key, scope).await?.answer(&current)?;"),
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
             "match rtdb_tx_contract::receipt_status::optional_receipt(result)? {",
             "match result.ok() {"),
        ):
            self.check_rejected_replacements("multi-replay", law, original, (changed,))

    def test_failed_refresh(self):
        law = "tip and replay failures propagate and a contradictory history withdraws the writer and clears its mirror"
        for before, after in (
            ("error.code == rtdb_log::errors::LOG_CORRUPTED", "false"),
            ("prefix: true, contradicts: contradicts(&error)", "prefix: true, contradicts: false"),
            ("let error = self.keep_replayed(error);", "let error = no_writer();"),
            ("return Err(error);", "return Ok(None);"),
            ("self.rebase_writer()?;", ""),
            ("prefix: resume.is_some(), contradicts: contradicts(&error)", "prefix: true, contradicts: false"),
            ("Stopped::Regressed, error, None", "Stopped::Extension, error, None"),
            ("Health::Regressed { error: error.clone(), prefix }", "Health::Unloaded"),
            ("self.clear_exact_mirror();", "self.publish_exact_mirror();"),
        ):
            self.check_rejected_replacements("multi-replay", law, before, (after,))

    def test_receipt_refresh(self):
        law = "receipt refresh rejects recovery and requires the replayed end at the applied prefix"
        for before, after in (
            ("self.refresh_settled().await.map_err(", "self.refresh_log().await.map_err("),
            ("self.refresh_settled().await.map(drop)", "self.refresh_log().await.map(drop)"),
            ("if self.seat.phase.recovering()", "if false"),
            ("if self.seat.phase.writer().is_none() { return self.current_receipts().await; }", ""),
            ("return self.current_receipts().await;", "return self.refresh_log().await;"),
            ("let end = self.replay(None).await?;", "let end = self.replay(None).await.ok().flatten();"),
            ("self.erasure_work().refresh_ledgers().await?;", ""),
            ("state.epoch, self.prefix_at(state.head)", "state.epoch, self.prefix_at(Lsn(0))"),
            ("self.seat.phase.writer().and(self.db_log.seat())", "self.db_log.seat()"),
            ("seat.generation().epoch().0", "epoch.0"),
            ("self.writes().withdraw_writer();", ""),
            ("end.and_then(|end| ReceiptsNow::of_log(&end, prefix))", "end.map(|_| unchecked())"),
            ("&self.db_log.led_now().await?, Some(&serves), prefix", "&self.db_log.led_now().await?, None, prefix"),
            ("None => self.end_at_prefix().await?", "None => self.end_at_prefix().await.ok().flatten()"),
        ):
            self.check_rejected_replacements("multi-replay", law, before, (after,))

    def test_writer_opening_and_rolls(self):
        startup = "genesis precedes settlement and startup failure withdraws the installed writer"
        birth = "the applied prefix selects genesis only at the installed opening root"
        serving = "the current seat opens expiry only after starting on the replayed tip"
        serial = "a serial roll adopts the generation and reseals the returned batch before admission"
        burst = "a burst drains the outstanding appends and admits retry before adopting a roll"
        for law, original, mutant in (
            (startup, "self.writes().append_genesis(writer_epoch, genesis).await?;", ""),
            (startup, "self.archive_feed(writer_epoch).archive(cut_evidence::BIRTH).await?;", ""),
            (startup, "archive(cut_evidence::BIRTH).await?;", "archive(cut_evidence::BIRTH).await.ok();"),
            (startup, "self.settle_last_restore(writer_epoch).await?;", ""),
            (startup, "if started.is_err() {", "if started.is_ok() {"),
            (birth, "if !unwritten {", "if unwritten {"),
            (birth, "seat_step::at_opening_root(self.database.require_prefix()?.head.0, lease.root.through.0)", "true"),
            (serving, "lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;", ""),
            (serving, "lease.through.0).opens(opened.0)", "lease.through.0).opens(lease.through.0)"),
            (serving, "self.database.start_writer(writer_epoch, serving, restore_time_fence, first).await?;", ""),
            (serial, "self.seat.adopt_generation();", ""),
            (serial, "if send_step::needs_reseal(batch.generation.epoch().0, generation.epoch().0, batch.generation.bytes() == generation.bytes()) {", "if false {"),
            (burst, "retry_step(&ends, rolled, *resent, stage.is_stopped())", "Some(false)"),
            (burst, "if rolled && let Some(seat) = database.db_log.seat()", "if let Some(seat) = database.db_log.seat()"),
            (burst, "unclaimed.push_front((waiters, *batch));", "unclaimed.push_back((waiters, *batch));"),
        ):
            with self.subTest(law=law, original=original):
                self.check_rejected_replacements("boundary-basis", law, original, (mutant,))

    def test_reservation(self):
        self.check_rejected_replacements(
            "staged-publication", "a settled epoch checks the live serving opening and the entire reservation frontier",
            "writer.next, writer.pipeline.in_flight()).then_some(epoch)",
            ("writer.next, 0).then_some(epoch)", "next(state.head)?, writer.pipeline.in_flight()).then_some(epoch)"))

    def test_settlement_checks_the_live_seat_generation(self):
        law = "a settled epoch checks the live serving opening and the entire reservation frontier"
        for original, mutant in (
            ("seat.generation().epoch().0, state.epoch.0", "state.epoch.0, state.epoch.0"),
            ("self.database.require_live_seat()?;\n        Ok(crate::acknowledged::settled", "Ok(crate::acknowledged::settled"),
        ):
            self.check_rejected_replacements("staged-publication", law, original, (mutant,))

    def test_root_publication(self):
        law = "the cut binds both digests even when its publication repeats"
        for before, after in (
            ("image.matches_publication(publish).ok() != Some(true)", "false"),
            ("image.for_publication(base, publish)", "image.for_publication(0, publish)"),
            ("head.with_checkpoint_image(&image,", "head.with_checkpoint_image(head.catalog(),"),
        ):
            self.check_rejected_replacements("boundary-basis", law, before, (after,))

    def test_image_chain(self):
        prepared = "a prepared root uses the matching pending cut and its consumed cursor"
        certification = "certification requires the consumed cursor of the matching cut or the exact head"
        loss = "a loss successor opens the installed parent at its exact cursor and digest"
        for law, before, after in (
            ("the cursor must name this database and never retreat or outrun its head",
             "end.through() >= prior.through()", "true"),
            ("the cursor must name this database and never retreat or outrun its head",
             "end.database().0 != self.transactions.cut().basis.database_id()", "false"),
            ("the cursor must name this database and never retreat or outrun its head",
             "packet::admits(end.through().0, self.head.0, continues)", "true"),
            ("the writer advances its cursor only over acknowledged appends due at this head",
             "packet::Turn::Later => break,", "packet::Turn::Later => self.stand_on(end)?,"),
            ("the writer advances its cursor only over acknowledged appends due at this head",
             "packet::Turn::Due => self.stand_on(end)?,", "packet::Turn::Due => {}"),
            (prepared, "Arc::ptr_eq(&cut.meta, &self.meta)", "true"),
            (prepared, ".cut.as_ref().and_then(|cut| cut.consumed.clone())", ".consumed()"),
            (prepared, "CertifiedRoot::of(root, &self.cut)?", "CertifiedRoot::of(root, &other)?"),
            (prepared, "basis.pending_tip(state) == Some(tip)", "true"),
            (certification, "cut.through() == root_publish.frontier.0", "true"),
            (certification, "cut.map_or_else(|| state.consumed(), |cut| cut.consumed.clone())", "state.consumed()"),
            (certification, "CertifiedRoot::of(root, &end)", "CertifiedRoot::of(root, &other)"),
            ("a certified root takes its database and position from the committed cursor",
             "acknowledges_position(committed.through().0, root.through.0)", "true"),
            (loss, "id.uuid() != database || lost.durable_root(id)", "lost.durable_root(id)"),
            (loss, ".as_ref() != Some(durable)", ".is_none()"),
            (loss, "RootNamed::Object(durable.digest())", "RootNamed::Object(other.digest())"),
            (loss, "if !durable.matches(&image.root)", "if false"),
            (loss, "if parent != RootCut::installed(durable)", "if false"),
            ("the opened cursor is evidence only for its exact position",
             "self.consumed.as_ref().filter(|end| end.through() == at).cloned()", "self.consumed.clone()"),
            ("the opened cursor is evidence only for its exact position",
             "state.consumed = Some(root.cursor().clone());", "state.consumed = None;"),
            ("the writer moves the fold to the verified append before installing the group",
             "state.stand_on_acknowledged(std::slice::from_ref(&self.verified))?;", ""),
            ("the writer moves the fold to the verified append before installing the group",
             "state.read_back(self.tail, exact)?;", "state.read_back(exact, exact)?;"),
            ("the writer moves the fold to the verified append before installing the group",
             "state.index_frame(at, exact)?;", ""),
        ):
            self.check_rejected_replacements("image-chain", law, before, (after,))

    def test_cut_replay(self):
        birth = "only the registered fork birth may open replay at its inherited position"
        self.check_rejected_replacements(
            "boundary-basis", birth, "if entry.fork != self.pending_fork", ("if false",))
        self.check_rejected_replacements(
            "boundary-basis", birth, "control_order::opens_fork(self.root.is_some(), self.head.0, lsn.0)", ("true",))
        self.check_rejected_replacements(
            "boundary-basis", birth, "self.pending_fork = None;", ("",))
        placement = "a boundary cut follows its named end before replay classifies it"
        self.check_rejected_replacements(
            "boundary-basis", placement, "replay_order::following(end.0)", ("Some(end.0)", "replay_order::following(at.0)"))
        self.check_rejected_replacements(
            "boundary-basis", placement, "if next != at.0", ("if next < at.0", "if false"))
        opening = "only an opened cut with a transaction directly above the frontier opens the image"
        self.check_rejected_replacements(
            "boundary-basis", opening, "opened && root.0.checked_add(1) == Some(position.0)",
            ("opened", "root.0.checked_add(1) == Some(position.0)"))
        self.check_rejected_replacements(
            "boundary-basis", opening, " && cut.through_tx().is_some()", ("",))
        fence = "a prepared boundary root uses the matching pending tip and its consumed cursor"
        self.check_rejected_replacements(
            "boundary-basis", fence, "Arc::ptr_eq(&cut.meta, &self.meta)", ("true",))
        self.check_rejected_replacements(
            "boundary-basis", fence, ".cut.as_ref().and_then(|cut| cut.consumed.clone())", (".consumed()",))
        self.check_rejected_replacements(
            "boundary-basis", fence, "CertifiedRoot::of(root, &self.cut)?", ("CertifiedRoot::of(root, &other)?",))
        self.check_rejected_replacements(
            "boundary-basis", fence, "basis.pending_tip(state) == Some(tip)", ("true",))
        self.check_rejected_replacements(
            "boundary-basis", fence, "Standing::Stale => return Ok(None),", ("Standing::Stale => {}",))
        self.check_rejected_replacements(
            "boundary-basis", "the writer freezes the live boundary version",
            ".boundary().section(state.head)", (".boundary().section(state.floor)",))
        checkpoint = "every head checkpoint opens before selecting its cut"
        self.check_rejected_replacements(
            "boundary-basis", checkpoint, "self.open_for_checkpoint(writer_epoch).await?;", ("",))
        self.check_rejected_replacements(
            "boundary-basis", checkpoint, "self.stand_on_a_proof(writer_epoch).await\n", ("Ok(())\n",))
        self.check_rejected_replacements(
            "boundary-basis", "a boundary cut supersedes any pending cut and freezes every row not yet in files",
            "live.boundary().replay(through_tx)", ("Some(live.latest_completed_tx())",))
        label = "the cut replay action controls both the opening and pending state"
        self.check_rejected_replacements(
            "boundary-basis", label, "&cut, lsn, frame_version, self.rooted_through(),",
            ("&cut, lsn, Version(lsn.0), self.rooted_through(),",))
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
            ("the captured writer is locally clear and serving",
             "fn authorized_writer(&self) -> Result<&Speculation> {\n        self.require_locally_clear()?;",
             "fn authorized_writer(&self) -> Result<&Speculation> {"),
            ("unknown settlement cannot publish prepared effects",
             "Landing::Unknown => Err(AppendFailed::Unknown(AttemptError::MayHold(StorageRefusal::Transient)))",
             "Landing::Unknown => Err(AppendFailed::Rolled(Box::new(batch)))"),
            ("unknown settlement cannot publish prepared effects",
             "if self.claim.as_ref().is_some_and(|claim| !claim.holds())", "if false"),
            ("unknown settlement cannot publish prepared effects",
             "CommittedPacket::acknowledged(&verified, records.into_iter()", "CommittedPacket::acknowledged(&verified, records.into_iter().rev()"),
            ("the sending writer and packet authority survive application",
             "self.still_owned(database)?;", ""),
            ("the sending writer and packet authority survive application",
             "Self::withdraw_on_failure(claim.still_owned(self.database), &mut occupant)?", "claim.still_owned(self.database)?"),
            ("the sending writer and packet authority survive application",
             "authorized.confirmed(self.still_owned(database)?)", "authorized.confirmed(previous)"),
            ("the boundary section keeps the physical end and the frozen transaction version",
             "FlushCut::Boundary { end, through_tx }", "FlushCut::Boundary { end: Lsn(0), through_tx }"),
            ("the boundary section keeps the physical end and the frozen transaction version",
             "Some(key) => key.version(),", "Some(_) => None,"),
            ("unsettled cuts defer policy and refuse park",
             "if !self.database.flush_read().settled_for_flush(writer_epoch)? {", "if false {"),
            ("a pending cut resumes only with its consumed cursor before policy is sampled",
             "if cut.consumed.is_some() { FlushStart::Resume }", "if cut.hi.is_some() { FlushStart::Resume }"),
            ("a pending cut resumes only with its consumed cursor before policy is sampled",
             "if let Some(cut) = &state.cut {", "if let Some(cut) = state.cut.as_ref().filter(|cut| cut.hi.is_some()) {"),
            ("only a fresh start appends a cut and it proves the head before sampling",
             "if let FlushStart::Fresh = start {", "if let FlushStart::Resume = start {"),
            ("only a fresh start appends a cut and it proves the head before sampling",
             "self.stand_on_a_proof(writer_epoch).await?;", ""),
            ("only a fresh start appends a cut and it proves the head before sampling",
             "if self.database.require_prefix()?.consumed().is_some()", "if true"),
            ("the sampled prefix supplies the superseding boundary or the completed own version",
             "if state.cut.is_some() {", "if false {"),
            ("the sampled prefix supplies the superseding boundary or the completed own version",
             ".boundary().section(state.head)", ".boundary().section(state.floor)"),
            ("the sampled prefix supplies the superseding boundary or the completed own version",
             "let through_tx = hi.version()", "let through_tx = Some(Version(state.head.0))"),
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
             "cut::own(latest, through_tx, self.cut.is_some())", "cut::own(latest, through_tx, false)"),
            ("own cut replay checks the completed transaction version",
             "let latest = self.transactions.head().live().latest_completed_tx();", "let latest = None;"),
            ("own cuts require the completed head and no pending cut",
             "if version.0 != through.0", "if version.0 < through.0"),
            ("own cuts require the completed head and no pending cut",
             "if pending { return Err(OwnError::Pending); }", ""),
            ("replay bounds the installed root by the requested end",
             "installed_root(log, codec.database_id())", "installed_root(log, another)"),
            ("replay bounds the installed root by the requested end",
             "if !replay_order::admits_checkpoint(through.0, end.0) {\n            return Err(trimmed(",
             "if false {\n            return Err(trimmed("),
            ("the opened image must agree with the installed cursor and expected stream",
             ".image_of_root(codec.database(), &root)", ".image_of_root(codec.database(), &another)"),
            ("the opened image must agree with the installed cursor and expected stream",
             'if state.head != through { return Err(invalid("The image of the installed root',
             'if false { return Err(invalid("The image of the installed root'),
            ("the opened image must agree with the installed cursor and expected stream",
             "stream.check_aligned(state.head, state.version_at(state.head)?)?; }\n        state.consumed",
             "}\n        state.consumed"),
            ("the opened image must agree with the installed cursor and expected stream",
             "state.consumed = Some(root.cursor().clone());", "state.consumed = None;"),
            ("short recovery cannot install", "replay_order::resume(self.head.0, end.0, pending_anchor)",
             "replay_order::Resume::Current"),
            ("a contradicted prefix refuses a replay, and a failed replay puts the writer back and installs nothing",
             "        self.require_locally_clear()?;\n        if end.is_none()", "        if end.is_none()"),
            ("a contradicted prefix refuses a replay, and a failed replay puts the writer back and installs nothing",
             "let error = self.keep_replayed(error);\n                self.seat.phase.reoccupy(occupant);",
             "let error = self.keep_replayed(error);"),
            ("first prefetch and repair consume the write read plan",
             "let mut keys = dispatch_read_keys(&self.head, &kernel, authority)?;", "let mut keys = BTreeSet::new();"),
            ("selection requests both change evidence and ordinary seeks",
             "GuardRows::Seek(None) => keys.extend(sought_keys(predicate, meta.visibility(&predicate.table.table_ref()))),",
             "GuardRows::Seek(None) => {},"),
            ("a retained adapter request bypasses fresh judgment",
             "request.validate_canonical()?;", ""),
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
            "rtdb_history::Entry::new(sections)",
            ("Ok(Entry { epoch: successor, record: Record::Beacon, sections })",))
        self.check_rejected_replacements(
            "native-decisions", "a record that names stored objects cannot be sealed without a writer",
            "    pub(super) fn files(", ("    pub(in crate::pipeline) fn files(",))
