//! Serializes the Home and Control append groups and settles their acknowledgements.

use super::*;
use crate::owner::port::{hold_gate_releases, is_hold_gate_refusal};
use rtdb_history::frame_header::TenancyCommitment;

impl Home {
    pub(super) async fn submit_ordered(&self, batch: FrameBatch, fence_read: Option<FenceRead>) -> Result<Option<Bound>> {
        if batch.shard != ShardId::HOME {
            return Err(stale("A shard other than home appends to its own database, never to home's log"));
        }
        let (reply, answer) = oneshot::channel();
        let lead = {
            let mut state = self.lock();
            state.queue.push(Queued { batch, reply, on_behalf: false, fence_read });
            !std::mem::replace(&mut state.appending, true)
        };
        if lead {
            self.lead().await;
        }
        answer.await.map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home dropped a submission it queued"))?
    }

    /// Drains Home and Control groups through the same physical appender.
    pub(super) async fn lead(&self) {
        enum Round {
            Home(Vec<Queued>),
            Control(Vec<control::Requested>),
        }
        let mut control_just_ran = false;
        loop {
            // R87 X.37.3, SL′: an append made on a holder's behalf whose outcome is unknown is settled by this seat's own
            // recovery before anything more is appended, so the installed end it answers is that append's own.
            let unknown = !self.lock().unknown_behalf.is_empty();
            if unknown && !self.settle_unknown().await {
                let mut state = self.lock();
                state.appending = false;
                self.idle.notify_waiters();
                return;
            }
            let round = {
                let mut state = self.lock();
                if (!control_just_ran || state.queue.is_empty()) && state.control_ready() {
                    Round::Control(state.take_controls())
                } else if !state.queue.is_empty() {
                    let queued = if self.log.gates_family_holds() {
                        state.queue.drain(..1).collect()
                    } else {
                        take_group(&mut state.queue)
                    };
                    Round::Home(queued)
                } else {
                    state.appending = false;
                    self.idle.notify_waiters();
                    return;
                }
            };
            control_just_ran = match round {
                Round::Home(queued) => {
                    self.append_group(queued).await;
                    false
                }
                Round::Control(queued) => {
                    self.append_control_round(queued).await;
                    true
                }
            };
        }
    }

    /// Checks each queued batch in arrival order, appends every accepted frame as one group in version order, and
    /// answers each batch. Home's own batch that lies above a begun global record outside the group is deferred.
    // Boxed: `lead` spawns itself through here, and the boxed future's `Send` breaks the cycle in that proof.
    fn append_group(&self, queued: Vec<Queued>) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
        let mut accepted = Vec::with_capacity(queued.len());
        // Whether each accepted batch is one home appends on its shard's behalf (SHARD-v1 §6.8).
        let mut behalf: Vec<bool> = Vec::with_capacity(queued.len());
        let mut frames = Vec::new();
        let mut resumed = false;
        // Whether an ending home appends on a participant's behalf was refused and is retried in the next group.
        let mut retry = false;
        // Read once before the group is checked, right before its append, as today's append reads it (SHARD-v1 §5).
        let lower = self.log.witnessed_lower();
        let fence = self.log.census_fence().await;
        {
            let mut state = self.lock();
            if let Ok(Some(fence)) = fence {
                state.commit_ts = state.commit_ts.max(fence);
            }
            // The versions of home's stream this group settles: a begun record among them does not defer the rest.
            let in_group: BTreeSet<Version> = queued.iter().filter(|queued| queued.batch.shard == ShardId::HOME)
                .flat_map(|queued| queued.batch.frames.iter().map(|frame| frame.version).chain(queued.batch.released.iter().copied()))
                .collect();
            // The placement map as the group's own `Place` records leave it, which later batches of the group are
            // checked against, so a fenced epoch's frame queued after its fence is refused.
            let grouped_fence_edit = queued.iter().any(|queued| queued.fence_read.is_some())
                && queued.iter().flat_map(|queued| &queued.batch.frames).any(|frame| {
                    frame.sections.section(<rtdb_fold_persisted::history::FenceEdits as rtdb_value::schema::Schema>::NAME).is_some()
                });
            let mut group_meta: Option<DbHead> = None;
            for Queued { batch, reply, on_behalf, fence_read } in queued {
                if batch.shard == ShardId::HOME
                    && let (Some(first), Some(last)) = (batch.frames.first(), batch.frames.last())
                {
                    debug_assert!(first.version >= last.version || state.begun.range(first.version..last.version).next().is_none());
                }
                if batch.shard == ShardId::HOME
                    && let Some(first) = batch.frames.first()
                    && state.outstanding.get(&ShardId::HOME).is_some_and(|outstanding| {
                        outstanding.range(..first.version).any(|version| !in_group.contains(version))
                    })
                {
                    state.deferred.push(Queued { batch, reply, on_behalf, fence_read });
                    continue;
                }
                let fence_verdict = match &fence {
                    Ok(Some(fence)) if !on_behalf && batch.frames.iter().any(|frame| {
                        rtdb_writer::writer::record_min_commit_ts(&frame.record, &frame.sections).is_some_and(|ts| ts < *fence)
                    }) => Err(stale("The census read fence advanced past the grant's commit time")),
                    Ok(_) => Ok(()),
                    Err(error) => Err(error.clone()),
                };
                let verdict = fence_verdict
                    .and_then(|()| state.admit_fence_enrollment(&batch, fence_read, grouped_fence_edit))
                    .and_then(|()| Self::admit_batch(&state, group_meta.as_ref().unwrap_or(&state.meta), &batch))
                    .and_then(|()| Self::admit_home_tenancy(
                        group_meta.as_ref().unwrap_or(&state.meta), state.fences.incarnation_marker(), &batch,
                    ))
                    .and_then(|()| admit_terms(&batch, lower))
                    // The cross-shard records (SHARD-v2 §4): a writer appends only its coordinator's `Xact`.
                    .and_then(|()| if on_behalf {
                        Ok(())
                    } else {
                        batch.frames.iter().try_for_each(|frame| state.xacts.admit(batch.shard, batch.epoch, frame.version, &frame.record))
                    });
                if let Err(error) = verdict {
                    // A refusal is definite: nothing of the batch is appended, now or later, so its versions are
                    // holes at once and `last_grant` and completeness (V5) go on past them. R87 X.19, SL′: a reserved
                    // `Held` or terminal home owed under its holder's current epoch is the exception: its slot stays
                    // outstanding and it is owed again at it, so the holder is never left held.
                    let mut refused: Vec<Version> = if on_behalf {
                        let (released, again) = state.refuse_owed(&batch);
                        retry |= again;
                        released
                    } else {
                        batch.frames.iter().map(|frame| frame.version).collect()
                    };
                    refused.extend(batch.released.iter().copied());
                    if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                        for version in &refused {
                            outstanding.remove(version);
                        }
                    }
                    if batch.shard == ShardId::HOME {
                        state.settle_home(refused);
                        resumed = true;
                    }
                    drop(reply.send(Err(error)));
                    continue;
                }
                if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                    for version in &batch.released {
                        outstanding.remove(version);
                    }
                }
                if batch.shard == ShardId::HOME {
                    state.settle_home(batch.released.iter().copied());
                    resumed |= !batch.released.is_empty();
                    for frame in &batch.frames {
                        if let Record::Shard(place @ (ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. })) = &frame.record {
                            let meta = group_meta.as_ref().unwrap_or(&state.meta);
                            if let Ok(next) = meta.fold_shard_record(place, frame.version.0) {
                                group_meta = Some(next);
                            }
                        }
                    }
                }
                if batch.frames.is_empty() {
                    drop(reply.send(Ok(None)));
                    continue;
                }
                let index = accepted.len();
                for frame in &batch.frames {
                    frames.push((frame.version, index, frame.record.clone(), frame.sections.clone(), frame.expiries.clone(), frame.guarded.clone(), frame.placed_tables.clone(), frame.hold_mask.clone(), frame.time));
                }
                accepted.push((batch, reply));
                behalf.push(on_behalf);
            }
            // A refused ending is owed again under its participant's epoch then, and goes in the leader's next group
            // rather than waiting for the next landing, release or grant (SHARD-v1 §6.3 step 6).
            if retry {
                self.queue_due(&mut state);
            }
        }
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if frames.is_empty() {
            self.resume_deferred(resumed);
            return;
        }
        frames.sort_by_key(|(version, ..)| *version);
        let first = self.log.next();
        let logged = frames.iter().enumerate().map(|(offset, (version, index, record, sections, expiries, guarded, _, hold_mask, time))| {
            let at = Lsn(first.0 + offset as u64);
            let (batch, _) = &accepted[*index];
            // Home's own decisions carry their automatic-expiry delta to the append that holds them (SHARD-v2 R69).
            coordinates(batch, *version, at).map(|coordinates| LoggedFrame {
                coordinates, record: record.clone(), sections: sections.clone(), expiries: expiries.clone(), guarded: guarded.clone(),
                tenancy: None, hold_mask: hold_mask.clone(), time: *time,
            })
        }).collect::<Result<Vec<_>>>();
        let appended = match logged {
            Ok(logged) => self.append_versioned(logged).await,
            Err(error) => Err(error),
        };
        let HomeAppended { seal, upper } = match appended {
            Ok(appended) => appended,
            Err(error) if is_hold_gate_refusal(&error) => {
                let mut state = self.lock();
                for (batch, reply) in accepted {
                    let release = hold_gate_releases(&batch);
                    if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                        for version in &release {
                            outstanding.remove(version);
                        }
                    }
                    if batch.shard == ShardId::HOME {
                        resumed |= state.settle_home(release);
                    }
                    drop(reply.send(Err(error.clone())));
                }
                drop(state);
                self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                self.resume_deferred(resumed);
                return;
            }
            Err(error) => {
                // Nothing of the group is known appended, and any of it may be: every batch learns the outcome is
                // unknown, and each stream goes on above the group's versions so no later frame lands below one.
                let mut lost = false;
                {
                    let mut state = self.lock();
                    // Each stream's head before the group: where home reads its own lost frame back from.
                    let before: BTreeMap<ShardId, Version> = accepted.iter()
                        .map(|(batch, _)| (batch.shard, state.streams.get(&batch.shard).copied().unwrap_or(Version(0)))).collect();
                    // R87 X.37.3, SL′: a frame appended on a holder's behalf keeps its slot outstanding and its holder
                    // held, owed nothing again, until this seat's own recovery settles it ([`Home::settle_unknown`]), at
                    // the lead's next turn. Home never reads the holder's stream back.
                    for (index, (batch, _)) in accepted.iter().enumerate().filter(|(index, _)| behalf[*index]) {
                        let lsns = frames.iter().enumerate().filter(|(_, frame)| frame.1 == index)
                            .map(|(offset, _)| Lsn(first.0 + offset as u64)).collect();
                        state.unknown_behalf.push(UnknownBehalf { batch: batch.clone(), lsns });
                    }
                    for (version, index, record, sections, _, _, placed_tables, _, _) in &frames {
                        if behalf[*index] {
                            continue;
                        }
                        let shard = accepted[*index].0.shard;
                        let last = state.streams.entry(shard).or_insert(*version);
                        *last = (*last).max(*version);
                        state.appended = state.appended.max(*version);
                        if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                            outstanding.remove(version);
                        }
                        if shard == ShardId::HOME {
                            // V6: an armed frame may have landed, so it keeps the gate shut until home reads it back
                            // ([`Home::recover_lost`]); a frame that gates nothing settles at once.
                            if state.armed.contains(version) || placed_tables.is_some()
                                || super::resume::has_home_tenancy_edits(record, sections)
                            {
                                let after = before.get(&shard).copied().unwrap_or(Version(0));
                                state.lost_globals.insert(*version, LostGlobal { after, placed_tables: placed_tables.clone() });
                                lost = true;
                            }
                            resumed |= state.settle_begun([*version]);
                        }
                    }
                }
                for (_, reply) in accepted {
                    drop(reply.send(Err(error.clone())));
                }
                self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                self.resume_deferred(resumed);
                // A lost ending holds its participant until home learns whether it landed, without waiting for a
                // reseat: once no append runs, home recovers it as a shard writer recovers a lost append.
                if lost
                    && let Some(home) = self.this.upgrade()
                    && let Ok(runtime) = tokio::runtime::Handle::try_current()
                {
                    drop(runtime.spawn(async move { home.recover_lost().await }));
                }
                return;
            }
        };
        let mut bounds: Vec<Option<Bound>> = vec![None; accepted.len()];
        let mut committed_globals = false;
        let mut pushed = false;
        // The `Place` versions each shard of stage 1 adopted in this group, which home records once they are durable
        // (SHARD-v2 R63).
        let mut adopted: Vec<(ShardId, Version)> = Vec::new();
        {
            let mut state = self.lock();
            let armed_before = state.armed.len();
            for (offset, (version, index, record, sections, _, _, placed_tables, _, _)) in frames.into_iter().enumerate() {
                let lsn = Lsn(first.0 + offset as u64);
                let shard = accepted[index].0.shard;
                state.appended = state.appended.max(version);
                state.streams.insert(shard, version);
                resumed |= state.passed(shard, version);
                if shard == ShardId::HOME {
                    resumed = true;
                    let armed = state.armed.contains(&version);
                    resumed |= state.settle_home([version]);
                    state.fold_placed_tables(global::placement_version(version, &record), placed_tables);
                    committed_globals |= state.fold_home_meta(version, lsn, &record, &sections);
                    let ships = ships_to_shards(&record, &sections);
                    committed_globals |= armed || ships;
                    if ships {
                        state.globals.push(GlobalRecord { version, record: record.clone(), sections: sections.clone() });
                    }
                    // SHARD-v2 A13: a raise is pushed to every shard at once, so an idle shard folds it and acknowledges.
                    pushed |= ships && (floor_raised(&sections)
                        || matches!(&record, Record::Shard(ShardRecord::FlushedPlace { .. } | ShardRecord::AdoptedRoots { .. })));
                }
                // A cross-shard record (SHARD-v2 §4) wakes whoever waits on its transaction: a participant's grant on
                // its copy, a gating global on every `Xact` below it.
                if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. }) = &record {
                    state.land_xact(shard, &record);
                    committed_globals = true;
                }
                pushed |= behalf[index];
                if shard != ShardId::HOME && let Record::Shard(ShardRecord::Adopted { place, .. } | ShardRecord::AdoptedRoots { place, .. }) = &record {
                    adopted.push((shard, Version(*place)));
                }
                state.forwarded.entry(shard).or_default().push(CommittedFrame { version, lsn, record, sections });
                bounds[index] = Some(Bound { lsn, seal, through: version, upper });
            }
            // A hole of home's below one of its frames that may have held a global record opens the gate too.
            committed_globals |= state.armed.len() != armed_before || state.armed.in_gap();
            // What this group landed may be what an owed frame waited on; the leader drains it with the next group.
            self.queue_due(&mut state);
        }
        if committed_globals {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
            self.roots_due.notify_one();
        }
        if pushed {
            self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        }
        for ((_, reply), bound) in accepted.into_iter().zip(bounds) {
            drop(reply.send(Ok(bound)));
        }
        if let Some(home) = self.this.upgrade() {
            for (shard, place) in adopted {
                home.adopted_places_landed(shard, vec![place]);
            }
        }
        self.resume_deferred(resumed);
    })
    }

    /// SL′: a Logkeeper batch is atomic. If the physical append was split, its recovered end
    /// can select a prefix of complete batches. Retry only the suffix, beginning at E + 1.
    pub(super) async fn append_versioned(&self, mut frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let start = self.log.next();
        self.stage_single_log_tenancy(start, &mut frames)?;
        loop {
            let first = self.log.next();
            let last = Lsn(first.0 + frames.len() as u64 - 1);
            match self.log.append(frames.clone()).await {
                Ok(appended) => return Ok(appended),
                Err(error) if is_hold_gate_refusal(&error) => {
                    return Err(if first == start { error } else {
                        Anomaly::from_code(rtdb_writer::errors::WRITE_OUTCOME_UNKNOWN,
                            "A family hold stopped the remaining frames after a recovered append prefix")
                    });
                }
                Err(error) => {
                    let Some(recovered) = self.log.recover_append(first).await? else { return Err(error) };
                    if recovered.end >= last {
                        return recovered.appended.ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The recovered append has no seal"));
                    }
                    let landed = recovered.end.0.saturating_add(1).saturating_sub(first.0) as usize;
                    frames.drain(..landed);
                }
            }
        }
    }

    /// Sample each Home frame after its own effect, before an append or any retry consumes the group.
    fn stage_single_log_tenancy(&self, first: Lsn, frames: &mut [LoggedFrame]) -> Result<()> {
        let (mut meta, mut marker) = {
            let state = self.lock();
            if state.meta.shard_placement().mark_fold_state().placed_from() != 0 {
                return Ok(());
            }
            (state.meta.clone(), state.fences.incarnation_marker())
        };
        for (offset, frame) in frames.iter_mut().enumerate() {
            if frame.coordinates.stream != FrameStream::Home {
                continue;
            }
            if matches!(frame.record, Record::Shard(ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. })) {
                break;
            }
            let version = frame.version(Lsn(first.0 + offset as u64))?;
            meta = super::admit_lazy_schemas(meta, &frame.sections)?;
            if let Some((at, edits)) = super::home_tenancy_edits(version, &frame.record, &frame.sections)? {
                meta = meta.fold_home_tenancy_at(at, marker, &edits)?;
            }
            if let Some(restored) = super::restored_section(&frame.sections)? {
                meta = meta.rewind_home_tenancy(version, restored.position)?;
                marker = version;
            }
            frame.tenancy = Some(TenancyCommitment { tree: meta.tenancy_tree(), incarnation_marker: marker });
        }
        Ok(())
    }

    /// Requeues home's deferred submissions once a begun global record they waited on was appended or released; the
    /// leader drains them with the next group.
    fn resume_deferred(&self, resumed: bool) {
        if resumed {
            self.lock().requeue_deferred();
        }
    }

    /// V9 and V1: a batch is appended only while its epochs are current under `meta`, every frame holds a version its
    /// shard was granted and has not written, in version order, and above the last version appended for its stream.
    /// Another stream's versions do not bound it. A batch of an older home epoch is a frame the old home granted: it is
    /// admitted only where it survives the failover (SHARD-v2 §7, `home/failover.rs`).
    pub(super) fn admit_batch(state: &HomeState, meta: &DbHead, batch: &FrameBatch) -> Result<()> {
        if batch.home_epoch != state.sequencer.home_epoch() {
            return state.admit_granted_before(meta, batch);
        }
        if !Self::current(state, meta, batch.shard, batch.epoch, batch.home_epoch) {
            return Err(stale("The frame's shard epoch or home epoch is no longer current"));
        }
        let pending = meta.shard_placement().flushed_places().find(|(_, receiver, _)| *receiver == batch.shard);
        for frame in &batch.frames {
            if let Record::Shard(ShardRecord::AdoptedRoots { place, givers }) = &frame.record {
                meta.shard_placement().require_flushed_place(Version(*place), batch.shard, givers)?;
                if batch.frames.len() != 1 || frame.version.0 <= *place {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "A closing Place takes one Adopted above it"));
                }
            } else if pending.is_some() && (batch.shard != ShardId::HOME
                || !matches!(&frame.record, Record::Shard(ShardRecord::Adoption { .. })))
            {
                return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The receiving owner must append its adoption first"));
            }
        }
        let outstanding = state.outstanding.get(&batch.shard);
        let mut previous = state.streams.get(&batch.shard).copied();
        for frame in &batch.frames {
            if matches!(&frame.record, Record::Shard(record) if record.is_control_entry()) {
                return Err(stale("A Control record cannot append in a Home batch"));
            }
            if previous.is_some_and(|previous| frame.version <= previous) {
                return Err(stale("The frame's version is not above the last one appended for its stream"));
            }
            previous = Some(frame.version);
            if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {
                return Err(stale("The frame's version was not granted to its shard, or was released"));
            }
        }
        Ok(())
    }

    fn admit_home_tenancy(meta: &DbHead, marker: Version, batch: &FrameBatch) -> Result<()> {
        if batch.shard != ShardId::HOME {
            return Ok(());
        }
        let mut prefix = meta.clone();
        for frame in &batch.frames {
            if let Some((at, edits)) = super::home_tenancy_edits(frame.version, &frame.record, &frame.sections)? {
                prefix = super::admit_lazy_schemas(prefix, &frame.sections)?.fold_home_tenancy_at(at, marker, &edits)?;
            }
        }
        Ok(())
    }
}
