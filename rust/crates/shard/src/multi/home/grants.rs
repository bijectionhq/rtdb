//! Admission and settlement of version and time grants at Home.

use super::*;

impl HomeState {
    fn require_unheld(&self, shard: ShardId) -> Result<()> {
        if let Some(v) = self.xacts.held_behind(shard) {
            return Err(Anomaly::from_code(crate::errors::HELD_BEHIND, "An Xact holds this owner's next grant")
                .with_context("version", v.0.into()));
        }
        Ok(())
    }
}

impl Home {
    /// Whether `(shard, epoch)` and `home_epoch` are current (V9) under the placement map of `meta`.
    pub(super) fn current(state: &HomeState, meta: &DbHead, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> bool {
        let home = state.sequencer.home_epoch();
        home_epoch == home && if shard == ShardId::HOME {
            epoch == home.0
        } else {
            meta.shard_placement().epoch(shard) == Some(epoch)
        }
    }

    /// Checks one placed take through its last holder terminal before Home can take any of it.
    pub(super) fn prepare_reserved_xact_take(
        &self, state: &mut HomeState, coordinator: Seat, joined: &[GrantRequest], decision: GrantRequest,
        holders: &BTreeMap<ShardId, u64>,
    ) -> Result<crate::multi::xacts::take::PreparedXactTake> {
        use crate::multi::xacts::take::{PreparedXactTake, XactTakePlan};

        state.park_mark.admit_grant()?;
        let epoch = state.sequencer.home_epoch();
        for (shard, seat_epoch) in std::iter::once((coordinator.shard, coordinator.epoch))
            .chain(holders.iter().map(|(&shard, &epoch)| (shard, epoch)))
        {
            if !Self::current(state, &state.meta, shard, seat_epoch, epoch)
                || state.meta.shard_placement().has_fence_intent(shard, seat_epoch)
            {
                return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                    "An Xact slot needs a current owner epoch that Home has not barred"));
            }
            if shard != coordinator.shard && state.intake_closed(shard) {
                return Err(Anomaly::from_code(crate::errors::TAKE_DEFERRED,
                    "An Xact holder is quiescing or resting").with_context("shard", shard.0.into()));
            }
        }
        state.require_unheld(coordinator.shard)?;
        let after = Predecessor { next_lsn: self.log.next(), time: state.previous };
        let take = match PreparedXactTake::plan(&state.sequencer, self.stream, after, &state.armed, coordinator, joined, decision, holders)? {
            XactTakePlan::Ready(take) => take,
            XactTakePlan::ParkedOn(shard) => return Err(Anomaly::from_code(crate::errors::TAKE_DEFERRED,
                "An armed global gates an Xact slot").with_context("shard", shard.0.into())),
        };
        let holders: Vec<_> = holders.keys().copied().collect();
        let issued = state.issued_shards(coordinator.shard, &holders);
        if !issued.is_empty() {
            if let Err(error) = self.check_lease_through(state, take.last, take.last_time.unwrap_or(Timestamp::MIN)) {
                if own::is_lease_due(&error) {
                    state.want_issued(&issued, take.last);
                }
                return Err(error);
            }
            self.check_issued(state, &issued, take.last)?;
        }
        Ok(take)
    }

    /// R87 X.19, X1-S: takes one prepared placed `Xact` take at once, so no other shard is granted any of its versions (V1):
    /// the coordinator's joined writes and framed decision, and each holder's hold and terminal slots, every one timed on the
    /// one version line. Each holder's slots are outstanding versions of its stream from here on, until its `Held` and
    /// terminal land or a fence or release frees them.
    pub(super) fn take_reserved_xact(
        &self, state: &mut HomeState, coordinator: Seat, joined: &[GrantRequest], decision: GrantRequest,
        holders: &BTreeMap<ShardId, u64>,
    ) -> Result<(Vec<rtdb_writer::sequencer::Grant>, BTreeMap<ShardId, crate::multi::xacts::take::TimedHolderSlots>)> {
        let take = self.prepare_reserved_xact_take(state, coordinator, joined, decision, holders)?;
        // One round of the sequencer, as in `take`: it shortens the gap after the last gate window.
        let in_gap = state.armed.in_gap();
        Armed::tick(&mut state.armed);
        if in_gap {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        state.sequencer.took(take.last);
        if let Some(time) = take.last_time {
            state.previous = Some(time);
        }
        for grant in &take.coordinator {
            if let Ok(time) = grant.time {
                state.times.grant(grant.version, time);
            }
        }
        if let Some(last) = take.coordinator.iter().map(|grant| grant.last()).max() {
            state.grant_bounds.note(coordinator.shard, last);
        }
        state.outstanding.entry(coordinator.shard).or_default()
            .extend(take.coordinator.iter().map(|grant| grant.terminal.unwrap_or(grant.version)));
        for (&holder, slots) in &take.holders {
            state.times.grant(slots.versions.held_at, slots.held_time);
            state.times.grant(slots.versions.terminal_at, slots.terminal_time);
            state.grant_bounds.note(holder, slots.versions.terminal_at);
            let outstanding = state.outstanding.entry(holder).or_default();
            outstanding.insert(slots.versions.held_at);
            outstanding.insert(slots.versions.terminal_at);
        }
        Ok((take.coordinator, take.holders))
    }

    /// Grants `asks` to `seat` and takes the grant at once, so no other shard is granted the same versions (V1).
    /// A grant that assigns no time (a control record's) leaves the database-wide predecessor where it was. `named` are the
    /// shards other than the seat at which the versions owe or receive a record (a transaction's participants, a `Place`'s
    /// receiver): each writing its own log, as the seat, takes nothing above its durable issued bound (SHARD-v2 R60 §1 F1).
    pub(super) fn take(&self, state: &mut HomeState, seat: Seat, gate: GlobalGate, asks: &[GrantRequest], timed: bool, named: &[ShardId])
        -> Result<Vec<rtdb_writer::sequencer::Grant>>
    {
        state.park_mark.admit_grant()?;
        if state.meta.shard_placement().has_fence_intent(seat.shard, seat.epoch) {
            return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                "Home has durably barred this owner epoch before a Keeper seal"));
        }
        let after = Predecessor { next_lsn: self.log.next(), time: state.previous };
        let grants = state.sequencer.grant_to(seat, self.stream, after, gate, asks)?;
        // One round of the sequencer: it shortens the gap after the last gate window, whose waiting global wakes on it.
        let in_gap = state.armed.in_gap();
        state.armed.tick();
        if in_gap {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        // V7: a shard writing its own log takes nothing past home's version lease.
        let issued = state.issued_shards(seat.shard, named);
        let last = grants.iter().map(|grant| grant.last()).max();
        if state.meta.shard_placement().stream_of(seat.shard).is_some()
            && let Err(error) = self.check_lease(state, &grants)
        {
            // R60 F1: the renewal that unblocks the take raises its shards' issued bounds with the lease it carries.
            if let Some(last) = last.filter(|_| own::is_lease_due(&error)) {
                state.want_issued(&issued, last);
            }
            return Err(error);
        }
        // R60 F1: nor past the durable issued bound of a shard writing its own log that the versions name.
        if let Some(last) = last {
            self.check_issued(state, &issued, last)?;
        }
        if let Some(last) = grants.last() {
            state.sequencer.took(last.last());
        }
        if let Some(time) = grants.iter().rev().find_map(|grant| grant.time.ok()).filter(|_| timed) {
            state.previous = Some(time);
        }
        // The one version line's time at each timed grant: what a pinned cut reads at, whichever owners it touches.
        if timed {
            for grant in &grants {
                if let Some(time) = grant.time.ok() {
                    state.times.grant(grant.version, time);
                }
            }
        }
        if let Some(last) = last {
            state.grant_bounds.note(seat.shard, last);
        }
        // A framed grant records its decision at the terminal. Its serialization point has no separate frame.
        let outstanding = state.outstanding.entry(seat.shard).or_default();
        for grant in &grants {
            outstanding.insert(grant.terminal.unwrap_or(grant.version));
        }
        Ok(grants)
    }

    /// Releases versions `shard` was granted and leaves unwritten; a released global version opens the gate, and a
    /// released begun record lets home's deferred submissions go on.
    pub(super) fn release(self: &Arc<Self>, shard: ShardId, versions: &[Version]) {
        let (opened, lead) = {
            let mut state = self.lock();
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                for version in versions {
                    outstanding.remove(version);
                }
            }
            let before = state.armed.len();
            let resumed = shard == ShardId::HOME && !versions.is_empty();
            if resumed { state.settle_home(versions.iter().copied()); }
            let opened = state.armed.len() != before || state.armed.in_gap();
            let mut lead = false;
            if resumed && !state.deferred.is_empty() {
                state.requeue_deferred();
                lead = !std::mem::replace(&mut state.appending, true);
            }
            // A released version may be the last one a cross-shard participant's owed frame waited on.
            if self.queue_due(&mut state) {
                lead |= !std::mem::replace(&mut state.appending, true);
            }
            if state.control_ready() {
                lead |= !std::mem::replace(&mut state.appending, true);
            }
            (opened, lead)
        };
        if opened || shard == ShardId::HOME && !versions.is_empty() {
            self.idle.notify_waiters();
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        if lead {
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => {
                    let home = Arc::clone(self);
                    drop(runtime.spawn(async move { home.lead().await }));
                }
                // With no runtime to drain it, the queue waits for the next submission, which leads.
                Err(_) => self.lock().appending = false,
            }
        }
    }

    pub(crate) fn grant_vector(&self, epoch: WriterEpoch, seen: u64) -> Option<crate::GrantVector> {
        let state = self.lock();
        if state.meta.shard_placement().mark_fold_state().placed_from() == 0 {
            return None;
        }
        let home_epoch = state.sequencer.home_epoch();
        let top = state.sequencer.last();
        let seen = if epoch == home_epoch { seen } else { 0 };
        Some(state.grant_bounds.update(home_epoch, seen, top, state.times.at(top)))
    }

    /// Grants `ask`'s batch ([`OwnerPort::grant`]). For a shard writing its own log (`own`, stage 2) it answers `None`
    /// rather than wait while home owes that shard a frame its own writer appends (§6.8, V7's beacon): the shard's
    /// port appends it and asks again, since a participant's grant may wait on its own ending.
    pub(crate) async fn grant_for(&self, ask: GrantAsk, own: bool) -> Result<Option<Granted>> {
        // R79 §3.1: the tenure opens before its first grant to an owner other than home, and a resumed home's first grant.
        self.open_tenure(ask.shard != ShardId::HOME).await?;
        let fallback = ask.asks.iter().map(|ask| ask.floor).max().unwrap_or(Timestamp::MIN);
        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;
        let mut committed = self.globals_committed.subscribe();
        loop {
            'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                state.require_global_copy_folded(ask.shard, ask.applied_through)?;
                if own && Self::owes_frames(&state, ask.shard) {
                    return Ok(None);
                }
                // SHARD-v2 R60 A1, L1: no client commit, home's own included, while a restore or a declared loss pauses writes.
                state.check_not_restoring()?;
                // SHARD-v2 §7 step 4: a resumed home grants nothing until every shard registered its epoch or was failed over.
                if state.registry.holds() {
                    break 'step;
                }
                if state.drains.flushing_giver(ask.shard)
                    || state.meta.shard_placement().flushed_places().any(|(_, _, givers)| givers.iter().any(|giver| giver.shard == ask.shard))
                {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The giver is flushing its closing Place"));
                }
                let handoff = state.meta.shard_placement().flushed_places()
                    .find(|(_, receiver, _)| *receiver == ask.shard).map(|(place, _, _)| place);
                if handoff != ask.adopt_place
                    || ask.adopt_place.is_some_and(|place| ask.globals_through < place
                        || ask.asks.len() != 1 || ask.asks[0].global)
                {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING,
                        "The pending closing Place only grants its receiver's adoption"));
                }
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.oldest_for(ask.shard) }
                };
                // V6′: home's global asks wait for a gate window to open; a grant to another shard waits on the
                // uncommitted globals that concern it.
                let windowed = ask.shard == ShardId::HOME && ask.asks.iter().any(|ask| ask.global) && !state.window_may_open();
                state.require_unheld(ask.shard)?;
                if !windowed && !state.armed.gates(ask.shard) {
                    let commit_ts = witnessed.max(witnessed_lo).max(state.commit_ts);
                    let requests = ask.asks.iter().map(|ask| GrantRequest {
                        floor: ask.floor.max(commit_ts),
                        time: ask.time, window: ask.window, slots: Slots::One,
                    }).collect::<Vec<_>>();
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let grants = match self.take(&mut state, seat, gate, &requests, true, &[]) {
                        Ok(grants) => grants,
                        // V7: the lease is being renewed; its landing wakes the wait below.
                        Err(error) if own::is_lease_due(&error) => break 'step,
                        Err(error) => return Err(error),
                    };
                    if ask.shard == ShardId::HOME {
                        for (grant, ask) in grants.iter().zip(&ask.asks) {
                            if ask.global {
                                // A global write's effects take hold when it commits: the gate stays shut through its version.
                                state.armed.insert(grant.version, Reach::Visible);
                            }
                        }
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    // A global record stays until every placed shard other than home has applied it; with none,
                    // nothing is left to ship it to.
                    let oldest = state.meta.shard_placement().shards()
                        .map(|shard| state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))
                        .min().unwrap_or(state.appended);
                    state.globals.retain(|global| global.version > oldest);
                    state.commit_ts = commit_ts;
                    let grants = grants.into_iter().map(|grant| ShardGrant {
                        version: grant.version, terminal: grant.terminal, time: grant.time, fit: grant.fit,
                        commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,
                        fence_enrollment: state.fences.grant(),
                    }).collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    return Ok(Some(Granted { grants, globals, stream, erased_through: state.erased_through, vector: None, holders: BTreeMap::new() }));
                }
            }
            // V6: wait for the applicable global or version lease, then recheck the hold and the gate.
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a grant waited on a global record"));
            }
        }
    }

    /// Grants a cross-shard transaction `(v, v + 1)` and opens it at `v` ([`ShardPort::grant_xact`], SHARD-v2 §4 X1):
    /// each predicted participant is held until it acknowledges, and anything it is granted above `v` waits for its
    /// copy. `own` as for [`Home::grant_for`].
    pub(crate) async fn grant_xact_for(&self, ask: XactAsk, own: bool) -> Result<Option<Granted>> {
        if ask.ask.global {
            return self.commit_global(GlobalPlan::new(ask)?).await.map(Some);
        }
        match self.grant_xact_progress(ask, own, None).await? {
            Some(crate::EraseGrant::Framed(granted)) => Ok(Some(granted)),
            None => Ok(None),
            Some(crate::EraseGrant::Deferred { .. }) => unreachable!("an ordinary Xact names no erase turn"),
        }
    }

    pub(crate) async fn grant_erase_xact_for(&self, ask: crate::EraseXactAsk, own: bool) -> Result<Option<crate::EraseGrant>> {
        self.grant_xact_progress(ask.xact.clone(), own, Some(ask)).await
    }

    pub(super) async fn grant_xact_progress(
        &self, ask: XactAsk, own: bool, erase: Option<crate::EraseXactAsk>,
    ) -> Result<Option<crate::EraseGrant>> {
        use crate::{EraseDeferred, EraseGrant, EraseTurnAnswer};
        if !ask.participants.contains(&ask.shard) || !ask.participants.is_disjoint(&ask.guards) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "An Xact names its coordinator and classifies each owner once"));
        }
        if let Some(erase) = &erase {
            if erase.run.coordinator != ask.shard || erase.units.is_empty()
                || erase.frozen.is_some() != ask.scoped.is_some()
                || ask.scoped.as_ref().is_some_and(|scope| scope.scope.plan != erase.run.plan || scope.scope.units != erase.units)
                || erase.frozen.is_some_and(|frozen| (frozen.attempt.coordinator, frozen.attempt.epoch) != (ask.shard, ask.epoch))
            {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A ticketed Xact must name its own coordinator, plan and units"));
            }
        } else if ask.scoped.is_some() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A scoped erase needs a Home turn"));
        }
        if erase.is_some() && ask.ask.global {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "An erase stays on its scoped ordering path"));
        }
        // R79 §3.1: a cross-shard transaction names owners other than home, so the tenure opens before it.
        self.open_tenure(true).await?;
        let fallback = ask.joined.iter().map(|joined| joined.floor).chain([ask.ask.floor]).max().unwrap_or(ask.ask.floor);
        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;
        let mut committed = self.globals_committed.subscribe();
        loop {
            let (allocation_lo, allocation_hi) = if erase.is_some() {
                self.log.commit_window(fallback).await?
            } else {
                (witnessed_lo, witnessed)
            };
            let (granted, kick) = 'step: {
                let mut state = self.lock();
                if !Self::current(&state, &state.meta, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                let turn = match ask.span {
                    Some(grant) => {
                        if state.xacts.undecided_through(self.resumed_through) {
                            return Err(span::busy());
                        }
                        if state.armed.places_pending() || state.drains.any_draining_or_armed() ||
                            !span::owners(state.meta.shard_placement()).all(|owner| ask.participants.contains(&owner) || ask.guards.contains(&owner))
                        {
                            return Err(stale("The SPAN participants do not cover the current owners"));
                        }
                        Some(self.spans.get(grant)?)
                    }
                    None => None,
                };
                let home_epoch = state.sequencer.home_epoch();
                for &participant in ask.participants.iter().chain(&ask.guards) {
                    let placement = state.meta.shard_placement();
                    if ask.participants.contains(&participant)
                        && placement.epoch(participant).is_some_and(|epoch| placement.has_fence_intent(participant, epoch))
                    {
                        return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                            "The Xact names an owner epoch that Home barred before its Keeper seal"));
                    }
                    let placed = participant == ShardId::HOME || placement.epoch(participant).is_some();
                    if !placed {
                        return Err(stale("A participant of the cross-shard transaction is not a placed shard"));
                    }
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                state.require_global_copy_folded(ask.shard, ask.applied_through)?;
                if own && Self::owes_frames(&state, ask.shard) {
                    return Ok(None);
                }
                if ask.ask.global {
                    GlobalPlan::check_owners(&ask, state.meta.shard_placement())?;
                    if !state.window_may_open() {
                        break 'step (None, false);
                    }
                }
                // SHARD-v2 R60 A1, L1: as in `grant_for`.
                state.check_not_restoring()?;
                // SHARD-v2 §7 step 4: as in `grant_for`.
                if state.registry.holds() {
                    break 'step (None, false);
                }
                if erase.is_none() && state.drains.blocks_xact(&ask.participants) {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "A placement drain holds a copy participant"));
                }
                if state.meta.shard_placement().flushed_places().any(|(_, receiver, givers)| ask.participants.contains(&receiver) || givers.iter().any(|giver| ask.participants.contains(&giver.shard))) {
                    return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "A participant is adopting its closing Place"));
                }
                // SHARD-v2 R60 §1 F1: the transaction's versions name every participant, each held within its issued bound.
                let participants: Vec<ShardId> = ask.participants.iter().copied().collect();
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.oldest_for(ask.shard) }
                };
                state.require_unheld(ask.shard)?;
                let blocked = std::iter::once(ask.shard).chain(participants.iter().copied()).find(|&shard| {
                    state.armed.gates(shard) || (shard != ask.shard && state.intake_closed(shard))
                }).or_else(|| ask.guards.iter().copied().find(|&shard| state.intake_closed(shard)));
                if let Some(blocked) = blocked {
                    return Err(Anomaly::from_code(crate::errors::TAKE_DEFERRED,
                        "An Xact owner is quiescing, resting or gated")
                        .with_context("shard", blocked.0.into()));
                }
                let disposition = if let Some(erase) = &erase {
                    state.refresh_erase_turns();
                    let placement = state.meta.shard_placement().clone();
                    let now = tokio::time::Instant::now();
                    let places = ask.scoped.as_ref().map(|scoped| &scoped.places);
                    let named = ask.participants.union(&ask.guards).copied().collect();
                    let mut answer = state.drains.check_erase(crate::AwaitEraseTurn {
                        run: erase.run, coordinator_epoch: ask.epoch, ticket: erase.turn.ticket, k_seen: Some(erase.turn.k),
                    }, &named, places, &placement, now);
                    if answer == EraseTurnAnswer::AskAgain {
                        answer = state.drains.ask_erase(crate::AskEraseTurn {
                            run: erase.run, coordinator_epoch: ask.epoch, home_epoch, units: erase.units.clone(),
                            places_hint: places.cloned().unwrap_or_default(), participants: named,
                            holds: erase.holds,
                        }, &placement, now);
                        Some(EraseDeferred::Current(answer))
                    } else if answer != EraseTurnAnswer::Turn(erase.turn) {
                        Some(EraseDeferred::Current(answer))
                    } else if ask.scoped.as_ref().map_or_else(
                        || erase.units.iter().any(|unit| !ask.participants.contains(&placement.owner(unit.cell()).shard)),
                        |scoped| !scoped_owners(&placement, scoped).is_subset(&ask.participants),
                    ) {
                        Some(EraseDeferred::Current(answer))
                    } else if erase.frozen.is_some_and(|frozen| {
                        !scoped::freeze_young(frozen.since, allocation_lo, allocation_hi)
                    }) {
                        Some(EraseDeferred::Refreeze(erase.turn))
                    } else {
                        None
                    }
                } else {
                    None
                };
                let commit_ts = allocation_hi.max(allocation_lo).max(state.commit_ts);
                // R56: the joined writes and the framed transaction take contiguous versions in one grant.
                let request: Vec<GrantRequest> = ask.joined.iter().map(|joined| GrantRequest {
                    floor: joined.floor.max(commit_ts), time: joined.time, window: joined.window, slots: Slots::One,
                }).chain([GrantRequest {
                    floor: ask.ask.floor.max(commit_ts), time: ask.ask.time, window: ask.ask.window, slots: Slots::Framed,
                }]).collect();
                let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                if let Some(disposition) = disposition {
                    // R56/M3: a deferred erase still grants its joined writes as a contiguous plain batch.
                    let grants = if ask.joined.is_empty() {
                        Vec::new()
                    } else {
                        match self.take(&mut state, seat, gate, &request[..ask.joined.len()], true, &[]) {
                            Ok(grants) => grants,
                            Err(error) if own::is_lease_due(&error) => break 'step (None, false),
                            Err(error) => return Err(error),
                        }
                    };
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                    state.commit_ts = commit_ts;
                    let joined = Granted {
                        grants: grants.into_iter().map(|grant| ShardGrant {
                            version: grant.version, terminal: grant.terminal, time: grant.time, fit: grant.fit,
                            commit_ts, witnessed_lo: allocation_lo, shard: grant.shard, epoch: grant.epoch, home_epoch,
                            fence_enrollment: state.fences.grant(),
                        }).collect(),
                        globals, stream, erased_through: state.erased_through, vector: None, holders: BTreeMap::new(),
                    };
                    self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                    return Ok(Some(EraseGrant::Deferred { disposition, joined }));
                }
                // R87 X.19, X1-S: the take reserves each holder's timed hold and terminal slots around the decision, so its
                // `Held` and its terminal land at versions no one else is granted (V1, X4″).
                let holders: BTreeMap<ShardId, u64> = ask.participants.iter().copied().filter(|holder| *holder != ask.shard)
                    .map(|holder| (holder, if holder == ShardId::HOME {
                        home_epoch.0
                    } else {
                        state.meta.shard_placement().epoch(holder).unwrap_or(0)
                    }))
                    .collect();
                let (decision, joined) = request.split_last().expect("an Xact's request ends with its framed decision");
                let (taken, reserved) = match self.take_reserved_xact(&mut state, seat, joined, *decision, &holders) {
                    Ok(taken) => taken,
                    // V7: the lease is being renewed; its landing wakes the wait below.
                    Err(error) if own::is_lease_due(&error) => break 'step (None, false),
                    Err(error) => return Err(error),
                };
                let grant = *taken.last().expect("a grant answers every ask");
                // `v` is a version of the coordinator's stream alone: a participant takes a fresh version for its
                // copy (X4), within the lease then, so the participants' streams hold nothing at `v`.
                //
                // A participant whose appender is home itself (stage 1) holds from the opening; a shard writing
                // its own log acknowledges when its port delivers the hold ([`Home::ack_holds`]).
                let acked: BTreeSet<ShardId> = ask.participants.iter().copied()
                    .filter(|participant| state.meta.shard_placement().stream_of(*participant).is_none()).collect();
                let opened = match &ask.scoped {
                    Some(scoped) => state.xacts.open_scoped(
                        grant.version, ask.transaction, ask.shard, ask.epoch, ask.participants.clone(), acked, scoped.scope.clone(),
                    ),
                    None => state.xacts.open(grant.version, ask.transaction, ask.shard, ask.epoch, ask.participants.clone(), acked),
                };
                // X1-D: each reserved holder is owed its `Held`, and acknowledges only by it.
                let opened = opened.and_then(|()| state.xacts.reserve(grant.version, &reserved));
                if let Err(error) = opened {
                    if let Some(outstanding) = state.outstanding.get_mut(&ask.shard) {
                        for taken in &taken {
                            outstanding.remove(&taken.version);
                            if let Some(terminal) = taken.terminal {
                                outstanding.remove(&terminal);
                            }
                        }
                    }
                    for (holder, slots) in &reserved {
                        if let Some(outstanding) = state.outstanding.get_mut(holder) {
                            outstanding.remove(&slots.versions.held_at);
                            outstanding.remove(&slots.versions.terminal_at);
                        }
                    }
                    return Err(error);
                }
                if ask.ask.global {
                    state.xacts.mark_global(grant.version);
                }
                if let Some(erase) = &erase && erase.frozen.is_some() {
                    state.drains.grant_erase(erase.run, grant.version);
                }
                for &participant in &ask.participants {
                    state.grant_bounds.note(participant, grant.version);
                }
                if let Some(turn) = turn {
                    turn.granted();
                    state.span_decisions.insert(grant.version, turn);
                }
                let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                let stream = pushed_frames(&state, ask.shard, ask.applied_through);
                let lead = self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true);
                state.commit_ts = commit_ts;
                let granted = Granted {
                    grants: taken.iter().map(|grant| ShardGrant {
                        version: grant.version, terminal: grant.terminal, time: grant.time, fit: grant.fit,
                        commit_ts, witnessed_lo: allocation_lo, shard: grant.shard, epoch: grant.epoch, home_epoch,
                        fence_enrollment: state.fences.grant(),
                    }).collect(),
                    globals, stream, erased_through: state.erased_through, vector: None,
                    // X.37.1: the coordinator writes each holder's reserved slots into its `Xact`'s Holder share.
                    holders: reserved.iter().map(|(&holder, slots)| (holder, slots.versions)).collect(),
                };
                (Some(granted), lead)
            };
            if kick {
                self.lead().await;
            }
            if let Some(granted) = granted {
                // SHARD-v2 §5.1 K5: a scoped erase's `ScopedGrant` is durable before any hold is sent or the grant answered.
                // One that cannot be made durable voids the transaction: no participant takes it, and the coordinator's
                // versions are holes.
                if let Some(scoped) = &ask.scoped {
                    let v = granted.grants.last().map_or(Version(0), |grant| grant.version);
                    let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while it granted a scoped erase"))?;
                    if let Err(error) = home.write_scoped_grant(v, ask.shard, &ask.participants, &scoped.scope).await {
                        home.lock().void_xact(v);
                        let versions: Vec<Version> = granted.grants.iter().flat_map(|grant| std::iter::once(grant.version).chain(grant.terminal)).collect();
                        home.release(ask.shard, &versions);
                        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                        return Err(stale(&format!("The scoped grant was not made durable: {}", error.code.name)));
                    }
                }
                // X1: each participant that writes its own log is sent its hold; its lane delivers it at once.
                self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                self.pushed.send_modify(|count| *count = count.wrapping_add(1));
                return Ok(Some(EraseGrant::Framed(granted)));
            }
            if kick {
                continue;
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a cross-shard grant waited"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_slot_preflight_checks_the_version_and_time_of_the_last_terminal() -> Result<()> {
        let owner = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: owner, database }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: owner, database }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: Some(6u32.to_be_bytes()) }],
                shard: owner, epoch: 1, seat: None,
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(3), meta);
        let coordinator = Seat { shard: ShardId::HOME, epoch: 7 };
        let request = GrantRequest::observed(Timestamp(200), true);
        let holders = BTreeMap::from([(owner, 1)]);
        let mut state = home.lock();
        state.own.renewing = true;
        state.own.ceiling = Some(Version(100));

        for (lease_v, lease_t) in [(6, Timestamp(300)), (100, Timestamp(201))] {
            state.own.wanted = None;
            state.own.lease = Some(own::Lease { through: Version(lease_v), time: lease_t, reservation: 100 });
            let refusal = home.prepare_reserved_xact_take(&mut state, coordinator, &[], request, &holders).unwrap_err();
            assert!(own::is_lease_due(&refusal));
            let (last, time) = state.own.wanted.unwrap();
            assert_eq!(last, Version(7));
            assert!(time > Timestamp(201));
            assert_eq!(state.sequencer.last(), Version(3));
        }

        state.own.wanted = None;
        state.own.lease = Some(own::Lease { through: Version(100), time: Timestamp(300), reservation: 100 });
        let refusal = home.prepare_reserved_xact_take(&mut state, coordinator, &[], request, &holders).unwrap_err();
        assert!(own::is_lease_due(&refusal));
        assert!(state.own.wanted.is_none());
        assert_eq!(state.issued_listing(false, None), vec![
            rtdb_format::log_record::shard::MarkIssued { shard: owner, version: 100 },
        ]);
        assert_eq!(state.sequencer.last(), Version(3));
        Ok(())
    }
}
