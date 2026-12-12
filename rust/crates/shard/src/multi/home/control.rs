//! R87 HC1 and HC2: one slot composes and appends the next group of home's Control stream.

use std::{collections::VecDeque, sync::Arc};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{CopyKind, LossBatchOwner, LossDecision, ScopedErase, ShardRecord};
use rtdb_history::mark_fold::{SegmentEntry, UndoneLeaf};

use crate::multi::xacts::{
    evidence::{CoordinatorEnd, CoordinatorEvidence, CoordinatorRead, DecisionSlot, coordinator_evidence},
    held::UnsettledHold,
};

use super::{Bound, DbHead, FrameStream, Home, HomeState, LoggedFrame, Record, ShardId, SealedOwnerEnd, Version, own::Lease, oneshot};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

pub(super) enum Control {
    Lease(Lease),
    ScopedGrant { version: Version, coordinator: ShardId, participants: Vec<ShardId>, scope: ScopedErase },
    OwnerSegment { entry: SegmentEntry, seat: Option<String> },
    FenceIntent { shard: ShardId, epoch: u64, database: Option<uuid::Uuid>, batch: Option<uuid::Uuid> },
    LossBatch { batch: uuid::Uuid, owners: Vec<LossBatchOwner> },
    LossOwnerDecided { batch: uuid::Uuid, shard: ShardId, outcome: LossDecision },
    Mark { purpose: MarkPurpose, witnessed: Timestamp },
}

pub(super) enum MarkPurpose {
    Refresh,
    TimeFloor,
    Cover(Version),
    Park,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ParkMark {
    Open,
    Sealing,
    Sealed,
}

impl ParkMark {
    pub(super) fn admit_grant(self) -> Result<()> {
        match self {
            Self::Open => Ok(()),
            Self::Sealing | Self::Sealed => Err(parking()),
        }
    }
}

fn parking() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::PARKING, "Home is sealing its park")
}

impl Control {
    fn covers_park(&self) -> bool {
        matches!(self, Self::Mark { purpose: MarkPurpose::Park, .. })
    }
}

pub(super) struct Requested {
    entry: Control,
    reply: oneshot::Sender<Result<Option<Bound>>>,
}

struct Composed {
    request: Requested,
    at: Lsn,
    version: Version,
    ordinal: u32,
    frame: LoggedFrame,
    folded: DbHead,
}

fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message.to_owned())
}

impl HomeState {
    pub(super) fn control_tenure_from(&self, prefix: &DbHead) -> Option<Version> {
        let epoch = self.sequencer.home_epoch().0;
        let open = prefix.shard_placement().mark_fold_state().tenures().last();
        (!open.is_some_and(|open| open.home_epoch == epoch)).then_some(self.tenure_start)
    }

    /// R87 X.36: an open `Xact` no longer holds a Mark back; the Mark is composed at the capped cut instead
    /// ([`HomeState::mark_cut`]).
    fn mark_admissible(&self) -> bool {
        self.begun.is_empty() && self.lost_globals.is_empty()
    }

    pub(super) fn control_ready(&self) -> bool {
        self.controls.iter().any(|request| !matches!(request.entry, Control::Mark { .. }) || self.mark_admissible())
    }

    pub(super) fn take_controls(&mut self) -> Vec<Requested> {
        let mark_admissible = self.mark_admissible();
        let mut round = Vec::new();
        let mut mark = None;
        self.controls.retain_mut(|request| {
            !matches!(request.entry, Control::Mark { .. }) || !request.reply.is_closed()
        });
        let mut waiting = VecDeque::new();
        while let Some(request) = self.controls.pop_front() {
            if matches!(request.entry, Control::Mark { .. }) {
                if mark_admissible && mark.is_none() {
                    mark = Some(request);
                } else {
                    waiting.push_back(request);
                }
            } else if round.len() < super::GROUP_FRAMES - 1 {
                round.push(request);
            } else {
                waiting.push_back(request);
            }
        }
        self.controls = waiting;
        round.extend(mark);
        round
    }

    fn compose_control(&mut self, prefix: &DbHead, entry: &Control, top: Version) -> Result<Option<ShardRecord>> {
        let placement = prefix.shard_placement();
        if placement.is_absent() {
            return Err(order_error("Home Control requires a prepared placement fold"));
        }
        let record = match entry {
            Control::Lease(lease) => ShardRecord::Lease {
                lease_v: lease.through.0,
                lease_t: lease.time.0,
                lease_r: lease.reservation,
                issued: self.issued_listing(false, Some(*lease)),
                home_epoch: self.sequencer.home_epoch().0,
                tenure_from: self.control_tenure_from(prefix).map(|version| version.0),
            },
            Control::ScopedGrant { version, coordinator, participants, scope } => {
                if !self.xacts.owns_scoped_grant(*version, *coordinator, participants, scope) {
                    return Err(crate::stale("A scoped grant no longer holds its started transaction"));
                }
                ShardRecord::ScopedGrant {
                    v: version.0, coordinator: *coordinator, participants: participants.clone(), scope: scope.clone(),
                    marked: self.scoped_marked.0.min(version.0.saturating_sub(1)),
                }
            }
            Control::LossBatch { batch, owners } => {
                if owners.iter().any(|owner| placement.epoch(owner.shard) != Some(owner.epoch)) {
                    return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                        "A new loss roster requires its owners' current epochs"));
                }
                ShardRecord::LossBatch { batch: *batch, owners: owners.clone() }
            }
            Control::LossOwnerDecided { batch, shard, outcome } => ShardRecord::LossOwnerDecided {
                batch: *batch, shard: *shard, outcome: *outcome,
            },
            Control::FenceIntent { shard, epoch, database, batch } => {
                if *shard == ShardId::HOME || placement.epoch(*shard) != Some(*epoch)
                    || placement.stream_of(*shard).map(|stream| stream.database()) != *database {
                    return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                        "A placement fence intent must name the current owner epoch and physical stream"));
                }
                if self.loss_epochs.get(shard).filter(|(at, _)| at == epoch).map(|(_, batch)| *batch) != *batch {
                    return Err(Anomaly::from_code(crate::errors::RESTORING,
                        "An open loss roster owns this epoch's barrier"));
                }
                if placement.has_fence_intent(*shard, *epoch) && batch.is_none() {
                    return Ok(None);
                }
                ShardRecord::FenceIntent { shard: *shard, epoch: *epoch, batch: *batch }
            }
            Control::OwnerSegment { entry, seat } => {
                let shard = ShardId(entry.shard);
                if placement.has_fence_intent(shard, entry.epoch) {
                    return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                        "Home has durably barred this owner epoch before a Keeper seal"));
                }
                if entry.base_lsn == 0 || !placement.accepts_segment(shard, entry.epoch, seat.as_deref()) {
                    return Err(super::segments::refused(*entry, seat.as_deref()));
                }
                if placement.newest_segment(entry.shard, entry.epoch) == Some(entry) {
                    return Ok(None);
                }
                ShardRecord::OwnerSegment {
                    shard, epoch: entry.epoch, segment: entry.segment, genesis_digest: entry.genesis_digest, base_lsn: entry.base_lsn,
                }
            }
            Control::Mark { purpose, witnessed } => {
                match purpose {
                    MarkPurpose::Cover(target) if self.marks.durable_w() >= *target => return Ok(None),
                    // R87 X.36: while a holder's terminal caps the cut at or below the durable one, a new Mark covers nothing.
                    MarkPurpose::Cover(_) if self.mark_cut(top) <= self.marks.durable_w() => return Ok(None),
                    MarkPurpose::TimeFloor if placement.mark_fold_state().placed_from() == 0
                        || *witnessed <= placement.mark_time_floor().map_or(Timestamp::MIN, Timestamp)
                        || self.times.at(top).max(self.previous).is_some_and(|time| time > *witnessed) => return Ok(None),
                    MarkPurpose::Park if !self.park_grants_settled(top) => {
                        return Err(Anomaly::from_code(rtdb_writer::errors::PARK_UNSETTLED,
                            "Home still has unsettled grants or copies at park"));
                    }
                    MarkPurpose::Refresh | MarkPurpose::TimeFloor | MarkPurpose::Cover(_) | MarkPurpose::Park => {}
                }
                self.compose_mark(prefix, top, *witnessed, matches!(purpose, MarkPurpose::Park))?
            }
        };
        Ok(Some(record))
    }

    fn record_control(&mut self, frame: &Composed) {
        self.meta = frame.folded.clone();
        self.control_tail = Some((frame.version, frame.ordinal));
        self.appended = self.appended.max(frame.version);
        match &frame.frame.record {
            Record::Shard(ShardRecord::Lease { lease_v, lease_t, lease_r, .. }) => {
                self.own.leased(Version(*lease_v), rtdb_value::timestamp::Timestamp(*lease_t), *lease_r);
                self.issued.landed(|shard| self.meta.shard_placement().issued(shard).map(Version));
            }
            Record::Shard(ShardRecord::Mark { w, .. }) => self.marks.landed(Version(*w)),
            Record::Shard(ShardRecord::FenceIntent { shard, .. }) => self.xacts.holder_barred(*shard),
            _ => {}
        }
    }
}

impl SealedOwnerEnd {
    /// X.25 allows Home to settle its own terminal against the exact Keeper-sealed prefix.
    /// The caller opens the decision slot in that prefix, including its trim boundary.
    #[allow(dead_code)]
    pub(in crate::multi) fn home_holder_evidence(
        &self, hold: UnsettledHold, undone: &[UndoneLeaf], database: uuid::Uuid, read_through: Lsn, slot: DecisionSlot<'_>,
    ) -> Result<CoordinatorEvidence> {
        if (hold.coordinator, hold.coordinator_epoch, database, read_through)
            != (self.shard, self.epoch, self.database, self.installed_end)
        {
            return Err(Anomaly::from_code(crate::errors::XACT_EVIDENCE_LINEAGE,
                "The Keeper-sealed prefix must belong to this Held's coordinator and epoch"));
        }
        let evidence = coordinator_evidence(ShardId::HOME, hold, undone, Ok(CoordinatorRead::OwnLog {
            slot, end: CoordinatorEnd::Open,
        }))?;
        // Given this exact sealed end, an untruncated empty slot cannot be filled.
        Ok(match evidence {
            CoordinatorEvidence::Pending => CoordinatorEvidence::Terminal(CopyKind::Void),
            CoordinatorEvidence::Undone | CoordinatorEvidence::Terminal(_) => evidence,
        })
    }
}

impl Home {
    /// R87 X.24, X.37.4: appends the checked Xact cutover marker. The caller holds client admission and Home's grants (the
    /// open's restoring pause), and the first-open scan has passed over the selected prefixes, so no owner writes before the
    /// marker and the scan's view cannot change under it (point 2). The marker's time is the time Home grants its own
    /// version, a timed grant like any other (point 3): it joins the version line's times, and Z3 normalises m* from it over
    /// the owners' persisted batch times. It is never asked of a sealed owner: only Home's stream carries it (point 4).
    pub(crate) async fn append_checked_cutover(self: &Arc<Self>) -> Result<Bound> {
        use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Seat};
        let pending = {
            let mut state = self.lock();
            if state.meta.shard_placement().xact_cutover().is_some() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                    "The Xact cutover is checked already"));
            }
            let seat = Seat { shard: ShardId::HOME, epoch: state.sequencer.home_epoch().0 };
            let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
            let grant = self.take(&mut state, seat, GlobalGate::Owner, &ask, true, &[])?.remove(0);
            let time = grant.time.ok().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                "Home granted the checked cutover marker no time"))?;
            rtdb_tx::time::SystemTime::from_persisted(time)?;
            state.begun.insert(grant.version);
            super::PendingGlobal {
                home: Arc::clone(self), version: grant.version, record: Some(Record::Shard(ShardRecord::CutoverChecked { time })),
                sections: rtdb_history::Entry::default(), gate: false,
            }
        };
        pending.commit().await
    }

    /// The same durable barrier precedes a quorum takeover and a read-only loss preflight.
    pub(in crate::multi) async fn bar_owner_epoch(self: &Arc<Self>, shard: ShardId, epoch: u64) -> Result<uuid::Uuid> {
        self.bar_independent_owner(shard, epoch, None).await
    }

    pub(in crate::multi) async fn bar_loss_owner(
        self: &Arc<Self>, shard: ShardId, epoch: u64, batch: uuid::Uuid,
    ) -> Result<uuid::Uuid> {
        self.bar_independent_owner(shard, epoch, Some(batch)).await
    }

    async fn bar_independent_owner(self: &Arc<Self>, shard: ShardId, epoch: u64, batch: Option<uuid::Uuid>) -> Result<uuid::Uuid> {
        let database = self.placement().stream_of(shard).map(|stream| stream.database())
            .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The fenced owner has no independent database"))?;
        self.append_control(Control::FenceIntent { shard, epoch, database: Some(database), batch }).await?;
        // A concurrent topology operation can replace the stream while the Control request waits.
        let placement = self.placement();
        if !placement.has_fence_intent(shard, epoch)
            || placement.stream_of(shard).map(|stream| stream.database()) != Some(database)
        {
            return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                "The pending owner fence no longer names the current independent stream"));
        }
        Ok(database)
    }

    /// X.30 Z2: an owner hosted on Home has no Keeper seal.
    /// Its epoch is still barred before the reopen path can replace the Place.
    pub(super) async fn bar_home_log_owner_epoch(self: &Arc<Self>, shard: ShardId, epoch: u64) -> Result<()> {
        self.append_control(Control::FenceIntent { shard, epoch, database: None, batch: None }).await?;
        let placement = self.placement();
        if !placement.has_fence_intent(shard, epoch) || placement.stream_of(shard).is_some() {
            return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED,
                "The pending owner fence no longer names a current stream on Home"));
        }
        Ok(())
    }

    pub(in crate::multi) async fn arm_owner_fence(
        self: &Arc<Self>, shard: ShardId, epoch: u64, databases: &dyn crate::multi::own::own_log::ShardDatabases,
    ) -> Result<SealedOwnerEnd> {
        let database = self.bar_owner_epoch(shard, epoch).await?;
        let reader = databases.take_over(database).await?;
        let installed_end = reader.settled_end().await?;
        Ok(SealedOwnerEnd { shard, epoch, database, reader, installed_end })
    }

    pub(super) async fn append_control(self: &Arc<Self>, entry: Control) -> Result<Option<Bound>> {
        let (reply, answer) = oneshot::channel();
        let lead = {
            let mut state = self.lock();
            if state.park_mark == ParkMark::Sealed {
                return Err(parking());
            }
            state.controls.push_back(Requested { entry, reply });
            state.control_ready() && !std::mem::replace(&mut state.appending, true)
        };
        if lead {
            let home = Arc::clone(self);
            drop(tokio::spawn(async move { home.lead().await }));
        }
        answer.await.map_err(|_| order_error("Home stopped while a Control entry waited"))?
    }

    // A Lease landing can queue an owed frame, which can itself start the next renewal.
    pub(super) fn append_control_round(&self, requests: Vec<Requested>) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async move {
            let first = self.log.next();
            let lower = self.log.witnessed_lower();
            let frames = {
                let mut state = self.lock();
                let top = state.sequencer.last();
                let mut prefix = state.meta.clone();
                let mut frames = Vec::new();
                let mut tail = state.control_tail;
                for request in requests {
                    if matches!(request.entry, Control::Mark { .. }) && !state.mark_admissible() {
                        state.controls.push_front(request);
                        continue;
                    }
                    let composed = (|| {
                        let ordinal = match tail {
                            Some((version, ordinal)) if version == top => ordinal.checked_add(1)
                                .ok_or_else(|| order_error("Home exhausted the Control ordinals at this version"))?,
                            _ => 0,
                        };
                        let at = Lsn(first.0 + frames.len() as u64);
                        let coordinates = super::frame_coordinates(FrameStream::Control, top, ordinal, at)?;
                        let Some(record) = state.compose_control(&prefix, &request.entry, top)? else { return Ok(None) };
                        let folded = prefix.fold_shard_control(&record, top.0)?;
                        Ok(Some((at, coordinates, record, folded)))
                    })();
                    match composed {
                        Ok(Some((at, coordinates, record, folded))) => {
                            if request.entry.covers_park() {
                                state.park_mark = ParkMark::Sealing;
                            }
                            tail = Some((top, coordinates.ordinal));
                            prefix = folded.clone();
                            frames.push(Composed { request, at, version: top, ordinal: coordinates.ordinal,
                                frame: LoggedFrame::record(coordinates, Record::Shard(record)), folded });
                        }
                        Ok(None) => drop(request.reply.send(Ok(None))),
                        Err(error) => {
                            if matches!(request.entry, Control::Mark { .. }) { state.marks.failed(); }
                            drop(request.reply.send(Err(error)));
                        }
                    }
                }
                frames
            };
            let Some((last, top)) = frames.last().map(|frame| (frame.at, frame.version)) else { return };
            let appended = self.log.append(frames.iter().map(|frame| frame.frame.clone()).collect()).await;
            let recovered = if appended.is_err() { self.log.recover_append(first).await } else { Ok(None) };
            let mut state = self.lock();
            if let Ok(appended) = appended.as_ref()
                && lower != rtdb_value::timestamp::Timestamp::MIN && appended.upper != rtdb_value::timestamp::Timestamp::MAX
            {
                let granted = state.sequencer.last().0.saturating_sub(top.0);
                let micros = appended.upper.0.saturating_sub(lower.0);
                let (prior_versions, prior_micros) = state.own.control_cost.unwrap_or_default();
                state.own.control_cost = Some((granted.max(prior_versions / 2), micros.max(prior_micros / 2)));
            }
            for frame in frames {
                let bound = match (&appended, &recovered) {
                    (Ok(appended), _) => Ok(Some(Bound { lsn: frame.at, seal: appended.seal, through: frame.version, upper: appended.upper })),
                    (Err(_), Ok(Some(recovered))) if frame.at <= recovered.end => recovered.appended
                        .map(|appended| Some(Bound { lsn: frame.at, seal: appended.seal, through: frame.version, upper: appended.upper }))
                        .ok_or_else(|| order_error("The recovered Control prefix has no seal")),
                    (Err(_), Ok(Some(_))) if matches!(frame.request.entry, Control::Lease(_)) => {
                        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The recovered end excludes Home's Lease"))
                    }
                    (Err(_), Ok(Some(_))) => {
                        if matches!(frame.request.entry, Control::Mark { .. }) { state.marks.failed(); }
                        if frame.request.entry.covers_park() { state.park_mark = ParkMark::Open; }
                        state.controls.push_back(frame.request);
                        continue;
                    }
                    (_, Err(error)) | (Err(error), Ok(None)) => Err(error.clone()),
                };
                if bound.is_ok() {
                    state.record_control(&frame);
                } else if matches!(frame.request.entry, Control::Mark { .. }) {
                    state.marks.failed();
                }
                if frame.request.entry.covers_park() {
                    if bound.is_ok() {
                        state.park_mark = ParkMark::Sealed;
                        for waiting in state.controls.drain(..) {
                            drop(waiting.reply.send(Err(parking())));
                        }
                    } else {
                        state.park_mark = ParkMark::Open;
                    }
                }
                drop(frame.request.reply.send(bound));
            }
            debug_assert!(recovered.ok().flatten().is_none_or(|recovered| recovered.end <= last));
            self.queue_due(&mut state);
            drop(state);
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
            self.age_flush();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_value::coord::WriterEpoch;

    #[tokio::test]
    async fn owner_fence_intent_bars_the_old_epoch_and_seals_without_a_data_version() -> Result<()> {
        use crate::multi::own::own_log::{MemoryShardDatabases, ShardDatabases as _};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_log::errors::WRITER_FENCED;
        use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Seat};

        let old_owner = ShardId(1);
        let owner_db = uuid::Uuid::from_u128(2);
        let databases = MemoryShardDatabases::new();
        let original = databases.create(owner_db).await?;
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: old_owner, database: owner_db, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: old_owner, database: owner_db }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(1, 5)], shard: old_owner, epoch: 1, seat: None,
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(3), meta);

        assert_eq!(home.bar_owner_epoch(old_owner, 1).await?, owner_db);
        assert!(home.placement().has_fence_intent(old_owner, 1));
        assert_eq!(original.settled_end().await?, Lsn(0));

        let sealed = home.arm_owner_fence(old_owner, 1, &databases).await?;
        assert_eq!((sealed.shard, sealed.epoch, sealed.database, sealed.installed_end), (old_owner, 1, owner_db, Lsn(0)));
        assert_eq!(sealed.reader.settled_end().await?, Lsn(0));
        assert_eq!(original.append(Vec::new()).await.unwrap_err().code, WRITER_FENCED);
        let frames = log.frames();
        let [(at, intent)] = frames.as_slice() else { panic!("One Control entry") };
        assert_eq!(intent.coordinates.stream, FrameStream::Control);
        assert_eq!(intent.version(*at)?, Version(3));
        assert_eq!(home.placement().epoch(old_owner), Some(1));

        let entry = SegmentEntry { shard: old_owner.0, epoch: 1, base_lsn: 1, segment: [5; 16], genesis_digest: [6; 32] };
        assert_eq!(home.register_segment(entry, None).await.unwrap_err().code, WRITER_FENCED);
        let seat = Seat { shard: old_owner, epoch: 1 };
        let ask = GrantRequest::observed(Timestamp(42), false);
        let mut state = home.lock();
        assert_eq!(home.take(&mut state, seat, GlobalGate::Owner, &[ask], true, &[]).unwrap_err().code, WRITER_FENCED);
        assert_eq!(state.sequencer.last(), Version(3));
        Ok(())
    }

    #[tokio::test]
    async fn home_log_owner_fence_intent_lands_on_control_and_checks_the_stream() -> Result<()> {
        use rtdb_format::log_record::shard::PlaceRange;

        let shard = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard, database, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(1, 5)], shard, epoch: 1, seat: None,
            }, 2)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(3)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(2), meta);
        home.bar_home_log_owner_epoch(shard, 1).await?;
        home.bar_home_log_owner_epoch(shard, 1).await?;
        assert_eq!(home.bar_owner_epoch(shard, 1).await.unwrap_err().code, rtdb_log::errors::WRITER_FENCED);
        assert!(home.placement().has_fence_intent(shard, 1));
        let frames = log.frames();
        let [(at, intent)] = frames.as_slice() else { panic!("One Control entry") };
        assert_eq!(intent.coordinates.stream, FrameStream::Control);
        assert_eq!(intent.version(*at)?, Version(2));
        Ok(())
    }

    #[tokio::test]
    async fn home_log_reopen_bars_only_its_epoch_before_replacing_the_place() -> Result<()> {
        use crate::owner::port::OwnerPort;
        use rtdb_format::log_record::shard::PlaceRange;

        let epoch = WriterEpoch(7);
        let shard = ShardId(1);
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
        let head = DbHead::genesis([1; 16]);
        let home = Home::new(log.clone(), FrameCoordinates::default(), epoch, Version(0), head);
        home.place(vec![PlaceRange::of_cells(1, 5)], shard, 1).await?;
        let reopened = home.reopen(shard, 1, epoch, Version(0), Vec::new()).await?;
        assert_eq!(reopened.epoch, 2);
        let frames = log.frames();
        let barrier = frames.iter().position(|(_, frame)| {
            frame.coordinates.stream == FrameStream::Control
                && matches!(frame.record, Record::Shard(ShardRecord::FenceIntent { shard: owner, epoch: 1, .. }) if owner == shard)
        }).unwrap();
        let placed = frames.iter().position(|(_, frame)| {
            matches!(frame.record, Record::Shard(ShardRecord::Place { shard: owner, epoch: 2, .. }) if owner == shard)
        }).unwrap();
        assert!(barrier < placed);
        assert!(home.reopen(shard, 1, epoch, Version(0), Vec::new()).await.is_err());
        Ok(())
    }

    #[test]
    fn staged_fence_resolves_home_only_from_the_exact_keeper_end() -> Result<()> {
        use crate::multi::xacts::{evidence::EvidenceFrame, take::HolderSlots};
        use rtdb_format::log_record::shard::{Share, ShareKind, XactOutcome};

        let read_through = Lsn(5);
        let owner_db = uuid::Uuid::from_u128(2);
        let coordinator = ShardId(1);
        let sealed = SealedOwnerEnd {
            shard: coordinator, epoch: 2, database: owner_db,
            reader: Arc::new(crate::MemoryHomeLog::starting_at(Lsn(6))), installed_end: read_through,
        };
        let held = UnsettledHold {
            v: Version(10), coordinator, coordinator_epoch: 2, transaction: [4; 32],
            slots: HolderSlots { held_at: Version(8), terminal_at: Version(12) }, terminal_time: Timestamp(120),
        };
        let decision = Record::Shard(ShardRecord::Xact {
            v: 10, coordinator, transaction: [4; 32], outcome: XactOutcome::Refuse, scoped: None,
            writes: vec![Share { kind: ShareKind::Coordinator, hold: None, shard: coordinator, payload: vec![], sections: vec![] }],
        });
        let stream = FrameStream::Shard { shard: coordinator.0.try_into().unwrap(), epoch: 2, home_epoch: 1 };
        let present = DecisionSlot::Present(EvidenceFrame { stream, epoch: 2, version: Version(11), record: &decision });
        let read = |slot| sealed.home_holder_evidence(held, &[], owner_db, read_through, slot);
        assert_eq!(read(present)?, CoordinatorEvidence::Terminal(CopyKind::Refuse));
        assert_eq!(read(DecisionSlot::Absent)?, CoordinatorEvidence::Terminal(CopyKind::Void));
        assert_eq!(read(DecisionSlot::Trimmed).unwrap_err().code, crate::errors::XACT_EVIDENCE_TRIMMED);
        assert_eq!(sealed.home_holder_evidence(held, &[UndoneLeaf { cap_version: 9, marker_version: 20 }],
            owner_db, read_through, DecisionSlot::Absent)?, CoordinatorEvidence::Undone);

        for (database, at, original) in [
            (uuid::Uuid::from_u128(3), read_through, held),
            (owner_db, Lsn(4), held),
            (owner_db, read_through, UnsettledHold { coordinator_epoch: 1, ..held }),
        ] {
            assert_eq!(sealed.home_holder_evidence(original, &[], database, at, DecisionSlot::Absent).unwrap_err().code,
                crate::errors::XACT_EVIDENCE_LINEAGE);
        }
        Ok(())
    }

    #[test]
    fn x36_an_owed_copy_caps_the_mark_instead_of_holding_it_back() -> Result<()> {
        use rtdb_fold_persisted::{catalog::roots::host_inventory, history::SlicedDefinitions, meta::BranchTable};
        use rtdb_format::log_record::shard::CopyKind;
        use rtdb_typed::fence::FenceNamespace;
        use rtdb_value::{coord::{Cut, TimedCut}, id::TableRef};

        let database = [1; 16];
        let inventory = host_inventory();
        let root = DbHead::genesis(database);
        let sliced = root.admit_schemas(root.admitted_schemas().lazy_admissions(&inventory)?.unwrap(), &inventory)?
            .advance(TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(10) })?
            .with_table_definitions(
                &[(TableRef::new("app", "custody"), BranchTable::default())],
                SlicedDefinitions::new([(0, FenceNamespace([5; 32]))].into()).as_ref(),
                Timestamp::MIN,
            )?;
        for root in [root, sliced] {
            let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
            let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(20), root);
            let mut state = home.lock();
            let coordinator = ShardId(1);
            state.xacts.open(Version(10), [3; 32], coordinator, 1, [ShardId::HOME, coordinator].into())?;
            state.xacts.ack(ShardId::HOME, Version(10))?;
            let (mark, _mark_reply) = oneshot::channel();
            let (lease, _lease_reply) = oneshot::channel();
            state.controls.push_back(Requested { entry: Control::Mark { purpose: MarkPurpose::Refresh, witnessed: Timestamp(20) }, reply: mark });
            state.controls.push_back(Requested { entry: Control::Lease(Lease {
                through: Version(21), time: Timestamp(30), reservation: 0,
            }), reply: lease });
            assert!(state.mark_admissible(), "an owed copy no longer holds the Mark back");
            let round = state.take_controls();
            assert!(matches!(&round[0].entry, Control::Lease(_)));
            assert_eq!(round.len(), 2);
            assert_eq!(state.mark_cut(Version(20)), Version(9), "home's owed copy at 10 caps the cut below 10 (CR6′)");
            state.xacts.landed(ShardId::HOME, &Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Void }));
            assert_eq!(state.mark_cut(Version(20)), Version(20), "the landed copy lifts the cap");
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_quiet_mark_raises_the_current_and_resumed_grant_floor() {
        let clock = Arc::new(AtomicI64::new(10));
        let lower = Arc::clone(&clock);
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1))
            .with_lower(Arc::new(move || Timestamp(lower.load(Ordering::SeqCst)))));
        let coordinates = FrameCoordinates::default();
        let home = Home::new(log.clone(), coordinates, WriterEpoch(7), Version(0), DbHead::genesis([1; 16]));
        let (prepare, _) = home.begin_prepare(ShardId(1), uuid::Uuid::from_u128(1), 16).unwrap();
        let prepared = prepare.commit().await.unwrap();
        clock.store(500, Ordering::SeqCst);
        let mark = home.write_mark().await.unwrap();
        assert_eq!(mark.through, prepared.through);
        assert_eq!(home.placement().mark_time_floor(), Some(500));

        let (resumed, meta) = super::super::HomeResume::of_frames(&log.frames(), DbHead::genesis([1; 16])).unwrap();
        let successor = Home::resuming(log, coordinates, WriterEpoch(8), meta, resumed).unwrap();
        clock.store(20, Ordering::SeqCst);
        for home in [home, successor] {
            let mut state = home.lock();
            let epoch = state.sequencer.home_epoch();
            let seat = super::super::Seat { shard: ShardId::HOME, epoch: epoch.0 };
            let ask = super::super::GrantRequest::observed(Timestamp(20), false);
            let grant = home.take(&mut state, seat, super::super::GlobalGate::Owner, &[ask], true, &[]).unwrap()[0];
            assert!(grant.version > mark.through);
            assert!(grant.time.unwrap() >= Timestamp(500));
        }
    }

    #[tokio::test]
    async fn an_idle_refresh_waits_for_the_keeper_to_reach_the_line_and_seals_each_floor_once() -> Result<()> {
        use rtdb_format::log_record::shard::PlaceRange;

        let owner = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard: owner, database, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard: owner, database }, 2)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(1, 5)], shard: owner, epoch: 1, seat: None,
            }, 3)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(4)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(3), meta);
        home.lock().previous = Some(Timestamp(500));
        let mark = |micros| Control::Mark { purpose: MarkPurpose::TimeFloor, witnessed: Timestamp(micros) };

        assert!(home.append_control(mark(499)).await?.is_none());
        assert_eq!(home.append_control(mark(500)).await?.unwrap().through, Version(3));
        assert!(home.append_control(mark(500)).await?.is_none());
        assert_eq!(home.placement().mark_time_floor(), Some(500));
        assert_eq!(log.frames().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_park_mark_waits_for_released_grants_and_covers_the_top_in_full() {
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(0), DbHead::genesis([1; 16]));
        let (prepare, _) = home.begin_prepare(ShardId(1), uuid::Uuid::from_u128(1), 16).unwrap();
        prepare.commit().await.unwrap();
        home.write_mark().await.unwrap();
        let issued = {
            let mut state = home.lock();
            let seat = super::super::Seat { shard: ShardId::HOME, epoch: 7 };
            let ask = super::super::GrantRequest::observed(Timestamp(50), false);
            home.take(&mut state, seat, super::super::GlobalGate::Owner, &[ask], true, &[]).unwrap()[0].version
        };
        assert_eq!(home.write_park_mark().await.unwrap_err().code, rtdb_writer::errors::PARK_UNSETTLED);
        let timed_out = home.await_park_settled(std::time::Duration::ZERO).await.unwrap_err();
        assert_eq!(timed_out.code, crate::errors::OWNER_UNREACHABLE);
        assert_eq!(timed_out.context.get("shard").and_then(|shard| shard.as_u64()), Some(0));
        home.release(ShardId::HOME, &[issued]);
        home.await_park_settled(std::time::Duration::ZERO).await.unwrap();
        home.write_mark().await.unwrap();
        let marked = home.write_park_mark().await.unwrap();
        assert_eq!(marked.through, issued);
        assert!(matches!(log.frames().last().unwrap().1.record,
            Record::Shard(ShardRecord::Mark { ref last_grant, w, .. }) if last_grant.is_full() && w == issued.0));
        assert_eq!(home.write_mark().await.unwrap_err().code, rtdb_writer::errors::PARKING);
    }

    #[tokio::test]
    async fn a_refused_registration_leaves_the_lease_and_mark_in_the_control_round() {
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(1)));
        let home = Home::new(log.clone(), FrameCoordinates::default(), WriterEpoch(7), Version(0), DbHead::genesis([1; 16]));
        let (prepare, _) = home.begin_prepare(ShardId(1), uuid::Uuid::from_u128(1), 16).unwrap();
        let prepared = prepare.commit().await.unwrap();
        let asks = [
            Control::Lease(Lease { through: Version(20), time: Timestamp(30), reservation: 10 }),
            Control::OwnerSegment {
                entry: SegmentEntry { shard: 1, epoch: 1, base_lsn: 1, segment: [0; 16], genesis_digest: [0; 32] },
                seat: None,
            },
            Control::Mark { purpose: MarkPurpose::Refresh, witnessed: Timestamp::MIN },
        ];
        let mut replies = Vec::new();
        {
            let mut state = home.lock();
            state.own.ceiling = Some(Version(20));
            state.appending = true;
            for entry in asks {
                let (reply, answer) = oneshot::channel();
                state.controls.push_back(Requested { entry, reply });
                replies.push(answer);
            }
        }
        home.lead().await;
        let mut replies = replies.into_iter();
        assert!(replies.next().unwrap().await.unwrap().unwrap().is_some());
        assert_eq!(replies.next().unwrap().await.unwrap().unwrap_err().code, crate::errors::SEGMENT_REFUSED);
        assert!(replies.next().unwrap().await.unwrap().unwrap().is_some());
        assert_eq!(home.stream_head(ShardId::HOME), Some(prepared.through));
        let frames = log.frames();
        assert_eq!(log.append_sizes(), vec![1, 2]);
        assert_eq!(frames[1].1.coordinates.ordinal, 0);
        assert_eq!(frames[2].1.coordinates.ordinal, 1);
        assert_eq!(frames[2].1.version(frames[2].0).unwrap(), prepared.through);
        assert_eq!(home.marked_through(), prepared.through);
        assert_eq!(home.version_lease(), Some((Version(20), Timestamp(30))));
    }
}
