//! Passive accounting for one actor turn. Intervals use the writer's monotonic clock.
use super::{FrameCoordinates, Lsn, Tick, Version, WriterCore, WriterEpoch};
use std::time::Duration;

#[path = "submission_time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_time_step;

use submission_time_step::WriteStage;

/// Only the ordered landing can lead publication. A failed drain either releases
/// every claim or retains the original submitted extent pending recovery.
#[derive(Clone, Copy)]
pub(super) enum FrontierEvent {
    Decided,
    Submitted,
    QuorumConfirmed(WriterEpoch, Lsn),
    Applied(WriterEpoch),
    Rewound,
    Unknown,
}

#[derive(Debug, PartialEq, Eq)]
struct Frontiers {
    decided: Lsn,
    submitted: Lsn,
    quorum_confirmed: Lsn,
    applied: Lsn,
}

/// Sample only coordinates owned by this applied prefix. A recovered root
/// can already cover the head before its own publication frame replays.
#[derive(Debug, PartialEq, Eq)]
struct Materialization {
    frozen: Option<Lsn>,
    published: Option<Lsn>,
    retained_from: Lsn,
}

impl Materialization {
    fn within(stream: FrameCoordinates, applied: Lsn, cut: Option<Version>, root: Option<Lsn>, floor: Lsn) -> Self {
        Self {
            frozen: cut.and_then(|version| stream.lsn(version)).filter(|lsn| submission_time_step::is_covered(lsn.0, applied.0)),
            published: root.filter(|lsn| submission_time_step::is_covered(lsn.0, applied.0)),
            retained_from: floor,
        }
    }
}

impl FrontierEvent {
    fn name(self) -> &'static str {
        match self {
            Self::Decided => "decided",
            Self::Submitted => "submitted",
            Self::QuorumConfirmed(..) => "quorum_confirmed",
            Self::Applied(_) => "applied",
            Self::Rewound => "rewound",
            Self::Unknown => "unknown",
        }
    }

    fn sample(
        self, epoch: WriterEpoch, stream: FrameCoordinates, decided: Version, applied: Lsn,
        tail: Option<(WriterEpoch, Lsn)>,
    ) -> Option<Frontiers> {
        let decided = stream.lsn(decided)?;
        let landing = match self {
            Self::QuorumConfirmed(owner, through) => Some((owner.0, through.0)),
            Self::Applied(owner) => Some((owner.0, applied.0)),
            Self::Decided | Self::Submitted | Self::Rewound | Self::Unknown => None,
        };
        let (submitted, confirmed) = submission_time_step::frontier_positions(
            epoch.0, decided.0, applied.0, tail.map(|(owner, through)| (owner.0, through.0)), landing,
        )?;
        Some(Frontiers { decided, submitted: Lsn(submitted), quorum_confirmed: Lsn(confirmed), applied })
    }

    pub(super) fn report(self, database: &WriterCore, tail: Option<(WriterEpoch, Lsn)>) {
        if !tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG) { return; }
        let Ok(state) = database.require_prefix() else { return };
        self.trace(database, state, tail);
    }

    fn trace(self, database: &WriterCore, state: &rtdb_tx::replay::Committed, tail: Option<(WriterEpoch, Lsn)>) {
        let Some(writer) = database.seat.phase.serving() else { return };
        let epoch = writer.writer_epoch.epoch;
        let Some(sample) = self.sample(
            epoch, state.stream, Version(writer.pipeline.decided_through()), writer.acknowledged, tail,
        ) else { return };
        let storage = Materialization::within(
            state.stream, sample.applied, state.cut.as_ref().map(|cut| Version(cut.through())),
            state.newest_root().map(|root| Lsn(root.root_publish.through.0)), state.floor,
        );
        let frontier = self.name();
        tracing::debug!(target: "rtdb::writer::burst", database = %database.options.database,
            writer_epoch = epoch.0, frontier, decided_lsn = sample.decided.0, submitted_lsn = sample.submitted.0,
            quorum_confirmed_lsn = sample.quorum_confirmed.0, applied_lsn = sample.applied.0,
            frozen_lsn = storage.frozen.map(|lsn| lsn.0), published_lsn = storage.published.map(|lsn| lsn.0),
            retained_from_lsn = storage.retained_from.0, retained_log_bytes = state.retained_bytes());
    }
}

/// The first dequeue starts service. Rebuilding a decision invalidates its
/// old send timestamp, but never restarts the customer's service interval.
pub(super) type WriteTime = WriteStage<Tick>;

impl WriteTime {
    pub(super) fn offered(at: Tick) -> Option<Self> {
        submission_time_step::is_timed(
            tracing::event_enabled!(target: "rtdb::writer::commit", tracing::Level::DEBUG),
            tracing::event_enabled!(target: "rtdb::writer::burst", tracing::Level::DEBUG),
        ).then_some(Self::Queued(at))
    }

    pub(super) fn dequeue(&mut self, now: Tick) {
        if let Some(offered) = submission_time_step::queued_at(*self) {
            tracing::debug!(target: "rtdb::writer::commit", queue_us = micros(now.saturating_duration_since(offered)));
        }
        *self = submission_time_step::dequeued(*self, now);
    }

    pub(super) fn decide(&mut self, now: Tick) {
        *self = submission_time_step::decided(*self, now);
    }

    pub(super) fn ready(self) -> Option<Tick> {
        submission_time_step::ready_at(self)
    }

    pub(super) fn report(self, now: Tick) {
        if let Some(since) = submission_time_step::serving_since(self) {
            tracing::debug!(target: "rtdb::writer::commit", service_us = micros(now.saturating_duration_since(since)));
        }
    }
}

#[derive(Default)]
pub(super) struct BurstTime {
    pub(super) admitted: usize,
    pub(super) capacity: Duration,
    pub(super) quorum: Duration,
    staging: Duration,
    longest: Duration,
    peak: usize,
    groups: usize,
    writes: usize,
    flight: Duration,
}

fn micros(duration: Duration) -> u64 {
    submission_time_step::told_micros(duration.as_micros())
}

impl BurstTime {
    pub(super) fn stage(&mut self, elapsed: Duration, admitted: usize) {
        self.staging += elapsed;
        self.longest = self.longest.max(elapsed);
        self.admitted = submission_time_step::counted(self.admitted, admitted);
    }

    pub(super) fn sent(&mut self, writes: usize, depth: usize) {
        self.peak = submission_time_step::deepest(self.peak, depth);
        self.groups = submission_time_step::counted(self.groups, 1);
        self.writes = submission_time_step::counted(self.writes, writes);
    }

    pub(super) fn settled(&mut self, sent: Tick, observed: Tick) {
        self.flight = self.flight.saturating_add(observed.saturating_duration_since(sent));
    }

    pub(super) fn report(&self, database: impl std::fmt::Display, elapsed: Duration, pipeline_depth: usize) {
        tracing::debug!(target: "rtdb::writer::burst", database = %database,
            burst_us = micros(elapsed), staging_us = micros(self.staging), blocked_us = micros(self.longest),
            quorum_wait_us = micros(self.quorum), capacity_wait_us = micros(self.capacity),
            groups_sent = submission_time_step::told_count(self.groups), writes_sent = submission_time_step::told_count(self.writes),
            flight_us = micros(self.flight), peak_in_flight = submission_time_step::told_count(self.peak),
            pipeline_depth = submission_time_step::told_count(pipeline_depth), admitted = submission_time_step::told_count(self.admitted));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn materialization_maps_only_the_cut_and_omits_uncovered_positions() {
        let sample = |cut, root| Materialization::within(
            FrameCoordinates::aligned(100), Lsn(20), Some(Version(cut)), Some(Lsn(root)), Lsn(4),
        );
        assert_eq!(sample(119, 12), Materialization {
            frozen: Some(Lsn(19)), published: Some(Lsn(12)), retained_from: Lsn(4),
        });
        assert_eq!(sample(99, 21), Materialization { frozen: None, published: None, retained_from: Lsn(4) });
        assert_eq!(sample(121, 20).frozen, None);
    }

    #[test]
    fn ordered_landing_separates_the_claimed_tail_from_publication_in_log_coordinates() {
        let epoch = WriterEpoch(7);
        let sample = |event: FrontierEvent, applied, tail: Option<u64>| {
            event.sample(epoch, FrameCoordinates::aligned(100), Version(119), Lsn(applied),
                tail.map(|at| (epoch, Lsn(at)))).unwrap()
        };
        let staged = sample(FrontierEvent::Decided, 9, None);
        assert_eq!(staged, Frontiers { decided: Lsn(19), submitted: Lsn(9), quorum_confirmed: Lsn(9), applied: Lsn(9) });
        let sent = sample(FrontierEvent::Submitted, 9, Some(16));
        assert_eq!(sent, Frontiers { submitted: Lsn(16), ..staged });
        let landed = sample(FrontierEvent::QuorumConfirmed(epoch, Lsn(12)), 9, Some(16));
        assert_eq!(landed, Frontiers { quorum_confirmed: Lsn(12), ..sent });
        let published = sample(FrontierEvent::Applied(epoch), 12, Some(16));
        assert_eq!(published, Frontiers { applied: Lsn(12), ..landed });
        assert_eq!(sample(FrontierEvent::Unknown, 12, Some(16)), published);
        assert_eq!(sample(FrontierEvent::Rewound, 12, None), Frontiers { submitted: Lsn(12), ..published });
        assert_eq!(sample(FrontierEvent::Submitted, 12, Some(16)), published);
        assert_eq!(sample(FrontierEvent::QuorumConfirmed(epoch, Lsn(19)), 12, Some(19)),
            Frontiers { decided: Lsn(19), submitted: Lsn(19), quorum_confirmed: Lsn(19), applied: Lsn(12) });
        assert_eq!(sample(FrontierEvent::Applied(epoch), 19, None),
            Frontiers { decided: Lsn(19), submitted: Lsn(19), quorum_confirmed: Lsn(19), applied: Lsn(19) });
    }

    #[test]
    fn frontiers_do_not_mix_epochs_or_invent_unmapped_positions() {
        let epoch = WriterEpoch(8);
        let old = WriterEpoch(7);
        let sample = |event: FrontierEvent, owner, decided| {
            event.sample(epoch, FrameCoordinates::aligned(100), Version(decided), Lsn(9), Some((owner, Lsn(16))))
        };
        assert_eq!(sample(FrontierEvent::Submitted, old, 119), None);
        assert_eq!(sample(FrontierEvent::QuorumConfirmed(old, Lsn(12)), epoch, 119), None);
        assert_eq!(sample(FrontierEvent::Applied(old), epoch, 119), None);
        assert_eq!(sample(FrontierEvent::Decided, epoch, 99), None);
        assert_eq!(sample(FrontierEvent::Submitted, epoch, 115), None);
        assert_eq!(sample(FrontierEvent::QuorumConfirmed(epoch, Lsn(17)), epoch, 119), None);
    }

    #[test]
    fn a_confirmation_may_equal_but_never_precede_application() {
        let epoch = WriterEpoch(7);
        let sample = |at| FrontierEvent::QuorumConfirmed(epoch, Lsn(at)).sample(
            epoch, FrameCoordinates::aligned(100), Version(109), Lsn(9), None,
        );
        assert_eq!(sample(8), None);
        assert_eq!(sample(9), Some(Frontiers {
            decided: Lsn(9), submitted: Lsn(9), quorum_confirmed: Lsn(9), applied: Lsn(9),
        }));
        assert_eq!(sample(10), None);
    }

    #[test]
    fn refresh_and_redecision_keep_the_original_dequeue_and_replace_only_the_decision_time() {
        let start = Tick::from_std(std::time::Instant::now());
        let tick = |n| start + Duration::from_micros(n);
        let mut time = WriteTime::Queued(start);
        time.dequeue(tick(2));
        time.dequeue(tick(3));
        assert_eq!(time, WriteTime::Serving(tick(2)));
        time.decide(tick(5));
        assert_eq!(time.ready(), Some(tick(5)));
        time.dequeue(tick(7));
        time.decide(tick(11));
        assert_eq!(time, WriteTime::Decided { since: tick(2), ready: tick(11) });
    }

    #[test]
    fn overlapping_claims_integrate_occupancy_and_count_retransmissions() {
        let start = Tick::from_std(std::time::Instant::now());
        let mut time = BurstTime::default();
        time.stage(Duration::from_micros(1), 2);
        time.stage(Duration::from_micros(3), 1);
        time.sent(2, 1);
        time.sent(1, 2);
        time.settled(start, start + Duration::from_micros(10));
        time.settled(start + Duration::from_micros(2), start + Duration::from_micros(11));
        time.sent(1, 1);
        time.settled(start + Duration::from_micros(12), start + Duration::from_micros(15));
        assert_eq!((time.groups, time.writes, time.admitted, time.peak), (3, 4, 3, 2));
        assert_eq!((micros(time.staging), micros(time.longest), micros(time.flight)), (4, 3, 22));
    }
}
