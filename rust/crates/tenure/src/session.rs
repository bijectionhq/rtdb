use rtdb_fold::ready::{Readiness, readiness};

use crate::session_rules::{
    ClaimAdmission, ack_if_applied, admit_claim, can_refuse, can_retake, install_matches,
    may_append, may_serve, retry,
};

use crate::port::{
    AppendError, ClaimRefusal, Epoch, Guard, Head, Plan, Pos, Promise, TenureKind, Time,
};

pub use rtdb_types::kernel::Digest;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Group {
    basis: Pos,
    last: Pos,
    digest: Digest,
}

impl Group {
    pub fn new(basis: Pos, last: Pos, digest: Digest) -> Option<Self> {
        (basis < last).then_some(Self {
            basis,
            last,
            digest,
        })
    }

    pub fn basis(self) -> Pos {
        self.basis
    }

    pub fn at(self) -> Pos {
        Pos(self.basis.0 + 1)
    }

    pub fn last(self) -> Pos {
        self.last
    }

    pub fn digest(self) -> Digest {
        self.digest
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Withdrawal {
    WriterChanged,
    HandoffFenced,
    Unknown,
    Released,
    Regressed,
    EpochExhausted,
    PositionExhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Follower,
    Claiming {
        epoch: Epoch,
        expect: Option<Pos>,
        requested_floor: Pos,
    },
    Install {
        epoch: Epoch,
        cover: Pos,
    },
    Installed {
        epoch: Epoch,
        cover: Pos,
    },
    Writable {
        epoch: Epoch,
        cover: Pos,
    },
    Withdrawn(Withdrawal),
    Ending {
        epoch: Epoch,
        at: Pos,
    },
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    Committed,
    Resend { at: Pos },
    Unknown,
}

pub fn next_epoch(seen: Epoch) -> Option<Epoch> {
    crate::session_rules::next_epoch(seen.0).map(Epoch)
}

pub fn handoff_ok(expect: Option<Pos>, cover: Pos) -> bool {
    crate::session_rules::handoff_ok(expect.map(|pos| pos.0), cover.0)
}

pub fn after_unavailable(
    group: Group,
    head: Pos,
    matched_through: Option<Pos>,
    mine: bool,
) -> Retry {
    use crate::session_rules::Retry as Decision;

    match retry(
        group.basis.0,
        group.last.0,
        head.0,
        matched_through.map(|pos| pos.0),
        mine,
    ) {
        Decision::Committed => Retry::Committed,
        Decision::Resend { at } => Retry::Resend { at: Pos(at) },
        Decision::Unknown => Retry::Unknown,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    WriterChanged,
    Conflict,
    Full,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event<A> {
    Plan(Plan<A>),
    Claimed {
        epoch: Epoch,
        cover: Pos,
    },
    ClaimRefused {
        epoch: Epoch,
        refusal: ClaimRefusal,
    },
    /// The ledger CAS completed for this epoch.
    LedgerInstalled {
        epoch: Epoch,
    },
    LedgerInstallFailed {
        epoch: Epoch,
        current: Option<Epoch>,
    },
    Applied {
        through: Pos,
        stamp: Option<Time>,
    },
    Submitted(Group),
    Committed {
        epoch: Epoch,
        at: Pos,
        last: Pos,
        digest: Digest,
    },
    AppendFailed {
        epoch: Epoch,
        at: Pos,
        digest: Digest,
        error: AppendError,
    },
    Viewed {
        for_epoch: Epoch,
        applied_at_request: Pos,
        head: Head,
        linearizable: bool,
    },
    Confirmed {
        epoch: Epoch,
        head: Head,
        digest: Digest,
        /// The last position whose bytes match the original submission.
        matched_through: Option<Pos>,
    },
    ReleaseCommitted {
        epoch: Epoch,
        at: Pos,
    },
    Ended {
        epoch: Epoch,
        at: Pos,
    },
    ReleaseFailed {
        epoch: Epoch,
        at: Pos,
        error: AppendError,
    },
    Regressed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect<A> {
    Claim {
        epoch: Epoch,
        guard: Guard,
    },
    LedgerInstall {
        epoch: Epoch,
    },
    ReadThrough {
        through: Pos,
    },
    Serve {
        cover: Pos,
        previous_stamp: Option<Time>,
    },
    Append {
        epoch: Epoch,
        at: Pos,
        group: Group,
    },
    Resend {
        epoch: Epoch,
        at: Pos,
        group: Group,
    },
    Confirm {
        epoch: Epoch,
        group: Group,
    },
    Ack {
        group: Group,
    },
    Refuse {
        group: Group,
        code: Refusal,
    },
    ReportUnknown {
        group: Group,
    },
    Release {
        epoch: Epoch,
        at: Pos,
        to: Option<A>,
        retire: bool,
    },
    End {
        epoch: Epoch,
        at: Pos,
    },
    Demote,
    Stop(Withdrawal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Progress {
    Appending {
        at: Pos,
    },
    Checking {
        minimum_match: Pos,
        applied_at_request: Pos,
    },
    Committed,
    Retaking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InFlight {
    group: Group,
    progress: Progress,
    uncertain: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Release<A> {
    Draining { to: Option<A>, retire: bool },
    Appending { at: Pos, retire: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session<A> {
    phase: Phase,
    seen: Epoch,
    applied: Pos,
    stamp: Option<Time>,
    inflight: Option<InFlight>,
    release: Option<Release<A>>,
}

impl<A> Session<A> {
    pub fn follower(seen: Epoch, applied: Pos, stamp: Option<Time>) -> Self {
        Self {
            phase: Phase::Follower,
            seen,
            applied,
            stamp,
            inflight: None,
            release: None,
        }
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    pub fn seen(&self) -> Epoch {
        self.seen
    }

    pub fn applied(&self) -> Pos {
        self.applied
    }

    pub fn installed_writer(&self) -> Option<Epoch> {
        match self.phase {
            Phase::Writable { epoch, .. } => Some(epoch),
            _ => None,
        }
    }

    fn claim(&mut self, expect: Option<Pos>, guard: Guard, actions: &mut Vec<Effect<A>>) {
        match next_epoch(self.seen) {
            Some(epoch) => {
                self.seen = epoch;
                self.phase = Phase::Claiming {
                    epoch,
                    expect,
                    requested_floor: self.applied,
                };
                actions.push(Effect::Claim { epoch, guard });
            }
            None => self.stop(Withdrawal::EpochExhausted, actions),
        }
    }

    fn stop(&mut self, reason: Withdrawal, actions: &mut Vec<Effect<A>>) {
        self.unknown(actions);
        self.release = None;
        self.phase = Phase::Withdrawn(reason);
        actions.push(Effect::Stop(reason));
    }

    fn unknown(&mut self, actions: &mut Vec<Effect<A>>) {
        if let Some(inflight) = self.inflight.take() {
            actions.push(Effect::ReportUnknown {
                group: inflight.group,
            });
        }
    }

    fn displace(&mut self, actions: &mut Vec<Effect<A>>) {
        self.unknown(actions);
        self.release = None;
        self.phase = Phase::Withdrawn(Withdrawal::WriterChanged);
        actions.push(Effect::Demote);
    }

    fn refuse(&mut self, group: Group, code: Refusal, actions: &mut Vec<Effect<A>>) {
        let attempt_was_entire_group = self.inflight.take().is_some_and(|inflight| {
            can_refuse(
                inflight.uncertain,
                inflight.progress == Progress::Appending { at: group.at() },
            )
        });
        if attempt_was_entire_group {
            actions.push(Effect::Refuse { group, code });
        } else {
            actions.push(Effect::ReportUnknown { group });
        }
    }

    fn advance(&mut self, actions: &mut Vec<Effect<A>>) {
        if let Phase::Installed { epoch, cover } = self.phase {
            let verdict = readiness(self.applied.0, cover.0, true, Some(cover.0), cover.0, true);
            if matches!(verdict, Readiness::Writable(_))
                && may_serve(Some(epoch.0), epoch.0, cover.0, self.applied.0)
            {
                self.phase = Phase::Writable { epoch, cover };
                actions.push(Effect::Serve {
                    cover,
                    previous_stamp: self.stamp,
                });
                if let Some(inflight) = self.inflight.as_mut() {
                    let group = inflight.group;
                    inflight.progress = Progress::Appending { at: group.at() };
                    inflight.uncertain = false;
                    actions.push(Effect::Resend {
                        epoch,
                        at: group.at(),
                        group,
                    });
                }
            } else if verdict == Readiness::Regressed {
                self.displace(actions);
            }
        }
        let Phase::Writable { epoch, .. } = self.phase else {
            return;
        };
        if let Some(inflight) = self.inflight {
            let last = inflight.group.last;
            if ack_if_applied(
                last.0,
                self.applied.0,
                inflight.progress == Progress::Committed,
            ) {
                self.inflight = None;
                actions.push(Effect::Ack {
                    group: inflight.group,
                });
            }
        }
        if self.inflight.is_none() {
            if let Some(Release::Draining { .. }) = &self.release {
                let Some(at) = self.applied.0.checked_add(1).map(Pos) else {
                    self.stop(Withdrawal::PositionExhausted, actions);
                    return;
                };
                let Some(Release::Draining { to, retire }) = self.release.take() else {
                    unreachable!()
                };
                self.release = Some(Release::Appending { at, retire });
                actions.push(Effect::Release {
                    epoch,
                    at,
                    to,
                    retire,
                });
            }
        }
    }
}

pub fn step<A>(mut session: Session<A>, event: Event<A>) -> (Session<A>, Vec<Effect<A>>) {
    let mut actions = Vec::new();
    if matches!(
        session.phase,
        Phase::Withdrawn(
            Withdrawal::Regressed | Withdrawal::EpochExhausted | Withdrawal::PositionExhausted
        ) | Phase::Ended
    ) {
        return (session, actions);
    }
    match (session.phase, event) {
        (Phase::Follower | Phase::Withdrawn(_), Event::Plan(Plan::Claim { guard, expect })) => {
            session.claim(expect, guard, &mut actions);
        }
        (
            Phase::Claiming {
                epoch,
                expect,
                requested_floor,
            },
            Event::Claimed {
                epoch: actual,
                cover,
            },
        ) if epoch == actual => match admit_claim(
            epoch.0,
            session.seen.0,
            expect.map(|position| position.0),
            cover.0,
            requested_floor.0,
            session.applied.0,
        ) {
            ClaimAdmission::Displaced => session.displace(&mut actions),
            ClaimAdmission::HandoffFenced => session.stop(Withdrawal::HandoffFenced, &mut actions),
            ClaimAdmission::Regressed => session.stop(Withdrawal::Regressed, &mut actions),
            ClaimAdmission::Install => {
                session.phase = Phase::Install { epoch, cover };
                actions.push(Effect::LedgerInstall { epoch });
            }
        },
        (
            Phase::Claiming { epoch, .. },
            Event::ClaimRefused {
                epoch: actual,
                refusal,
            },
        ) if epoch == actual => match refusal {
            ClaimRefusal::Fenced(Promise { current, .. }) => {
                session.seen = session.seen.max(current);
                session.displace(&mut actions);
            }
            ClaimRefusal::Active => {
                session.unknown(&mut actions);
                session.phase = Phase::Follower;
            }
            ClaimRefusal::Ended => {
                session.unknown(&mut actions);
                session.phase = Phase::Ended;
            }
            ClaimRefusal::Unavailable => session.stop(Withdrawal::Unknown, &mut actions),
        },
        (Phase::Install { epoch, cover }, Event::LedgerInstalled { epoch: installed })
            if install_matches(epoch.0, installed.0) =>
        {
            session.phase = Phase::Installed { epoch, cover };
            if session.applied < cover {
                actions.push(Effect::ReadThrough { through: cover });
            }
            session.advance(&mut actions);
        }
        (
            Phase::Install { epoch, .. },
            Event::LedgerInstallFailed {
                epoch: failed,
                current,
            },
        ) if epoch == failed => {
            if let Some(current) = current {
                session.seen = session.seen.max(current);
                session.displace(&mut actions);
            } else {
                session.stop(Withdrawal::Unknown, &mut actions);
            }
        }
        (_, Event::Applied { through, stamp }) if through > session.applied => {
            if stamp
                .zip(session.stamp)
                .is_some_and(|(next, previous)| next < previous)
            {
                session.stop(Withdrawal::Regressed, &mut actions);
            } else {
                session.applied = through;
                session.stamp = stamp.or(session.stamp);
                session.advance(&mut actions);
            }
        }
        (Phase::Writable { epoch, .. }, Event::Submitted(group))
            if session.inflight.is_none()
                && session.release.is_none()
                && may_append(
                    session.installed_writer().map(|epoch| epoch.0),
                    epoch.0,
                    group.basis.0,
                    session.applied.0,
                ) =>
        {
            let at = group.at();
            session.inflight = Some(InFlight {
                group,
                progress: Progress::Appending { at },
                uncertain: false,
            });
            actions.push(Effect::Append { epoch, at, group });
        }
        (
            Phase::Writable { epoch, .. },
            Event::Committed {
                epoch: actual,
                at,
                last,
                digest,
            },
        ) if epoch == actual => {
            if let Some(inflight) = session.inflight.as_mut() {
                if inflight.group.digest == digest
                    && inflight.group.last == last
                    && inflight.progress == (Progress::Appending { at })
                {
                    inflight.progress = Progress::Committed;
                    session.advance(&mut actions);
                }
            }
        }
        (
            Phase::Writable { epoch, .. },
            Event::AppendFailed {
                epoch: actual,
                at,
                digest,
                error,
            },
        ) if epoch == actual => {
            if let Some(inflight) = session.inflight {
                if inflight.group.digest == digest
                    && inflight.progress == (Progress::Appending { at })
                {
                    session.append_failed(epoch, inflight.group, at, error, &mut actions);
                }
            }
        }
        (
            _,
            Event::Viewed {
                for_epoch,
                applied_at_request,
                head,
                linearizable,
            },
        ) => {
            session.observe(
                for_epoch,
                applied_at_request,
                head,
                linearizable,
                &mut actions,
            );
        }
        (
            Phase::Writable { epoch, .. },
            Event::Confirmed {
                epoch: actual,
                head,
                digest,
                matched_through,
            },
        ) if epoch == actual => {
            session.confirmed(epoch, head, digest, matched_through, &mut actions);
        }
        (Phase::Writable { .. }, Event::Plan(Plan::Release { to, retire }))
            if session.release.is_none() =>
        {
            session.release = Some(Release::Draining { to, retire });
            session.advance(&mut actions);
        }
        (Phase::Writable { epoch, .. }, Event::ReleaseCommitted { epoch: actual, at })
            if epoch == actual =>
        {
            if let Some(Release::Appending {
                at: expected,
                retire,
            }) = session.release
            {
                if at == expected {
                    session.release = None;
                    session.phase = if retire {
                        actions.push(Effect::End { epoch, at });
                        Phase::Ending { epoch, at }
                    } else {
                        Phase::Withdrawn(Withdrawal::Released)
                    };
                    actions.push(Effect::Demote);
                }
            }
        }
        (
            Phase::Writable { epoch, .. },
            Event::ReleaseFailed {
                epoch: actual,
                at,
                error,
            },
        ) if epoch == actual => {
            if matches!(session.release, Some(Release::Appending { at: expected, .. }) if expected == at)
            {
                match error {
                    AppendError::Fenced(Promise { current, .. }) => {
                        session.seen = session.seen.max(current);
                        session.displace(&mut actions);
                    }
                    AppendError::Conflict | AppendError::Unavailable => {
                        session.stop(Withdrawal::Unknown, &mut actions)
                    }
                    AppendError::Full => session.release = None,
                    AppendError::Ended => {
                        session.release = None;
                        session.phase = Phase::Ended;
                        actions.push(Effect::Demote);
                    }
                }
            }
        }
        (
            Phase::Ending { epoch, at },
            Event::Ended {
                epoch: actual,
                at: terminal,
            },
        ) if epoch == actual && at == terminal => {
            session.phase = Phase::Ended;
        }
        (_, Event::Regressed) => session.stop(Withdrawal::Regressed, &mut actions),
        _ => {}
    }
    (session, actions)
}

impl<A> Session<A> {
    fn append_failed(
        &mut self,
        epoch: Epoch,
        group: Group,
        at: Pos,
        error: AppendError,
        actions: &mut Vec<Effect<A>>,
    ) {
        match error {
            AppendError::Unavailable => {
                self.inflight = Some(InFlight {
                    group,
                    progress: Progress::Checking {
                        minimum_match: Pos(at.0 - 1),
                        applied_at_request: self.applied,
                    },
                    uncertain: true,
                });
                actions.push(Effect::Confirm { epoch, group });
            }
            AppendError::Fenced(Promise { current, tenure }) => {
                self.seen = self.seen.max(current);
                if can_retake(
                    true,
                    at == group.at(),
                    tenure == TenureKind::Custody,
                    self.applied.0,
                    group.basis.0,
                ) {
                    self.inflight = Some(InFlight {
                        group,
                        progress: Progress::Retaking,
                        uncertain: true,
                    });
                    self.claim(Some(group.basis), Guard::None, actions);
                } else {
                    self.refuse(group, Refusal::WriterChanged, actions);
                    self.displace(actions);
                }
            }
            AppendError::Conflict => {
                self.refuse(group, Refusal::Conflict, actions);
                self.displace(actions);
            }
            AppendError::Full => {
                let uncertain = self.inflight.is_some_and(|inflight| inflight.uncertain);
                self.refuse(group, Refusal::Full, actions);
                if uncertain {
                    self.stop(Withdrawal::Unknown, actions);
                } else {
                    self.advance(actions);
                }
            }
            AppendError::Ended => {
                self.refuse(group, Refusal::Ended, actions);
                self.release = None;
                self.phase = Phase::Ended;
                actions.push(Effect::Demote);
            }
        }
    }

    fn observe(
        &mut self,
        for_epoch: Epoch,
        applied_at_request: Pos,
        head: Head,
        linearizable: bool,
        actions: &mut Vec<Effect<A>>,
    ) {
        self.seen = self.seen.max(head.epoch);
        if !linearizable {
            return;
        }
        if head.head < applied_at_request {
            self.stop(Withdrawal::Regressed, actions);
            return;
        }
        if head.ended {
            self.unknown(actions);
            self.release = None;
            self.phase = Phase::Ended;
            actions.push(Effect::Demote);
            return;
        }
        let epoch = match self.phase {
            Phase::Install { epoch, .. }
            | Phase::Installed { epoch, .. }
            | Phase::Writable { epoch, .. } => epoch,
            _ => return,
        };
        if head.epoch > epoch || (for_epoch == epoch && !head.mine) {
            self.displace(actions);
        }
    }

    fn confirmed(
        &mut self,
        epoch: Epoch,
        head: Head,
        digest: Digest,
        matched_through: Option<Pos>,
        actions: &mut Vec<Effect<A>>,
    ) {
        self.seen = self.seen.max(head.epoch);
        let Some(InFlight {
            group,
            progress:
                Progress::Checking {
                    minimum_match,
                    applied_at_request,
                },
            ..
        }) = self.inflight
        else {
            return;
        };
        if group.digest != digest {
            return;
        }
        if head.head < applied_at_request {
            self.stop(Withdrawal::Regressed, actions);
            return;
        }
        let mine = head.mine && head.epoch == epoch && self.seen == epoch && !head.ended;
        let matched = matched_through.filter(|matched| *matched >= minimum_match);
        match after_unavailable(group, head.head, matched, mine) {
            Retry::Committed if mine => {
                self.inflight = Some(InFlight {
                    group,
                    progress: Progress::Committed,
                    uncertain: true,
                });
                self.advance(actions);
            }
            Retry::Resend { at } => {
                self.inflight = Some(InFlight {
                    group,
                    progress: Progress::Appending { at },
                    uncertain: true,
                });
                actions.push(Effect::Resend { epoch, at, group });
            }
            Retry::Committed | Retry::Unknown => self.stop(Withdrawal::Unknown, actions),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::Timestamp;

    use super::*;

    fn claim(session: Session<()>) -> Session<()> {
        step(
            session,
            Event::Plan(Plan::Claim {
                guard: Guard::None,
                expect: None,
            }),
        )
        .0
    }

    fn writable() -> Session<()> {
        let session = claim(Session::follower(Epoch(0), Pos(0), None));
        let session = step(
            session,
            Event::Claimed {
                epoch: Epoch(1),
                cover: Pos(0),
            },
        )
        .0;
        step(session, Event::LedgerInstalled { epoch: Epoch(1) }).0
    }

    fn viewed(epoch: u64, head: u64) -> Head {
        Head {
            head: Pos(head),
            epoch: Epoch(epoch),
            tenure: Some(TenureKind::Writer),
            mine: true,
            ended: false,
        }
    }

    fn fail(
        session: Session<()>,
        at: u64,
        group: Group,
        error: AppendError,
    ) -> (Session<()>, Vec<Effect<()>>) {
        step(
            session,
            Event::AppendFailed {
                epoch: Epoch(1),
                at: Pos(at),
                digest: group.digest(),
                error,
            },
        )
    }

    #[test]
    fn serve_and_append_follow_matching_ledger_install_and_exact_catch_up() {
        let candidate = claim(Session::follower(Epoch(4), Pos(0), None));
        let (candidate, effects) = step(
            candidate,
            Event::Claimed {
                epoch: Epoch(5),
                cover: Pos(4),
            },
        );
        assert_eq!(effects, [Effect::LedgerInstall { epoch: Epoch(5) }]);
        let (candidate, effects) = step(
            candidate,
            Event::Applied {
                through: Pos(4),
                stamp: Some(Timestamp(31)),
            },
        );
        assert!(effects.is_empty());
        let group = Group::new(Pos(4), Pos(5), [7; 32]).unwrap();
        let (candidate, effects) = step(candidate, Event::Submitted(group));
        assert!(effects.is_empty());
        let (candidate, effects) = step(candidate, Event::LedgerInstalled { epoch: Epoch(4) });
        assert!(effects.is_empty());
        assert_eq!(candidate.installed_writer(), None);
        let (writer, effects) = step(candidate, Event::LedgerInstalled { epoch: Epoch(5) });
        assert_eq!(writer.installed_writer(), Some(Epoch(5)));
        assert_eq!(
            effects,
            [Effect::Serve {
                cover: Pos(4),
                previous_stamp: Some(Timestamp(31))
            }]
        );
        assert_eq!(
            step(writer, Event::Submitted(group)).1,
            [Effect::Append {
                epoch: Epoch(5),
                at: Pos(5),
                group
            }]
        );
    }

    #[test]
    fn observed_later_epoch_prevents_a_delayed_claim_from_installing() {
        let candidate = claim(Session::follower(Epoch(0), Pos(0), None));
        let (candidate, effects) = step(
            candidate,
            Event::Viewed {
                for_epoch: Epoch(1),
                applied_at_request: Pos(0),
                head: Head {
                    mine: false,
                    ..viewed(2, 0)
                },
                linearizable: true,
            },
        );
        assert!(effects.is_empty());
        let (displaced, effects) = step(
            candidate,
            Event::Claimed {
                epoch: Epoch(1),
                cover: Pos(0),
            },
        );
        assert_eq!(effects, [Effect::Demote]);
        assert_eq!(displaced.installed_writer(), None);
        assert_eq!(claim(displaced).seen(), Epoch(3));
    }

    #[test]
    fn advancing_through_control_records_preserves_the_predecessor_stamp() {
        let follower = Session::follower(Epoch(3), Pos(2), Some(Timestamp(900)));
        let follower = step(
            follower,
            Event::Applied {
                through: Pos(5),
                stamp: None,
            },
        )
        .0;
        let claiming = claim(follower);
        let installing = step(
            claiming,
            Event::Claimed {
                epoch: Epoch(4),
                cover: Pos(5),
            },
        )
        .0;
        let (writer, effects) = step(installing, Event::LedgerInstalled { epoch: Epoch(4) });
        assert_eq!(
            effects,
            [Effect::Serve {
                cover: Pos(5),
                previous_stamp: Some(Timestamp(900))
            }]
        );
        let (_, effects) = step(
            writer,
            Event::Applied {
                through: Pos(6),
                stamp: Some(Timestamp(899)),
            },
        );
        assert_eq!(effects, [Effect::Stop(Withdrawal::Regressed)]);
    }

    #[test]
    fn ack_waits_for_matching_own_read_back_and_apply() {
        let group = Group::new(Pos(0), Pos(1), [1; 32]).unwrap();
        let session = step(writable(), Event::Submitted(group)).0;
        let (session, effects) = step(
            session,
            Event::Committed {
                epoch: Epoch(2),
                at: Pos(1),
                last: Pos(1),
                digest: group.digest(),
            },
        );
        assert!(effects.is_empty());
        let (session, effects) = step(
            session,
            Event::Committed {
                epoch: Epoch(1),
                at: Pos(1),
                last: Pos(1),
                digest: [0; 32],
            },
        );
        assert!(effects.is_empty());
        let (session, effects) = step(
            session,
            Event::Committed {
                epoch: Epoch(1),
                at: Pos(1),
                last: Pos(1),
                digest: group.digest(),
            },
        );
        assert!(effects.is_empty());
        let (session, effects) = step(
            session,
            Event::Applied {
                through: Pos(1),
                stamp: Some(Timestamp(5)),
            },
        );
        assert_eq!(effects, [Effect::Ack { group }]);
        assert!(
            step(
                session,
                Event::Committed {
                    epoch: Epoch(1),
                    at: Pos(1),
                    last: Pos(1),
                    digest: group.digest()
                }
            )
            .1
            .is_empty()
        );
    }

    #[test]
    fn unavailable_requires_identity_and_a_later_fence_keeps_the_outcome_unknown() {
        let group = Group::new(Pos(0), Pos(2), [1; 32]).unwrap();
        let inserted = step(writable(), Event::Submitted(group)).0;
        let (checking, effects) = fail(inserted.clone(), 1, group, AppendError::Unavailable);
        assert_eq!(
            effects,
            [Effect::Confirm {
                epoch: Epoch(1),
                group
            }]
        );
        let (_, effects) = step(
            checking.clone(),
            Event::Confirmed {
                epoch: Epoch(1),
                head: viewed(1, 2),
                digest: group.digest(),
                matched_through: None,
            },
        );
        assert_eq!(
            effects,
            [
                Effect::ReportUnknown { group },
                Effect::Stop(Withdrawal::Unknown)
            ]
        );
        let (retrying, effects) = step(
            checking,
            Event::Confirmed {
                epoch: Epoch(1),
                head: viewed(1, 0),
                digest: group.digest(),
                matched_through: Some(Pos(0)),
            },
        );
        assert_eq!(
            effects,
            [Effect::Resend {
                epoch: Epoch(1),
                at: Pos(1),
                group
            }]
        );
        let fenced = AppendError::Fenced(Promise {
            current: Epoch(2),
            tenure: TenureKind::Writer,
        });
        assert_eq!(
            fail(retrying, 1, group, fenced).1,
            [Effect::ReportUnknown { group }, Effect::Demote]
        );
        assert_eq!(
            fail(inserted, 1, group, fenced).1,
            [
                Effect::Refuse {
                    group,
                    code: Refusal::WriterChanged
                },
                Effect::Demote
            ]
        );
    }

    #[test]
    fn matching_durable_prefix_retries_only_the_identical_remainder() {
        let group = Group::new(Pos(0), Pos(2), [1; 32]).unwrap();
        let session = step(writable(), Event::Submitted(group)).0;
        let (checking, _) = fail(session, 1, group, AppendError::Unavailable);
        let (retrying, effects) = step(
            checking,
            Event::Confirmed {
                epoch: Epoch(1),
                head: viewed(1, 1),
                digest: group.digest(),
                matched_through: Some(Pos(1)),
            },
        );
        assert_eq!(
            effects,
            [Effect::Resend {
                epoch: Epoch(1),
                at: Pos(2),
                group
            }]
        );
        let (applied, effects) = step(
            retrying,
            Event::Applied {
                through: Pos(2),
                stamp: Some(Timestamp(9)),
            },
        );
        assert!(effects.is_empty());
        assert_eq!(
            step(
                applied,
                Event::Committed {
                    epoch: Epoch(1),
                    at: Pos(2),
                    last: Pos(2),
                    digest: group.digest()
                }
            )
            .1,
            [Effect::Ack { group }]
        );
    }

    #[test]
    fn custody_retake_requires_exact_basis_and_new_install() {
        let group = Group::new(Pos(0), Pos(1), [1; 32]).unwrap();
        let session = step(writable(), Event::Submitted(group)).0;
        let (claiming, effects) = fail(
            session,
            1,
            group,
            AppendError::Fenced(Promise {
                current: Epoch(3),
                tenure: TenureKind::Custody,
            }),
        );
        assert_eq!(
            effects,
            [Effect::Claim {
                epoch: Epoch(4),
                guard: Guard::None
            }]
        );
        let (_, effects) = step(
            claiming.clone(),
            Event::Claimed {
                epoch: Epoch(4),
                cover: Pos(1),
            },
        );
        assert_eq!(
            effects,
            [
                Effect::ReportUnknown { group },
                Effect::Stop(Withdrawal::HandoffFenced)
            ]
        );
        let (installing, effects) = step(
            claiming,
            Event::Claimed {
                epoch: Epoch(4),
                cover: Pos(0),
            },
        );
        assert_eq!(effects, [Effect::LedgerInstall { epoch: Epoch(4) }]);
        assert_eq!(
            step(installing, Event::LedgerInstalled { epoch: Epoch(4) }).1,
            [
                Effect::Serve {
                    cover: Pos(0),
                    previous_stamp: None
                },
                Effect::Resend {
                    epoch: Epoch(4),
                    at: Pos(1),
                    group
                }
            ]
        );
    }

    #[test]
    fn a_delayed_head_is_compared_to_its_invocation_cut() {
        let follower = Session::follower(Epoch(0), Pos(4), Some(Timestamp(10)));
        let (follower, effects) = step(
            follower,
            Event::Viewed {
                for_epoch: Epoch(0),
                applied_at_request: Pos(3),
                head: viewed(1, 3),
                linearizable: true,
            },
        );
        assert!(effects.is_empty());
        let (stopped, effects) = step(
            follower,
            Event::Viewed {
                for_epoch: Epoch(0),
                applied_at_request: Pos(4),
                head: viewed(1, 3),
                linearizable: true,
            },
        );
        assert_eq!(effects, [Effect::Stop(Withdrawal::Regressed)]);
        assert_eq!(
            claim(stopped).phase(),
            Phase::Withdrawn(Withdrawal::Regressed)
        );
    }

    #[test]
    fn retirement_drains_group_and_orders_end_after_release_read_back() {
        let group = Group::new(Pos(0), Pos(1), [1; 32]).unwrap();
        let writing = step(writable(), Event::Submitted(group)).0;
        let (draining, effects) = step(
            writing,
            Event::Plan(Plan::Release {
                to: None,
                retire: true,
            }),
        );
        assert!(effects.is_empty());
        let draining = step(
            draining,
            Event::Applied {
                through: Pos(1),
                stamp: Some(Timestamp(3)),
            },
        )
        .0;
        let (releasing, effects) = step(
            draining,
            Event::Committed {
                epoch: Epoch(1),
                at: Pos(1),
                last: Pos(1),
                digest: group.digest(),
            },
        );
        assert_eq!(
            effects,
            [
                Effect::Ack { group },
                Effect::Release {
                    epoch: Epoch(1),
                    at: Pos(2),
                    to: None,
                    retire: true
                }
            ]
        );
        assert_eq!(
            step(
                releasing,
                Event::ReleaseCommitted {
                    epoch: Epoch(1),
                    at: Pos(2)
                }
            )
            .1,
            [
                Effect::End {
                    epoch: Epoch(1),
                    at: Pos(2)
                },
                Effect::Demote
            ]
        );
    }
}
