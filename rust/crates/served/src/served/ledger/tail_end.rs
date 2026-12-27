//! What a head, or the lineage below it, says of the end of a segment that a reader served from, and
//! what that settles for the reader's claim.

use {logkeeper_contract::{Lsn, Member, SegmentId, Checkpoint, CheckpointEvidence, SegmentHeader}, logkeeper_proto::{DurablePoint, EndCause, Head, LossCertificate, Predecessor, SegmentGenesis}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail_end_step;
use tail_end_step::LossSource;

/// What a head, or a genesis predecessor on its lineage, says of the segment
/// a reader served from.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum TailEnd {
    /// The head still names the segment: its end is not recorded yet, and no
    /// claim is settled.
    Open,
    /// The segment's own end, recorded with no declared loss: a claim at or
    /// below `end` survives; one above it is left open.
    Through { end: Lsn },
    /// The segment was sealed for good with no declared loss: every claim
    /// survives.
    Survives,
    /// A declared loss of the segment, whose durable point holds the log
    /// through `frontier` ([`logkeeper_proto::DurablePoint::through`]).
    Lost { frontier: Lsn },
    /// The segment's end lies further back on the lineage: read the genesis
    /// of `segment` (over `members`) and judge its predecessor with
    /// [`TailEnd::of_predecessor`].
    Before { segment: SegmentId, members: Vec<Member> },
    /// The lineage starts at the log's birth without meeting the
    /// segment: the head is older than the claim, or of another lineage. The
    /// claim stays open.
    Unrelated,
}

/// What a settlement decided for one tail.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum TailSettled {
    /// The segment's end is not known: the claim is kept for the next
    /// settlement.
    Open,
    /// The surviving end keeps every claim through `through`.
    Kept { through: Lsn },
    /// A declared loss with this frontier ends the segment: the Fold judges
    /// the claim by `lossVerdict`, now and for every later claim.
    Revoked { frontier: Lsn },
    /// The tail is already final: nothing to record.
    Final,
}

#[cfg(verus_keep_ghost)]
verus! {
impl TailEnd {
    /// The end lies further back, at `segment` over a copy of `members`.
    pub open spec fn sends_to<R: Fn(&Vec<Member>) -> Vec<Member>>(
        self, segment: SegmentId, members: Vec<Member>, roster: R,
    ) -> bool {
        self matches TailEnd::Before { segment: older, members: named }
            && older == segment && call_ensures(roster, (&members,), named)
    }

    /// `out` is what this end settles for a standing claim at `claim`.
    pub(crate) open spec fn settles(self, claim: Lsn, out: TailSettled) -> bool {
        out == match self {
            TailEnd::Open | TailEnd::Before { .. } | TailEnd::Unrelated => TailSettled::Open,
            TailEnd::Through { end } =>
                if claim.0 <= end.0 { TailSettled::Kept { through: end } } else { TailSettled::Open },
            TailEnd::Survives => TailSettled::Kept { through: claim },
            TailEnd::Lost { frontier } => TailSettled::Revoked { frontier },
        }
    }

    pub open spec fn tells_checkpoint<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        self, segment: SegmentId, cp: Checkpoint, name: N, roster: R,
    ) -> bool {
        exists|id: SegmentId| #[trigger] call_ensures(name, (&cp.header(),), id) && if id == segment {
            self == (TailEnd::Through { end: cp.through })
        } else {
            self.sends_to(id, cp.header().members, roster)
        }
    }

    pub open spec fn tells_durable<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        self, segment: SegmentId, durable: DurablePoint, name: N, roster: R,
    ) -> bool {
        match durable {
            DurablePoint::Empty => self is Unrelated,
            DurablePoint::Checkpoint(cp) => self.tells_checkpoint(segment, *cp, name, roster),
        }
    }

    pub open spec fn tells_loss<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        self, segment: SegmentId, durable: DurablePoint, certificate: LossCertificate, name: N, roster: R,
    ) -> bool {
        if certificate.segment == segment {
            self matches TailEnd::Lost { frontier } && frontier.0 == durable.end()
        } else {
            match durable {
                DurablePoint::Checkpoint(cp) if cp.evidence is Sealed => {
                    exists|id: SegmentId| #[trigger] call_ensures(name, (&cp.header(),), id) && if id == segment {
                        self == (TailEnd::Through { end: cp.through })
                    } else {
                        self.sends_to(certificate.segment, certificate.members, roster)
                    }
                }
                _ => self.sends_to(certificate.segment, certificate.members, roster),
            }
        }
    }

    pub open spec fn tells_predecessor<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        self, segment: SegmentId, predecessor: Predecessor, name: N, roster: R,
    ) -> bool {
        match predecessor {
            Predecessor::Empty { .. } => self is Unrelated,
            Predecessor::Checkpoint(cp) => self.tells_checkpoint(segment, *cp, name, roster),
            Predecessor::Segment { id, end, members, .. } => if id == segment {
                self == (TailEnd::Through { end })
            } else {
                self.sends_to(id, members, roster)
            },
        }
    }

    pub open spec fn tells_head<
        G: Fn(&SegmentGenesis) -> SegmentId, N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>,
    >(self, segment: SegmentId, head: Head, last_name: G, name: N, roster: R) -> bool {
        match head {
            Head::Open { segment: current, genesis, .. } => if current == segment {
                self is Open
            } else {
                self.tells_predecessor(segment, genesis.predecessor, name, roster)
            },
            Head::Sealed { proof, .. } => self.tells_durable(segment, proof, name, roster),
            Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } =>
                exists|id: SegmentId| #[trigger] call_ensures(last_name, (&*last,), id) && if id == segment {
                    self is Survives
                } else {
                    self.tells_predecessor(segment, last.predecessor, name, roster)
                },
            Head::Ended { cause: EndCause::Closed { proof, last: None, .. }, .. } =>
                self.tells_durable(segment, proof, name, roster),
            Head::Ended { cause: EndCause::Lost { durable, certificate }, .. } =>
                self.tells_loss(segment, durable, certificate, name, roster),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TailEnd {
    /// [`TailEnd::of`]. The callbacks name a genesis and a header, and copy a member list.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|g: &SegmentGenesis| #[trigger] call_requires(last_name, (g,)),
            forall|h: &SegmentHeader| #[trigger] call_requires(name, (h,)),
            forall|m: &Vec<Member>| #[trigger] call_requires(roster, (m,)),
        ensures out.tells_head(segment, *head, last_name, name, roster),
    ))]
    pub(crate) fn in_head<
        G: Fn(&SegmentGenesis) -> SegmentId, N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>,
    >(segment: SegmentId, head: &Head, last_name: G, name: N, roster: R) -> Self {
        match head {
            Head::Open { segment: current, genesis, .. } => {
                if tail_end_step::names_served(current.0, segment.0) {
                    TailEnd::Open
                } else {
                    Self::in_predecessor(segment, &genesis.predecessor, name, roster)
                }
            }
            Head::Sealed { proof, .. } => Self::in_durable(segment, proof, name, roster),
            Head::Ended { cause, .. } => match cause {
                EndCause::Closed { last: Some(last), .. } => {
                    let id = last_name(&**last);
                    if tail_end_step::names_served(id.0, segment.0) {
                        TailEnd::Survives
                    } else {
                        Self::in_predecessor(segment, &last.predecessor, name, roster)
                    }
                }
                EndCause::Closed { proof, last: None, .. } => Self::in_durable(segment, proof, name, roster),
                EndCause::Lost { durable, certificate } => Self::in_loss(segment, durable, certificate, name, roster),
            },
        }
    }

    /// [`TailEnd::of_predecessor`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|h: &SegmentHeader| #[trigger] call_requires(name, (h,)),
            forall|m: &Vec<Member>| #[trigger] call_requires(roster, (m,)),
        ensures out.tells_predecessor(segment, *predecessor, name, roster),
    ))]
    pub(crate) fn in_predecessor<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        segment: SegmentId, predecessor: &Predecessor, name: N, roster: R,
    ) -> Self {
        match predecessor {
            Predecessor::Segment { id, end, members, .. } => {
                if tail_end_step::names_served(id.0, segment.0) {
                    TailEnd::Through { end: *end }
                } else {
                    TailEnd::Before { segment: *id, members: roster(members) }
                }
            }
            Predecessor::Checkpoint(cp) => Self::in_checkpoint(segment, &**cp, name, roster),
            Predecessor::Empty { .. } => TailEnd::Unrelated,
        }
    }

    /// The end of `segment` as the evidence of a cut records it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|h: &SegmentHeader| #[trigger] call_requires(name, (h,)),
            forall|m: &Vec<Member>| #[trigger] call_requires(roster, (m,)),
        ensures out.tells_durable(segment, *durable, name, roster),
    ))]
    pub(crate) fn in_durable<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        segment: SegmentId, durable: &DurablePoint, name: N, roster: R,
    ) -> Self {
        match durable {
            DurablePoint::Empty => TailEnd::Unrelated,
            DurablePoint::Checkpoint(cp) => Self::in_checkpoint(segment, &**cp, name, roster),
        }
    }

    /// The end of `segment` as a declared loss records it.
    ///
    /// - A certificate naming `segment`: the loss's frontier, over which [`logkeeper_proto::LostClaim::covered`] is
    ///   computed too.
    /// - Another one, over a `Sealed` checkpoint of `segment`: its recorded end. The lost segment had replaced it, and its
    ///   keepers may all be gone.
    /// - Another one: further back, at the lost segment.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|h: &SegmentHeader| #[trigger] call_requires(name, (h,)),
            forall|m: &Vec<Member>| #[trigger] call_requires(roster, (m,)),
        ensures out.tells_loss(segment, *durable, *certificate, name, roster),
    ))]
    pub(crate) fn in_loss<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        segment: SegmentId, durable: &DurablePoint, certificate: &LossCertificate, name: N, roster: R,
    ) -> Self {
        let checkpoint = match durable {
            DurablePoint::Empty => None,
            DurablePoint::Checkpoint(cp) => Some((matches!(cp.evidence, CheckpointEvidence::Sealed { .. }), &**cp)),
        };
        match tail_end_step::loss_source(certificate.segment.0, segment.0, checkpoint) {
            LossSource::Frontier => return TailEnd::Lost { frontier: durable.through() },
            LossSource::InspectSeal(cp) => {
                let id = name(cp.genesis());
                if tail_end_step::names_served(id.0, segment.0) {
                    return TailEnd::Through { end: cp.through };
                }
            }
            LossSource::Walk => {}
        }
        TailEnd::Before { segment: certificate.segment, members: roster(&certificate.members) }
    }

    /// The end of `segment` as a checkpoint records it. A checkpoint of
    /// `segment` sealed by a quorum fence records its end (`through`); one of
    /// another segment sends the walk to that segment. A committed (flush)
    /// checkpoint of `segment` records a point it holds, not its end: a claim
    /// at or below it survives, one above it stays open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            call_requires(name, (&checkpoint.header(),)),
            forall|m: &Vec<Member>| #[trigger] call_requires(roster, (m,)),
        ensures out.tells_checkpoint(segment, *checkpoint, name, roster),
    ))]
    pub(crate) fn in_checkpoint<N: Fn(&SegmentHeader) -> SegmentId, R: Fn(&Vec<Member>) -> Vec<Member>>(
        segment: SegmentId, checkpoint: &Checkpoint, name: N, roster: R,
    ) -> Self {
        let header = checkpoint.genesis();
        let id = name(header);
        if tail_end_step::names_served(id.0, segment.0) {
            TailEnd::Through { end: checkpoint.through }
        } else {
            TailEnd::Before { segment: id, members: roster(&header.members) }
        }
    }

    /// What this end settles for a tail whose standing claim is at `claim`. Nothing is left to settle of a tail
    /// that is `settled`, or that has no claim.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        settled || claim is None ==> out is Final,
        !settled && claim is Some ==> self.settles(claim->Some_0, out),
    ))]
    pub(crate) fn judged_for(&self, settled: bool, claim: Option<Lsn>) -> TailSettled {
        match claim {
            Some(claim) if !settled => self.judged(claim),
            _ => TailSettled::Final,
        }
    }

    /// What this end settles for a standing claim at `claim`. A loss is recorded whatever the claim
    /// is: it judges every later one too.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.settles(claim, out)))]
    pub(crate) fn judged(&self, claim: Lsn) -> TailSettled {
        match self {
            TailEnd::Open | TailEnd::Before { .. } | TailEnd::Unrelated => TailSettled::Open,
            TailEnd::Through { end } => {
                if tail_end_step::covers(claim.0, end.0) { TailSettled::Kept { through: *end } } else { TailSettled::Open }
            }
            TailEnd::Survives => TailSettled::Kept { through: claim },
            TailEnd::Lost { frontier } => TailSettled::Revoked { frontier: *frontier },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TailSettled {
    /// The record that settles the tail: `kept` and `revoked` write it. `None`: the end decides nothing yet, or
    /// the tail is settled already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|at: Lsn| #[trigger] call_requires(kept, (at,)),
            forall|at: Lsn| #[trigger] call_requires(revoked, (at,)),
        ensures match self {
            TailSettled::Open | TailSettled::Final => out is None,
            TailSettled::Kept { through } => out is Some && call_ensures(kept, (through,), out->Some_0),
            TailSettled::Revoked { frontier } => out is Some && call_ensures(revoked, (frontier,), out->Some_0),
        },
    ))]
    pub(crate) fn recorded<R, K: FnOnce(Lsn) -> R, V: FnOnce(Lsn) -> R>(self, kept: K, revoked: V) -> Option<R> {
        match self {
            TailSettled::Open | TailSettled::Final => None,
            TailSettled::Kept { through } => Some(kept(through)),
            TailSettled::Revoked { frontier } => Some(revoked(frontier)),
        }
    }
}
