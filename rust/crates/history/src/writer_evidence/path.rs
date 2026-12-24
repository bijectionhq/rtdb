//! Writer evidence admitted under one header and one segment limit.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{
    BatchSeal, Checkpoint, CheckpointEvidence, Digest32, Lsn, SegmentGenesis, SegmentHeader, SegmentId, SignKind,
    chain_base, verify_signature,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum SealVerificationError {
    BadSignature,
    BadSpan,
}

/// A writer seal that verified under its segment's genesis.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct VerifiedSeal {
    segment: SegmentId,
    seal: BatchSeal,
}

/// A batch end with its chain digest, including the point before a segment's first batch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct BatchEnd {
    pub segment: SegmentId,
    pub last: Lsn,
    pub chain: Digest32,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub open spec fn seeded<C: Fn(SegmentId) -> Digest32>(initial: C, segment: SegmentId, seed: Digest32) -> bool {
    forall|answer: Digest32| #[trigger] initial.ensures((segment,), answer) ==> answer == seed
}

pub open spec fn verdict<F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool>(
    seal: &BatchSeal, segment: SegmentId, key: &Digest32, verify: F, signed: bool,
) -> bool {
    !seal.verification(segment, key, verify, !signed)
}

/// The seal is signed for `segment` under `key`, and it spans a batch that a segment of this base and cutoff can have.
pub open spec fn shown<C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool>(
    seal: &BatchSeal, segment: SegmentId, base: Lsn, limit: Lsn, key: &Digest32, initial: C, verify: F,
) -> bool {
    seal.fits(base, limit) && seal.anchored(base, segment, initial) && seal.verification(segment, key, verify, true)
}

/// Why the seal is not `shown`: the check of its signature refused it, or it does not fit.
pub open spec fn unshown<C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool>(
    seal: &BatchSeal, segment: SegmentId, base: Lsn, limit: Lsn, key: &Digest32, initial: C, verify: F,
) -> bool {
    seal.verification(segment, key, verify, false) || !seal.fits(base, limit) || seal.different_seed(base, segment, initial)
}

/// What `VerifiedSeal::verify` answers. The segment is one that `identify` names for this genesis, and the key, the base
/// and the cutoff are those of the genesis.
pub open spec fn checked_under<
    I: Fn(&SegmentGenesis) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
>(
    genesis: &SegmentGenesis, seal: &BatchSeal, out: Result<VerifiedSeal, SealVerificationError>,
    identify: I, initial: C, verify: F,
) -> bool {
    exists|segment: SegmentId| #[trigger] identify.ensures((genesis,), segment) && match out {
        Ok(verified) => {
            &&& verified.value() == *seal && verified.tip().segment == segment
            &&& shown(seal, segment, genesis.base, genesis.last_allowed, &genesis.segment_key, initial, verify)
        },
        Err(SealVerificationError::BadSignature) => seal.verification(segment, &genesis.segment_key, verify, false),
        Err(SealVerificationError::BadSpan) =>
            !seal.fits(genesis.base, genesis.last_allowed) || seal.different_seed(genesis.base, segment, initial),
    }
}

/// The batch that a committed checkpoint ends with. A fenced one names none here.
pub open spec fn committed_batch(checkpoint: &Checkpoint) -> Option<&BatchSeal> {
    match &checkpoint.evidence {
        CheckpointEvidence::Committed { batch_seal, .. } => Some(batch_seal),
        CheckpointEvidence::Sealed { .. } => None,
    }
}

/// What `VerifiedSeal::for_checkpoint` answers: whether the seal is shown under the checkpoint's own header, and is the
/// packet at its cut.
pub open spec fn opened_under<
    I: Fn(&SegmentHeader) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
>(
    seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn, out: bool, identify: I, initial: C, verify: F,
) -> bool {
    let header = checkpoint.header();
    exists|kept: VerifiedSeal| #[trigger] identify.ensures((&header,), kept.tip().segment) && kept.value() == *seal && {
        let cut = at_checkpoint(kept, at, checkpoint.through, checkpoint.chain, committed_batch(checkpoint));
        if out {
            cut && shown(seal, kept.tip().segment, header.base, header.last_allowed, &header.segment_key, initial, verify)
        } else {
            !cut || unshown(seal, kept.tip().segment, header.base, header.last_allowed, &header.segment_key, initial, verify)
        }
    }
}

impl VerifiedSeal {
    pub closed spec fn value(self) -> BatchSeal { self.seal }

    pub closed spec fn tip(self) -> BatchEnd {
        BatchEnd { segment: self.segment, last: self.seal.last, chain: self.seal.chain }
    }

    pub proof fn endpoint(self)
        ensures self.tip().last == self.value().last, self.tip().chain == self.value().chain,
    {}
}

pub open spec fn step(start: BatchEnd, path: Seq<VerifiedSeal>, i: int) -> bool {
    let next = path[i].value();
    let prior = if i == 0 { start } else { path[i - 1].tip() };
    &&& path[i].tip().segment == start.segment
    &&& (next.previous_last == prior.last && next.previous == prior.chain && prior.last.0 < next.last.0)
        || (i > 0 && {
            let prev = path[i - 1].value();
            &&& next.last == prev.last
            &&& next.previous_last == prev.previous_last && next.previous == prev.previous
            &&& next.chain == prev.chain && next.plain_root == prev.plain_root
        })
}

pub open spec fn connects(start: BatchEnd, path: Seq<VerifiedSeal>, target: BatchEnd) -> bool {
    &&& forall|i: int| 0 <= i < path.len() ==> #[trigger] step(start, path, i)
    &&& target == (if path.len() == 0 { start } else { path.last().tip() })
}

// A held, nonempty batch can be replayed as the first edge from its
// authenticated predecessor. Observe only path acceptance, not the
// separate commit and signature observations of the receipt API.
pub open spec fn from_held(held: VerifiedSeal, tail: Seq<VerifiedSeal>, target: BatchEnd) -> bool {
    let start = BatchEnd {
        segment: held.tip().segment, last: held.value().previous_last, chain: held.value().previous,
    };
    connects(start, seq![held] + tail, target)
}

pub open spec fn same_batch(a: VerifiedSeal, b: VerifiedSeal) -> bool {
    &&& a.tip() == b.tip()
    &&& a.value().previous_last == b.value().previous_last
    &&& a.value().previous == b.value().previous
    &&& a.value().plain_root == b.value().plain_root
}

// The boundary can be supplied by a birth or the previous owner. Only
// this segment can supply an image skipping any of its own positions.
pub open spec fn spans_image(
    segment: SegmentId, base: Lsn, limit: Lsn, through: Lsn, owner: Option<(SegmentId, Lsn)>,
) -> bool {
    &&& 0 < base.0 <= through.0 + 1
    &&& through.0 <= limit.0
    &&& through.0 < base.0 || owner == Some((segment, through))
}

// For the placement decision alone, an empty interval has no observable
// owner. Otherwise its last admissible checkpoint distinguishes both
// the owner and the upper bound. An unowned image separates the bases.
pub proof fn span_residual(a: SegmentId, start: Lsn, end: Lsn, b: SegmentId, other: Lsn, stop: Lsn)
    requires 0 < start.0 <= end.0 + 1, 0 < other.0 <= stop.0 + 1,
    ensures
        (forall|at: Lsn, owner: Option<(SegmentId, Lsn)>|
            #[trigger] spans_image(a, start, end, at, owner) == spans_image(b, other, stop, at, owner))
        == (start == other && end == stop && (start.0 <= end.0 ==> a == b)),
{
    if forall|at: Lsn, owner: Option<(SegmentId, Lsn)>|
        #[trigger] spans_image(a, start, end, at, owner) == spans_image(b, other, stop, at, owner) {
        let boundary = Lsn((start.0 - 1) as u64);
        assert(spans_image(a, start, end, boundary, None));
        assert(spans_image(b, other, stop, boundary, None));
        assert(spans_image(a, start, end, end, Some((a, end))));
        assert(spans_image(b, other, stop, end, Some((a, end))));
        assert(spans_image(b, other, stop, stop, Some((b, stop))));
        assert(spans_image(a, start, end, stop, Some((b, stop))));
    } else if start == other && end == stop && (start.0 <= end.0 ==> a == b) {
        assert forall|at: Lsn, owner: Option<(SegmentId, Lsn)>|
            #[trigger] spans_image(a, start, end, at, owner) == spans_image(b, other, stop, at, owner) by {}
    }
}

// A roll without a packet preserves a position and starts a fresh
// chain. A nonempty predecessor owns its end, including the chain.
pub open spec fn covers_image(end: BatchEnd, base: Lsn, root: Option<BatchEnd>) -> bool {
    &&& 0 < base.0 <= end.last.0 + 1
    &&& if base.0 <= end.last.0 { root == Some(end) }
        else {
            match root {
                None => true,
                Some(r) => r.last == end.last && (r.segment == end.segment ==> r == end),
            }
        }
}

// When either roll has a packet, possession of that checkpoint or
// absence of an owned checkpoint suffices to distinguish unequal cuts.
// Empty rolls may instead defer to an earlier segment at this position.
pub proof fn boundary_residual(a: BatchEnd, b: BatchEnd, start: Lsn, other: Lsn)
    requires
        0 < start.0 <= a.last.0 + 1,
        0 < other.0 <= b.last.0 + 1,
        start.0 <= a.last.0 || other.0 <= b.last.0,
    ensures
        (forall|root: Option<BatchEnd>| #[trigger] covers_image(a, start, root)
            == covers_image(b, other, root)) ==
        (a == b && start.0 <= a.last.0 && other.0 <= b.last.0),
{
    if forall|root: Option<BatchEnd>| #[trigger] covers_image(a, start, root)
        == covers_image(b, other, root) {
        assert(covers_image(a, start, None) == covers_image(b, other, None));
        assert(covers_image(a, start, Some(a)));
        assert(covers_image(b, other, Some(a)));
    } else {
        if a == b && start.0 <= a.last.0 && other.0 <= b.last.0 {
            assert forall|root: Option<BatchEnd>| #[trigger] covers_image(a, start, root)
                == covers_image(b, other, root) by {}
        }
    }
}

// A fence names a cut, whereas a committed checkpoint also names the
// batch at that cut. The kept copy may precede the writer's commit.
pub open spec fn at_checkpoint(
    kept: VerifiedSeal, at: Lsn, through: Lsn, chain: Digest32, committed: Option<&BatchSeal>,
) -> bool {
    let b = kept.value();
    &&& b.previous_last.0 < at.0 <= through.0
    &&& b.last == through && b.chain == chain
    &&& match committed {
        None => true,
        Some(c) => {
            &&& c.commit.0 >= through.0
            &&& c.last == through && c.chain == chain
            &&& c.previous_last == b.previous_last && c.previous == b.previous
            &&& c.plain_root == b.plain_root
        },
    }
}

// For an authenticated committed checkpoint, agreement at any position
// in its batch is exactly interchangeability under all path observations.
pub proof fn checkpoint_path(held: VerifiedSeal, kept: VerifiedSeal, at: Lsn)
    requires
        held.value().previous_last.0 < at.0 <= held.value().last.0,
        held.value().commit.0 >= held.value().last.0,
    ensures
        (held.tip().segment == kept.tip().segment &&
            at_checkpoint(kept, at, held.value().last, held.value().chain, Some(&held.value())))
        == (forall|tail: Seq<VerifiedSeal>, target: BatchEnd|
            #[trigger] from_held(held, tail, target) == from_held(kept, tail, target)),
{
    if kept.seal.previous_last.0 < kept.seal.last.0 {
        path_residual(held, kept);
    } else {
        assert(from_held(held, seq![], held.tip()));
        let start = BatchEnd { segment: kept.segment, last: kept.seal.previous_last, chain: kept.seal.previous };
        assert(!step(start, seq![kept] + seq![], 0));
        assert(!from_held(kept, seq![], held.tip()));
    }
}

proof fn same_answers(a: VerifiedSeal, b: VerifiedSeal, tail: Seq<VerifiedSeal>, target: BatchEnd)
    requires same_batch(a, b), from_held(a, tail, target),
    ensures from_held(b, tail, target),
{
    let start = BatchEnd { segment: a.segment, last: a.seal.previous_last, chain: a.seal.previous };
    let p = seq![a] + tail;
    let q = seq![b] + tail;
    assert forall|i: int| 0 <= i < q.len() implies #[trigger] step(start, q, i) by {
        assert(step(start, p, i));
        if i > 0 { assert(p[i] == q[i]); }
        if i > 1 { assert(p[i - 1] == q[i - 1]); }
    }
    assert(q.last().tip() == p.last().tip()) by {
        if tail.len() > 0 { assert(q.last() == p.last()); }
    }
}

// Necessity uses only legal evidence already in hand. Stop now to
// observe the tip, then replay a itself to distinguish a changed batch.
pub proof fn path_residual(a: VerifiedSeal, b: VerifiedSeal)
    requires
        a.value().previous_last.0 < a.value().last.0,
        b.value().previous_last.0 < b.value().last.0,
    ensures
        same_batch(a, b) == (forall|tail: Seq<VerifiedSeal>, target: BatchEnd|
            #[trigger] from_held(a, tail, target) == from_held(b, tail, target)),
        same_batch(a, b) == (from_held(b, seq![], a.tip()) && from_held(b, seq![a], a.tip())),
{
    if same_batch(a, b) {
        assert forall|tail: Seq<VerifiedSeal>, target: BatchEnd|
            #[trigger] from_held(a, tail, target) == from_held(b, tail, target) by {
            if from_held(a, tail, target) { same_answers(a, b, tail, target); }
            if from_held(b, tail, target) { same_answers(b, a, tail, target); }
        }
    }
    assert(from_held(a, seq![], a.tip()));
    assert(from_held(a, seq![a], a.tip()));
    if from_held(b, seq![], a.tip()) && from_held(b, seq![a], a.tip()) {
        let start = BatchEnd { segment: b.segment, last: b.seal.previous_last, chain: b.seal.previous };
        assert(step(start, seq![b] + seq![a], 1));
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl VerifiedSeal {
    /// Check a seal under the genesis of its segment: the segment, the key, the base and the cutoff are all the genesis's.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        checked_under(genesis, seal, out, SegmentGenesis::id, chain_base, verify_signature),
    ))]
    pub fn verify(genesis: &SegmentGenesis, seal: &BatchSeal) -> Result<Self, SealVerificationError> {
        Self::verified_by(genesis, seal, SegmentGenesis::id, chain_base, verify_signature)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            identify.requires((genesis,)),
            forall|segment: SegmentId| #[trigger] initial.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &genesis.segment_key, verify),
        ensures checked_under(genesis, seal, out, identify, initial, verify),
    ))]
    fn verified_by<
        I: Fn(&SegmentGenesis) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(genesis: &SegmentGenesis, seal: &BatchSeal, identify: I, initial: C, verify: F) -> Result<Self, SealVerificationError> {
        let segment = identify(genesis);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(seal.can_verify(segment, &genesis.segment_key, verify)); }
        Self::checked(segment, genesis.base, genesis.last_allowed, &genesis.segment_key, seal, initial, verify)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires initial.requires((segment,)), seal.can_verify(segment, key, verify),
        ensures
            seal.verification(segment, key, verify, !(out matches Err(SealVerificationError::BadSignature))),
            out matches Ok(verified) ==> verified.segment == segment && verified.seal == *seal &&
                seal.last.0 <= limit.0 && seal.commit.0 <= limit.0 &&
                seal.fits(base, limit) && seal.anchored(base, segment, initial),
            out matches Err(SealVerificationError::BadSpan) ==>
                (!seal.fits(base, limit) || seal.different_seed(base, segment, initial)),
            forall|signed: bool| #[trigger] verdict(seal, segment, key, verify, signed) ==>
                (out matches Err(SealVerificationError::BadSignature)) == !signed,
            forall|seed: Digest32, signed: bool| #[trigger] seeded(initial, segment, seed)
                && #[trigger] verdict(seal, segment, key, verify, signed) ==> {
                    let valid = seal.fits(base, limit) && (seal.previous_last.0 + 1 == base.0 ==> seal.previous == seed);
                    &&& (out is Ok) == (signed && valid)
                    &&& (out matches Err(SealVerificationError::BadSpan)) == (signed && !valid)
                },
    ))]
    fn checked<C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool>(
        segment: SegmentId, base: Lsn, limit: Lsn, key: &Digest32, seal: &BatchSeal, initial: C, verify: F,
    ) -> Result<Self, SealVerificationError> {
        let signed = seal.checked_batch(segment, key, &verify);
        if !signed {
            return Err(SealVerificationError::BadSignature);
        }
        if !seal.in_segment(base, limit, segment, initial) {
            return Err(SealVerificationError::BadSpan);
        }
        Ok(Self { segment, seal: *seal })
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.tip().segment))]
    pub(super) fn segment_id(&self) -> SegmentId {
        self.segment
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out == self.value()))]
    pub fn seal(&self) -> &BatchSeal {
        &self.seal
    }

    /// Whether the writer had committed this seal's batch when it signed.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (self.value().commit.0 >= self.value().last.0)
    ))]
    pub fn committed(&self) -> bool {
        self.seal.commit.0 >= self.seal.last.0
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == self.tip(), out.last == self.value().last, out.chain == self.value().chain,
    ))]
    pub fn end(&self) -> BatchEnd {
        BatchEnd { segment: self.segment, last: self.seal.last, chain: self.seal.chain }
    }

    /// Whether the batch holds the position `at`, so that it is the exact seal of a cut there.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (self.value().previous_last.0 < at.0 <= self.value().last.0)
    ))]
    pub fn holds(&self, at: Lsn) -> bool {
        self.seal.holds(at)
    }

    /// Check the kept seal against the cut and optional committed batch
    /// of an authenticated checkpoint under this same segment header.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == at_checkpoint(*self, at, through, *chain, committed)
    ))]
    fn opens_checkpoint(
        &self, at: Lsn, through: Lsn, chain: &Digest32, committed: Option<&BatchSeal>,
    ) -> bool {
        let exact = self.seal.last.0 == through.0 && self.seal.chain == *chain;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if exact { assert(self.seal.chain =~= *chain); } }
        exact && self.holds(at) && match committed {
            None => true,
            Some(c) => c.commit.0 >= through.0 && self.seal.reseals(c),
        }
    }

    /// Authenticate a retained packet under the checkpoint header and
    /// compare its complete batch identity when the cut is committed.
    /// Callers separately authenticate the checkpoint itself.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        opened_under(seal, checkpoint, at, out, SegmentHeader::id, chain_base, verify_signature),
    ))]
    pub fn for_checkpoint(seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn) -> bool {
        Self::opens_by(seal, checkpoint, at, SegmentHeader::id, chain_base, verify_signature)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            identify.requires((&checkpoint.header(),)),
            forall|segment: SegmentId| #[trigger] initial.requires((segment,)),
            forall|segment: SegmentId| #[trigger] seal.can_verify(segment, &checkpoint.header().segment_key, verify),
        ensures opened_under(seal, checkpoint, at, out, identify, initial, verify),
    ))]
    fn opens_by<
        I: Fn(&SegmentHeader) -> SegmentId, C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool,
    >(seal: &BatchSeal, checkpoint: &Checkpoint, at: Lsn, identify: I, initial: C, verify: F) -> bool {
        let header = checkpoint.genesis();
        let committed = match &checkpoint.evidence {
            CheckpointEvidence::Committed { batch_seal, .. } => Some(batch_seal),
            CheckpointEvidence::Sealed { .. } => None,
        };
        let segment = identify(header);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let kept = VerifiedSeal { segment, seal: *seal };
            assert(kept.tip().segment == segment);
            assert(identify.ensures((&checkpoint.header(),), kept.tip().segment));
            assert(seal.can_verify(segment, &header.segment_key, verify));
        }
        Self::checked_for_checkpoint(
            segment, header.base, header.last_allowed, &header.segment_key, seal,
            at, checkpoint.through, &checkpoint.chain, committed, initial, verify,
        )
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires initial.requires((segment,)), seal.can_verify(segment, key, verify),
        ensures
            out ==> seal.fits(base, limit) && seal.anchored(base, segment, initial)
                && seal.verification(segment, key, verify, true)
                && at_checkpoint(VerifiedSeal { segment, seal: *seal }, at, through, *chain, committed),
            !out ==> unshown(seal, segment, base, limit, key, initial, verify)
                || !at_checkpoint(VerifiedSeal { segment, seal: *seal }, at, through, *chain, committed),
            forall|seed: Digest32, signed: bool| #[trigger] seeded(initial, segment, seed)
                && #[trigger] verdict(seal, segment, key, verify, signed) ==>
                out == (signed && seal.fits(base, limit)
                    && (seal.previous_last.0 + 1 == base.0 ==> seal.previous == seed)
                    && at_checkpoint(VerifiedSeal { segment, seal: *seal }, at, through, *chain, committed)),
    ))]
    #[allow(clippy::too_many_arguments)]
    fn checked_for_checkpoint<C: Fn(SegmentId) -> Digest32, F: Fn(&Digest32, SignKind, &[u8], &[u8; 64]) -> bool>(
        segment: SegmentId, base: Lsn, limit: Lsn, key: &Digest32, seal: &BatchSeal, at: Lsn,
        through: Lsn, chain: &Digest32, committed: Option<&BatchSeal>, initial: C, verify: F,
    ) -> bool {
        let Ok(verified) = Self::checked(segment, base, limit, key, seal, initial, verify) else { return false; };
        verified.opens_checkpoint(at, through, chain, committed)
    }

    /// Conflicting seals under the same segment include inconsistent re-signatures and overlapping batches.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == (self.tip().segment == other.tip().segment && {
            let a = self.value();
            let b = other.value();
            if a.last == b.last {
                a.previous_last != b.previous_last || a.previous != b.previous
                    || a.chain != b.chain || a.plain_root != b.plain_root
            } else if b.previous_last == a.last {
                b.previous != a.chain
            } else if a.previous_last == b.last {
                a.previous != b.chain
            } else {
                a.previous_last.0 < b.last.0 && b.previous_last.0 < a.last.0 &&
                    a.previous_last.0 < a.last.0 && b.previous_last.0 < b.last.0
            }
        })
    ))]
    pub fn equivocates_with(&self, other: &VerifiedSeal) -> bool {
        self.segment.0 == other.segment.0 && self.seal.equivocates(&other.seal)
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
/// May this image cover the replay start? At the boundary, the caller
/// checks the predecessor's separate evidence. Above it, the image must
/// carry this segment's checkpoint at the exact position it skips to.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == spans_image(segment, base, limit, through, owner),
))]
pub fn admits_replay(
    segment: SegmentId, base: Lsn, limit: Lsn, through: Lsn, owner: Option<(SegmentId, Lsn)>,
) -> bool {
    if base.0 == 0 || through.0 > limit.0 { return false; }
    if through.0 == base.0 - 1 { return true; }
    let Some((id, last)) = owner else { return false; };
    through.0 >= base.0 && id.0 == segment.0 && last.0 == through.0
}

impl BatchEnd {
    /// Decide whether a checked checkpoint can replace this fenced end.
    /// The caller checks the carried fence and any final packet.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == covers_image(*self, base, root),
    ))]
    pub fn covers_image(&self, base: Lsn, root: Option<BatchEnd>) -> bool {
        if base.0 == 0 || self.last.0 < base.0 - 1 { return false; }
        let Some(r) = root else { return self.last.0 < base.0; };
        if r.last.0 != self.last.0 { return false; }
        if r.segment.0 != self.segment.0 { return self.last.0 < base.0; }
        let same = r.chain == self.chain;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if same { assert(r.chain =~= self.chain); } }
        same
    }

    /// The first seal must advance. Each later seal extends the previous batch or
    /// re-signs exactly its span, previous chain, end chain and plaintext root.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out == connects(*self, path@, *target),
        final(inspected)@ <= path@.len(),
        forall|i: int| 0 <= i < final(inspected)@ - 1 ==> #[trigger] step(*self, path@, i),
        !out && final(inspected)@ < path@.len() ==>
            final(inspected)@ > 0 && !step(*self, path@, final(inspected)@ - 1),
        out ==> final(inspected)@ == path@.len(),
    ))]
    pub fn reaches(
        &self, path: &[VerifiedSeal], target: &BatchEnd,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] inspected: &mut Ghost<nat>,
    ) -> bool {
        let mut i = 0;
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= path@.len(),
                forall|j: int| 0 <= j < i ==> #[trigger] step(*self, path@, j),
            decreases path@.len() - i,
        ))]
        while i < path.len() {
            let next = &path[i];
            let linked = if i == 0 {
                next.seal.links_after(self.last, &self.chain)
            } else {
                let before = &path[i - 1].seal;
                next.seal.reseals(before) || next.seal.links_onto(before)
            };
            if next.segment.0 != self.segment.0 || !linked {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    *inspected = Ghost(i as nat + 1);
                    assert(!step(*self, path@, i as int));
                }
                return false;
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(step(*self, path@, i as int));
            }
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { *inspected = Ghost(i as nat); }
        let at = if i == 0 { *self } else { path[i - 1].end() };
        let exact = at.segment.0 == target.segment.0 && at.last.0 == target.last.0 && at.chain == target.chain;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { if exact { assert(at.chain =~= target.chain); } }
        exact
    }
}
