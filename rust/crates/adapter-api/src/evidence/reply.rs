//! One synchronous verifier of the evidence a reply carries.
//!
//! The caller builds a [`ReplyVerifier`] from what it knows without RTDB: the cell and database it asked, and the
//! authority that certifies the cell's writers. Every check starts from those and never from a value the reply names.
//! A frame's own seal proves only that it agrees with the key in the genesis beside it, so each check also requires that
//! authority to have certified the writer ([`SealedFrame::verify_writer`]).

use rtdb_frame_evidence::certificate::{EvidenceVerifier, Invalid, SealedFrame};
use rtdb_frame_evidence::frame_facts::AlignedFacts;
use rtdb_history::lineage::{Birth, LineagePolicy};
pub use rtdb_frame_evidence::writer_evidence::CommitEvidence;
use rtdb_frame_evidence::writer_evidence::{admit_segment, attests, check};
use rtdb_typed_model::submit::decision::{commitment, Binding, Outcome, RefusalClass};
use rtdb_value::{coord::DatabaseId, error::Result};
use super::reply_step::{self as step, ErasedForm, Refusal, UnsignedHeader};
use super::request::DecisionRequest;

use super::certificate::{AppliedOpening, exact_frame_at, required, told_cut};
use crate::cell::v1 as cell;
use crate::data::v1 as proto;

const _: () = assert!(
    proto::refusal::Effect::NotApplied as i32 == step::NOT_APPLIED
        && proto::refusal::Effect::MayHaveApplied as i32 == step::MAY_HAVE_APPLIED
);

/// A decision signed by a certified writer and the strongest evidence verified for its commit.
/// Only a replay may return [`CommitEvidence::SignedOnly`].
#[derive(Debug)]
#[must_use]
pub struct Commitment {
    opened: AppliedOpening,
    evidence: CommitEvidence,
}

impl Commitment {
    /// The strongest proof verified for this specific opening.
    pub fn evidence(&self) -> CommitEvidence { self.evidence }

    /// The signed decision, including for a replay with no proof of commit.
    pub fn opening(&self) -> &AppliedOpening { &self.opened }

    /// Accept either a certified writer's commit or independently verified keeper votes.
    pub fn committed(self) -> Result<AppliedOpening> {
        if self.evidence.is_committed() { Ok(self.opened) } else { Err(Invalid::Downgrade.anomaly()) }
    }

    /// Require independently verified keeper votes even when a certified writer attests to the commit.
    pub fn keeper_quorum(self) -> Result<AppliedOpening> {
        step::proof_suffices(true, self.evidence == CommitEvidence::KeeperQuorum)
            .then_some(self.opened).ok_or_else(|| Invalid::Downgrade.anomaly())
    }
}

/// A key whose answer an erasure or an in-place restore removed.
///
/// The two parts rest on different authority and are never one claim. `rtdb_says_decided_at` is RTDB's word: that the
/// caller's key was decided, as applied or as refused, at this position. `signed` is what signatures prove, and it names no
/// key, request or outcome.
#[derive(Debug)]
#[must_use]
pub struct ErasedAnswer {
    pub rtdb_says_decided_at: u64,
    /// `None` when the reply carries no frame.
    pub signed: Option<SomeDecision>,
}

/// A certified writer recorded a typed decision at `at`. Whose it was, and what it decided, is not shown: the salt that
/// opened its commitment is gone.
#[derive(Debug)]
#[must_use]
pub struct SomeDecision {
    at: AppliedOpening,
    evidence: CommitEvidence,
}

impl SomeDecision {
    pub fn at(&self) -> &AppliedOpening { &self.at }

    pub fn evidence(&self) -> CommitEvidence { self.evidence }
}

/// An answer to a Submit that RTDB wrote no record for.
///
/// Nothing in the log holds it, so no signature can show it and each case is RTDB's word, named for what RTDB says.
/// None of them closes the retry key: a later attempt under it can still be decided another way.
/// A caller that needs evidence asks for a decision that is recorded. A closing request under the key
/// (`dev/architecture/transaction.md`) shows by [`ReplyVerifier::refused`] that the earlier send was not applied, and a
/// request that also writes a row is answered by an `Applied` that [`ReplyVerifier::applied`] checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum UnrecordedAnswer {
    /// The writer compared the key's receipt, found none, and refused the request on its current state. An attempt still
    /// in flight can be ordered later.
    RtdbSaysNotApplied,
    /// This exchange sent no append of the request and none can follow. Another exchange under the key may have applied it.
    RtdbSaysNothingAppended,
    /// RTDB does not say whether the request was applied. Only an exact retry or a closing request settles it.
    MayHaveApplied,
    /// Every guard held at this position and the request had nothing to write there.
    RtdbSaysValidatedAt { position: u64 },
}

/// The scope a caller verifies replies for.
#[derive(Clone, Copy)]
pub struct ReplyVerifier<'a> {
    pub(super) cell: &'a str,
    pub(super) database: [u8; 16],
    pub(super) writers: &'a dyn EvidenceVerifier,
}

impl<'a> ReplyVerifier<'a> {
    /// `writers` holds the certificate authority of `cell`, which the caller obtained apart from the replies it checks.
    /// Kept evidence, because the segment can be old. But the node under suspicion presents it.
    pub fn new(cell: &'a str, database: [u8; 16], writers: &'a dyn EvidenceVerifier) -> Self {
        Self { cell, database, writers }
    }

    /// Verifies that an opened database has the lineage policy the caller expects.
    /// The lineage policy the reply states must equal the lineage policy its signed birth binds, and both must equal `expected`.
    /// A reply without a birth is refused, because the stated lineage policy is then the node's word alone.
    pub fn lineage_policy(&self, reply: &cell::ServingScopeReply, expected: LineagePolicy) -> Result<Birth> {
        let Some(cell::serving_scope_reply::Outcome::Scope(scope)) = &reply.outcome else {
            return Err(Invalid::Malformed.anomaly());
        };
        if !step::is_in_scope(&reply.database_id, &self.database, &scope.cell, self.cell) {
            return Err(Invalid::Identity.anomaly());
        }
        let stated = reply.lineage_policy.and_then(|lineage_policy| cell::LineagePolicy::try_from(lineage_policy).ok()).and_then(lineage_policy_of)
            .ok_or_else(|| Invalid::Malformed.anomaly())?;
        let birth = self.birth(required(&reply.birth)?)?;
        if !step::policy_matches(birth.lineage_policy() == expected, stated == expected) { return Err(Invalid::Identity.anomaly()); }
        Ok(birth)
    }

    /// Verifies the database's signed birth. Its pool can be an earlier one, because a move keeps the birth.
    pub fn birth(&self, evidence: &cell::BirthEvidence) -> Result<Birth> { self.born(evidence).map(|(_, birth)| birth) }

    /// [`Self::birth`] with the frame that holds it.
    pub(super) fn born(&self, evidence: &cell::BirthEvidence) -> Result<(SealedFrame, Birth)> {
        use cell::birth_evidence::Birth as Wire;
        let (sealed, frame, created) = match required(&evidence.birth)? {
            Wire::Created(created) => (&created.sealed, &created.frame, true),
            Wire::Forked(forked) => (&forked.sealed, &forked.frame, false),
        };
        let (sealed, frame) = (required(sealed)?, required(frame)?);
        let [id, genesis, seal] = sealed.batch_fields().ok_or_else(|| Invalid::Malformed.anomaly())?;
        if !step::seal_is_whole(sealed.kind() == proto::SealKind::Exact, genesis.len(), seal.len()) {
            return Err(Invalid::Malformed.anomaly());
        }
        let frame = SealedFrame::decode_birth(
            id, genesis, seal, &frame.header, &frame.record_leaf, frame.batch_index, &frame.siblings,
        ).map_err(Invalid::anomaly)?;
        self.admit_writer(&frame)?;
        let birth = frame.birth(&AlignedFacts)?;
        if !step::birth_form_matches(birth.created().is_some(), created) { return Err(Invalid::Malformed.anomaly()); }
        Ok((frame, birth))
    }

    /// Verifies that the request `principal` sent was decided with exactly
    /// the outcome `applied` states.
    ///
    /// Use [`DecisionRequest`] over the original request, including the proof it requires, and as `principal`
    /// the bytes of the caller's own [`rtdb_trust::receipt_namespace::OwnerId`]. A decision of another request under the same key, and
    /// one of another principal, are refused.
    ///
    /// The certified writer signed the cut, its time and a commitment to the receipt key, the chosen arm, the batch digest,
    /// the add results, the deadlines, the erasure ids, the fences and the write admission. Changing,
    /// adding or dropping any of them is refused. A reply without an Exact seal, its frame or its decision opening is refused.
    /// So is one that claims to be original (`replayed` false) and is not shown committed.
    pub fn applied(
        &self, applied: &proto::Applied, principal: &[u8; 32], request: &DecisionRequest,
    ) -> Result<Commitment> {
        let malformed = |_| Invalid::Malformed.anomaly();
        let evidence = crate::typed::outcome::applied(DatabaseId(self.database), applied).map_err(malformed)?;
        let admission = applied.write_admission.as_ref().map(prost::Message::encode_to_vec);
        self.decision(
            &applied.sealed, &applied.frame, &applied.cut, &applied.decision, applied.commit.as_ref(), applied.replayed,
            principal, request,
            &Outcome::Applied { evidence: &evidence, admission: admission.as_deref() },
        )
    }

    /// Verifies that the request with digest `request` was applied and erased, in a reply that says its in-flight bound was
    /// not certified. The decision is proved as for [`Self::applied`]. That the reply is late, and the bound it names, are
    /// RTDB's word. The caller may settle its send as applied, and must not report the erase as acknowledged in time.
    pub fn erased_late(
        &self, late: &proto::ErasedLate, principal: &[u8; 32], request: &DecisionRequest,
    ) -> Result<Commitment> {
        let applied = required(&late.applied)?;
        if !step::names_any(applied.erasures.len()) { return Err(Invalid::Malformed.anomaly()); }
        self.applied(applied, principal, request)
    }

    /// Verifies that the request `principal` sent was recorded as refused,
    /// and returns the class of the refusal. The caller may then settle that send, and only that one, as not applied: a retry
    /// under the same key returns this decision, and another request under it has another digest.
    ///
    /// The certified writer signed the cut, its time and the class. The details of the reason beyond its class, the refusal
    /// site and the work report are RTDB's word. As for [`Self::applied`], one that is not a replay must be shown committed.
    /// A refusal without a recorded cut has no record to prove and is refused here.
    pub fn refused(
        &self, reply: &proto::SubmitReply, principal: &[u8; 32], request: &DecisionRequest,
    ) -> Result<(RefusalClass, Commitment)> {
        let Some(proto::submit_reply::Outcome::Refusal(refusal)) = &reply.outcome else { return Err(Invalid::Malformed.anomaly()) };
        if !step::same_database(&reply.database_id, &self.database) { return Err(Invalid::Identity.anomaly()); }
        let class = crate::typed::recorded_refusal_class(required(&refusal.reason)?).ok_or_else(|| Invalid::Malformed.anomaly())?;
        let evidence = required(&reply.refusal_evidence)?;
        let opened = self.decision(
            &evidence.sealed, &evidence.frame, &refusal.recorded_cut, &evidence.decision, evidence.commit.as_ref(),
            evidence.replayed, principal, request,
            &Outcome::Refused(class),
        )?;
        Ok((class, opened))
    }

    /// Verifies a reply that says the answer under the caller's key was erased.
    ///
    /// The caller may settle its send as decided, with an outcome it will never learn: RTDB runs no request under that key
    /// again. It must not settle it as not applied. That this key was decided is RTDB's word, and the signed part of the
    /// answer cannot change that, because erasing the answer destroyed the salt that tied the decision to the key. A frame
    /// that is not a certified writer's, not at the stated cut or commits to no decision is refused.
    pub fn erased(&self, reply: &proto::SubmitReply) -> Result<ErasedAnswer> {
        let malformed = || Invalid::Malformed.anomaly();
        let Some(proto::submit_reply::Outcome::AnswerErased(answer)) = &reply.outcome else { return Err(malformed()) };
        let cut = required(&answer.cut)?;
        let decided = told_cut(cut)?;
        if !step::same_database(&reply.database_id, &self.database) || !step::same_database(&decided.database, &self.database) {
            return Err(Invalid::Identity.anomaly());
        }
        let form = step::erased_form(
            decided.position, answer.sealed.as_ref(), answer.frame.as_ref(), answer.commit.is_some(), decided.time_micros.is_some(),
        );
        let signed = match form {
            ErasedForm::Malformed => return Err(malformed()),
            ErasedForm::Unsigned => None,
            ErasedForm::Open(sealed, frame) => {
                let (frame, at) = exact_frame_at(sealed, frame, cut, self.database)?;
                self.admit_writer(&frame)?;
                let proof = super::commit::from_wire(answer.commit.as_ref()).map_err(Invalid::anomaly)?;
                let evidence = frame.committed(&proof, self.writers).map_err(Invalid::anomaly)?;
                attests(at.decision, evidence.is_committed()).ok_or_else(|| Invalid::Ack.anomaly())?;
                Some(SomeDecision { at, evidence })
            }
        };
        Ok(ErasedAnswer { rtdb_says_decided_at: decided.position, signed })
    }

    /// Names what RTDB says in a reply that claims no record, and proves none of it.
    ///
    /// A reply that names or carries part of a record is refused, so an answer that lost its evidence on the way does not
    /// pass for one that never had any: [`Self::applied`], [`Self::refused`] and [`Self::erased`] judge those.
    pub fn unrecorded(&self, reply: &proto::SubmitReply) -> Result<UnrecordedAnswer> {
        use proto::submit_reply::Outcome as Wire;
        let malformed = || Invalid::Malformed.anomaly();
        match step::unsigned_header(&reply.database_id, &self.database, reply.refusal_evidence.is_some()) {
            UnsignedHeader::Foreign => return Err(Invalid::Identity.anomaly()),
            UnsignedHeader::RecordedEvidence => return Err(malformed()),
            UnsignedHeader::Bare => (),
        }
        let position = |cut: &Option<proto::Cut>| {
            let cut = told_cut(required(cut)?)?;
            if !step::same_database(&cut.database, &self.database) { return Err(Invalid::Identity.anomaly()); }
            Ok(cut.position)
        };
        match reply.outcome.as_ref().ok_or_else(malformed)? {
            Wire::Refusal(refusal) => Self::unrecorded_detail(refusal),
            Wire::Validated(validated) => Ok(UnrecordedAnswer::RtdbSaysValidatedAt {
                position: position(&validated.cut)?,
            }),
            // An applied batch always carries its digest and its proof.
            Wire::Applied(_) | Wire::Decided(_) | Wire::AnswerErased(_) | Wire::ErasedLate(_) => Err(malformed()),
        }
    }

    fn unrecorded_detail(refusal: &proto::Refusal) -> Result<UnrecordedAnswer> {
        let raw = step::unrecorded_refusal(
            refusal.recorded_cut.is_some(), refusal.reason.is_some(), refusal.effect, refusal.appended_nothing,
        );
        match step::writer_effect(raw, crate::status::verdict::judged_by_writer(refusal)) {
            Refusal::NotApplied => Ok(UnrecordedAnswer::RtdbSaysNotApplied),
            Refusal::NothingAppended => Ok(UnrecordedAnswer::RtdbSaysNothingAppended),
            Refusal::MayHaveApplied => Ok(UnrecordedAnswer::MayHaveApplied),
            Refusal::Malformed => Err(Invalid::Malformed.anomaly()),
        }
    }

    /// Verifies the certified writer's decision, then enforces the proof requirement of the original request.
    #[allow(clippy::too_many_arguments)]
    fn decision(
        &self, sealed: &Option<proto::SealEvidence>, frame: &Option<proto::FrameEvidence>, cut: &Option<proto::Cut>,
        opening: &Option<proto::DecisionEvidence>, commit: Option<&proto::CommitProof>, replayed: bool,
        principal: &[u8; 32], request: &DecisionRequest, outcome: &Outcome<'_>,
    ) -> Result<Commitment> {
        type Opened = (SealedFrame, AppliedOpening);
        let ((_, opened), evidence) = check(
            || {
                let (frame, opened) = exact_frame_at(required(sealed)?, required(frame)?, required(cut)?, self.database)?;
                let signed = opened.decision;
                Ok(((frame, opened), signed))
            },
            |(frame, _): &Opened| self.admit_writer(frame),
            || {
                let salt = <[u8; 32]>::try_from(required(opening)?.salt.as_ref()).map_err(|_| Invalid::Malformed.anomaly())?;
                let key = rtdb_typed_model::submit::receipt_key(principal, request.key());
                commitment(&Binding { salt, request: request.digest() }, &key, outcome).ok_or_else(|| Invalid::Malformed.anomaly())
            },
            |(frame, _): &Opened| {
                let proof = super::commit::from_wire(commit).map_err(Invalid::anomaly)?;
                frame.committed(&proof, self.writers).map_err(Invalid::anomaly)
            },
            replayed, Invalid::Ack.anomaly(), Invalid::Downgrade.anomaly(),
        )?;
        let strict = request.requirement == rtdb_frame_evidence::commit_proof::CommitRequirement::KeeperQuorum;
        if !step::proof_suffices(strict, evidence == CommitEvidence::KeeperQuorum) {
            return Err(Invalid::Downgrade.anomaly());
        }
        Ok(Commitment { opened, evidence })
    }

    /// Opens the evidence of a read of the cut this database was born at, written by a writer the cell certified.
    ///
    /// The answer names the source and the origin. A caller that expects the successor of a declared loss refuses a branch.
    pub fn birth_cut(&self, page: &proto::ReadPage) -> Result<super::certificate::BirthCut> {
        let (frame, birth) = super::certificate::birth_cut_frame(required(&page.evidence)?, required(&page.cut)?, self.database)?;
        self.admit_writer(&frame)?;
        Ok(birth)
    }

    /// Verifies a change page that ends in the history this database began with, under a writer the cell certified.
    ///
    /// The caller judges the origin as for [`Self::birth_cut`], and goes on from the page's end as from any other page.
    pub fn inherited_page(&self, page: &proto::RowChangePage, after: u64) -> Result<super::certificate::BirthCut> {
        let (frame, birth) = super::certificate::inherited_page_frame(page, self.database, after)?;
        self.admit_writer(&frame)?;
        Ok(birth)
    }

    /// Verifies that `cut` lies in the history this database began with, under a writer the cell certified. A reply whose
    /// birth anchor stands beside a cut, and not on a change page, is opened here.
    pub fn inherited_cut(&self, evidence: &proto::ReadCutEvidence, cut: &proto::Cut) -> Result<super::certificate::BirthCut> {
        let (frame, birth) = super::certificate::inherited_cut_frame(evidence, cut, self.database)?;
        self.admit_writer(&frame)?;
        Ok(birth)
    }

    /// Return the origin for counting registry comparisons after this cursor.
    /// Only the certified birth at this exact cursor can skip any positions.
    /// The origin is a counting bound and cannot replace the cursor on a page.
    pub fn registry_comparison_base(&self, evidence: Option<&proto::ReadCutEvidence>, after: u64) -> Result<u64> {
        let Some(evidence) = evidence else { return Ok(after) };
        let (frame, base) = super::certificate::registry_comparison_frame(evidence, self.database, after)?;
        self.admit_writer(&frame)?;
        Ok(base)
    }

    /// Requires `frame`'s segment to be this database's, in this cell, written by a writer the cell certified.
    /// A terminal receipt for a nonempty database must open the named version under a certified writer.
    pub fn terminal_version(&self, receipt: &cell::TerminalSealed) -> Result<()> {
        use rtdb_frame_evidence::frame_facts::FrameFacts;
        let cut = required(&receipt.r#final)?;
        if cut.database_id.as_ref() != self.database || receipt.database_id != cut.database_id {
            return Err(Invalid::Identity.anomaly());
        }
        if cut.position == Some(0) && receipt.sealed.is_none() && receipt.frame.is_none() { return Ok(()); }
        let frame = super::certificate::sealed_frame(required(&receipt.sealed)?, required(&receipt.frame)?)?;
        self.admit_writer(&frame)?;
        let opened = frame.verified_opening().map_err(Invalid::anomaly)?;
        if Some(AlignedFacts.home_version(&opened)?.0) != cut.position { return Err(Invalid::Identity.anomaly()); }
        Ok(())
    }

    pub(super) fn admit_writer(&self, frame: &SealedFrame) -> Result<()> {
        let named = &frame.genesis.log_ref;
        admit_segment(
            self.cell.as_bytes(), &self.database, named.cluster.as_str().as_bytes(), &named.log.0.to_be_bytes(),
            Invalid::Identity.anomaly(), || frame.verify_writer(self.writers).map_err(Invalid::anomaly),
        )
    }
}

fn lineage_policy_of(wire: cell::LineagePolicy) -> Option<LineagePolicy> {
    match wire {
        cell::LineagePolicy::Mutable => Some(LineagePolicy::Mutable),
        cell::LineagePolicy::Immutable => Some(LineagePolicy::Immutable),
        cell::LineagePolicy::Unspecified => None,
    }
}
