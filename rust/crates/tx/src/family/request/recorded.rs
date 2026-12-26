//! What the log keeps of a request.
//!
//! A record keeps the arm its answer applied and a commitment to every other part. A frame that commits after a member has
//! resolved an erase therefore carries no content its decision did not judge against the closed units: a refused submission
//! never reached that judgment, and an arm that was not selected never does. [`RecordedRequest`] is formed from a request
//! and its answer alone, and its message has no field for a part that was withheld, so no record holds one.
//!
//! A capacity refusal is the one refusal that keeps an arm, which a follower checks the named bound against. The judge
//! reads the closed units of an arm, those of its bindings included, before it settles the bounds the arm spends from, at the
//! same position.

use prost::Message as _;
use rtdb_typed::fence::{FenceActor, FenceLineageName};
use rtdb_typed::judge::BatchOutcome;
use rtdb_typed::submit::{AdmittedBoundFit, BoundedAdd, Branch, Commitments, Mutation, PartBlinding, SWEEP_PRINCIPAL, Submit};
use rtdb_value::{error::Result, hash::Digest, id::Place, retry_identity::RetryIdentity};
use sha2::{Digest as _, Sha256};

use super::kept_arm::{self, Answered, KeptArm, SubmissionKind};
use super::{
    CanonicalRequest, bind_client_admission, bind_custody_edep, bind_place, split_anchor, split_client_admission_tag, split_custody_edep,
};
use crate::adapter::{arm_commitment, commitments};
use crate::errors::invalid_record;
use crate::family::{array, fences, proto, required, typed};
use crate::model::{FencePremises, GuardedWrite};

pub use super::canonical::RecordedRequest;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recorded_step;
use recorded_step as step;

const NATIVE_COMMITMENT: &[u8] = b"rtdb.tx/native-request/v1\0";

impl Answered {
    pub(crate) fn of(outcome: &BatchOutcome) -> Self {
        match outcome {
            BatchOutcome::Writes { branch, .. } => Self::Applied(*branch),
            BatchOutcome::Refused(cause) => cause.bound_denial().map_or(Self::Refused, |(branch, _)| Self::Full(branch)),
        }
    }
}

/// A record's request, opened.
#[derive(Clone, Debug, PartialEq)]
pub struct Recorded {
    pub(crate) key: RetryIdentity,
    anchor: Place,
    custody_edep: Option<u64>,
    client_admission: Option<Digest>,
    body: Body,
}

#[derive(Clone, Debug, PartialEq)]
enum Body {
    /// The commitment to an ordinary request. Its effects are the record's own.
    Native(Digest),
    Typed(Box<RecordedSubmission>),
}

/// What a record keeps of a typed submission.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordedSubmission {
    pub(crate) principal: [u8; 32],
    pub(crate) fences: FencePremises,
    pub(crate) fence_actor: Option<FenceActor>,
    pub(crate) publication_manifest: Option<Digest>,
    pub(crate) publication_intent: Option<Digest>,
    pub(crate) answered: Answered,
    /// The commitment to its guards and its condition, `None` where it had neither.
    premises: Option<Digest>,
    /// The commitment to the primary arm, `None` where the record keeps that arm.
    primary: Option<Digest>,
    /// The commitment to the alternative arm, `None` where the record keeps that arm or the submission had none.
    alternative: Option<Digest>,
    /// The kept arm's own, `None` where the submission had none or the record keeps no arm. It opens no other commitment.
    blinding: Option<PartBlinding>,
    /// Whether either arm names a binding point. The database that owns the points is a participant even where the arm that
    /// names them was withheld.
    pub(crate) names_binding: bool,
    /// The submission without its guards, its alternative and its blinding. Its operations are the kept arm's.
    pub(crate) submit: Submit,
    condition_adds: Vec<BoundedAdd>,
    fit: Option<AdmittedBoundFit>,
    denies_procedure: bool,
}

impl RecordedSubmission {
    pub fn principal(&self) -> &[u8; 32] { &self.principal }

    /// What this record is among the records of typed submissions. Its principal, its manifest and the arm it keeps say it.
    pub fn kind(&self) -> SubmissionKind {
        kept_arm::kind_of(self.answered, self.principal == SWEEP_PRINCIPAL, self.publication_manifest.is_some())
    }

    /// The submission of an applied order of the writer's own, `None` for any other record. Such an order has no guard and
    /// no second arm, so its record keeps it whole.
    pub fn maintenance(&self) -> Option<&Submit> {
        matches!(self.kind(), SubmissionKind::Maintenance(_)).then(|| self.sole()).flatten()
    }

    /// The operations of `branch`, where the submission applied it.
    pub fn applied_ops(&self, branch: Branch) -> Option<&[Mutation]> {
        kept_arm::applied(self.answered, &self.submit.ops, branch)
    }

    /// The operations of the arm the record keeps, none where it keeps no arm.
    pub fn kept_ops(&self) -> &[Mutation] { &self.submit.ops }

    /// The adds the kept primary arm's condition made.
    pub(crate) fn condition_adds(&self) -> &[BoundedAdd] { &self.condition_adds }

    /// The groups whose fit selected the kept alternative arm.
    pub(crate) fn fit(&self) -> Option<&AdmittedBoundFit> { self.fit.as_ref() }

    /// Whether the kept arm is the empty denial of a procedure's bounded adds.
    pub(crate) fn denies_procedure(&self) -> bool { self.denies_procedure }

    /// The whole submission but its blinding, where it had no guard and no alternative and was applied.
    pub fn sole(&self) -> Option<&Submit> {
        step::keeps_whole(self.answered == Answered::Applied(Branch::Primary), self.premises.is_some(), self.alternative.is_some())
            .then_some(&self.submit)
    }

    pub(crate) fn has_alternative(&self) -> bool {
        step::has_second(self.alternative.is_some(), self.answered.kept() == Some(Branch::Alternative))
    }

    /// The commitment to every part, the kept arm's from the arm itself.
    pub(crate) fn commitments(&self) -> Result<Commitments> {
        let kept = |branch| (self.answered.kept() == Some(branch))
            .then(|| arm_commitment(branch, &self.submit.retry_key, self.blinding.as_ref(), &self.arm()));
        Ok(Commitments {
            premises: self.premises,
            primary: self.primary.or_else(|| kept(Branch::Primary)).ok_or_else(invalid_record)?,
            alternative: self.alternative.or_else(|| kept(Branch::Alternative)),
        })
    }

    /// Whether either arm of the submission writes a fence. It names its lineage exactly then.
    pub(crate) fn writes_fence(&self) -> bool { self.submit.fence_lineage.is_some() }

    pub(crate) fn fence_namespace(&self) -> Option<rtdb_typed::fence::FenceNamespace> {
        self.submit.fence_namespace(self.fence_actor?)
    }

    /// Whether everything the submission applied is erasure ([`rtdb_typed::submit::erases_only`]).
    pub(crate) fn erased_only(&self) -> bool {
        step::applied_alone(matches!(self.answered, Answered::Applied(_)), self.condition_adds.len())
            && rtdb_typed::submit::erases_only(&self.submit.ops, None)
    }

    fn arm(&self) -> proto::RequestArm {
        proto::RequestArm {
            ops: self.submit.ops.iter().map(typed::mutation).collect(),
            condition_adds: self.condition_adds.iter().map(typed::bounded_add).collect(),
            fit: self.fit.iter().flat_map(AdmittedBoundFit::groups).map(typed::bound_group).collect(),
            denies_procedure: self.denies_procedure.then_some(true),
        }
    }

    fn message(&self) -> proto::RecordedSubmission {
        use proto::recorded_submission::Kept;
        let kept = match self.answered {
            Answered::Applied(Branch::Primary) => Some(Kept::AppliedPrimary(self.arm())),
            Answered::Applied(Branch::Alternative) => Some(Kept::AppliedAlternative(self.arm())),
            Answered::Full(Branch::Primary) => Some(Kept::FullPrimary(self.arm())),
            Answered::Full(Branch::Alternative) => Some(Kept::FullAlternative(self.arm())),
            Answered::Refused => None,
        };
        proto::RecordedSubmission {
            principal: Some(self.principal.to_vec()),
            database_id: Some(self.submit.database_id.to_vec()),
            retry_key: Some(self.submit.retry_key.as_bytes().to_vec()),
            within: self.submit.within.map(typed::history_window),
            fence_actor: self.fence_actor.map(|actor| actor.digest().to_vec()),
            fence_lineage: self.submit.fence_lineage.as_ref().map(|name| name.as_str().to_owned()),
            fences: fences::premises(&self.fences),
            publication_manifest: self.publication_manifest.map(|digest| digest.to_vec()),
            publication_intent: self.publication_intent.map(|digest| digest.to_vec()),
            premises: self.premises.map(|digest| digest.to_vec()),
            primary: self.primary.map(|digest| digest.to_vec()),
            alternative: self.alternative.map(|digest| digest.to_vec()),
            blinding: self.blinding.map(|blinding| blinding.expose().to_vec()),
            names_binding: self.names_binding.then_some(true),
            kept,
        }
    }

    fn of_message(message: proto::RecordedSubmission) -> Result<Self> {
        let digest = |bytes: Option<Vec<u8>>| bytes.map(|bytes| array(bytes, "request commitment")).transpose();
        let retry_key = RetryIdentity::decode_ledger_bytes(&required(message.retry_key, "a submission's retry key")?)
            .map_err(|_| invalid_record())?;
        let (answered, arm) = answered_arm(message.kept);
        let lineage = message.fence_lineage.map(|name| FenceLineageName::new(&name).ok_or_else(invalid_record)).transpose()?;
        let submission = Self {
            principal: array(required(message.principal, "a submission's principal")?, "principal")?,
            fences: fences::premises_of(message.fences)?,
            fence_actor: message.fence_actor.map(|actor| array(actor, "fence actor").map(FenceActor::new)).transpose()?,
            publication_manifest: digest(message.publication_manifest)?,
            publication_intent: digest(message.publication_intent)?,
            answered,
            submit: Submit {
                fence_lineage: lineage,
                blinding: None,
                database_id: array(required(message.database_id, "a submission's database")?, "submission database")?,
                retry_key,
                guards: Vec::new(),
                ops: arm.ops.into_iter().map(typed::mutation_of).collect::<Result<_>>()?,
                alternative: None,
                within: message.within.map(typed::history_window_of).transpose()?,
            },
            condition_adds: arm.condition_adds.into_iter().map(typed::bounded_add_of).collect::<Result<_>>()?,
            fit: fit_of(arm.fit)?,
            denies_procedure: arm.denies_procedure.is_some(),
            premises: digest(message.premises)?,
            primary: digest(message.primary)?,
            alternative: digest(message.alternative)?,
            blinding: digest(message.blinding)?.map(PartBlinding::new),
            names_binding: message.names_binding.is_some(),
        };
        let primary = answered.kept() == Some(Branch::Primary);
        let alternative = answered.kept() == Some(Branch::Alternative);
        if !submission.fences_agree() || submission.arms_contradict(primary, alternative)
            || submission.withheld_contradicts(primary) || !submission.condition_agrees(primary, alternative)
        {
            return Err(invalid_record());
        }
        Ok(submission)
    }

    /// Whether a record names the actor, the lineage and the manifest that its fences and its publication need.
    fn fences_agree(&self) -> bool {
        step::fences_named(
            self.fence_actor.is_some(), self.submit.needs_actor(), self.submit.has_fence_writes(), self.submit.fence_lineage.is_some(),
        ) && step::intent_stands(self.publication_intent.is_some(), self.publication_manifest.is_some())
    }

    /// Whether an arm is both kept and committed to or neither, or an alternative lacks its condition.
    fn arms_contradict(&self, primary: bool, alternative: bool) -> bool {
        let (submission, answered) = (self, self.answered);
        // An alternative has a condition, which the premises commit to.
        !step::condition_committed(submission.has_alternative(), submission.premises.is_some())
            // Each arm is either kept or committed to.
            || submission.primary.is_some() == primary || (submission.alternative.is_some() && alternative)
            || (submission.blinding.is_some() && answered == Answered::Refused)
    }

    /// Whether the record tells of a lineage or a binding point that no arm of it can have, or keeps back one that its arm has.
    fn withheld_contradicts(&self, primary: bool) -> bool {
        let submission = self;
        let kept_names_binding = submission.submit.binding_points().next().is_some();
        // The lineage may be for a fence that a withheld arm writes. With no arm withheld it is the kept arm's.
        !step::lineage_stands(primary, submission.alternative.is_some(), submission.submit.fence_lineage_matches_writes())
            // The kept arm's points are the submission's. With no arm withheld they are all of them.
            || (kept_names_binding && !submission.names_binding)
            || (primary && submission.alternative.is_none() && submission.names_binding != kept_names_binding)
    }

    /// Whether the record keeps of a condition only what selected the kept arm.
    fn condition_agrees(&self, primary: bool, alternative: bool) -> bool {
        step::adds_stand(self.condition_adds.len(), primary, self.alternative.is_some())
            && step::selection_stands(self.fit.is_some(), self.denies_procedure, alternative)
    }
}

/// The answer that a message tells by its kept arm, and that arm. A refusal keeps none.
fn answered_arm(kept: Option<proto::recorded_submission::Kept>) -> (Answered, proto::RequestArm) {
    use proto::recorded_submission::Kept;
    match kept {
        Some(Kept::AppliedPrimary(arm)) => (Answered::Applied(Branch::Primary), arm),
        Some(Kept::AppliedAlternative(arm)) => (Answered::Applied(Branch::Alternative), arm),
        Some(Kept::FullPrimary(arm)) => (Answered::Full(Branch::Primary), arm),
        Some(Kept::FullAlternative(arm)) => (Answered::Full(Branch::Alternative), arm),
        None => (Answered::Refused, proto::RequestArm::default()),
    }
}

/// The fit that a kept arm tells, `None` where it names no group.
fn fit_of(groups: Vec<proto::BoundGroup>) -> Result<Option<AdmittedBoundFit>> {
    if groups.is_empty() { return Ok(None); }
    AdmittedBoundFit::new(groups.into_iter().map(typed::bound_group_of).collect::<Result<_>>()?).map(Some).ok_or_else(invalid_record)
}

impl Recorded {
    pub fn submission(&self) -> Option<&RecordedSubmission> {
        match &self.body {
            Body::Typed(submission) => Some(submission),
            Body::Native(_) => None,
        }
    }

    pub(crate) fn custody_edep(&self) -> Option<u64> { self.custody_edep }

    pub(crate) fn client_admission_digest(&self) -> Option<Digest> { self.client_admission }

    pub(crate) fn anchor(&self) -> Place { self.anchor }

    pub(crate) fn retained_publication_intent(&self) -> Option<Digest> {
        Some(crate::publication::retained_intent(self.submission()?.publication_intent?, self.custody_edep, self.client_admission))
    }

    /// What a record of `request` keeps under `answered`. An ordinary request keeps no part, whatever its answer: `canonical`
    /// is committed to, and the record holds the effects it had.
    fn of(request: &GuardedWrite, canonical: &CanonicalRequest, answered: Answered) -> Result<Self> {
        Ok(Self {
            key: request.key.clone(), anchor: request.anchor,
            custody_edep: request.adapter.as_ref().and_then(|adapter| adapter.custody_edep),
            client_admission: request.client_admission_digest(), body: Self::body_of(request, canonical, answered)?,
        })
    }

    fn body_of(request: &GuardedWrite, canonical: &CanonicalRequest, answered: Answered) -> Result<Body> {
        Ok(match &request.adapter {
            None => Body::Native(Sha256::new_with_prefix(NATIVE_COMMITMENT).chain_update(canonical.as_bytes()).finalize().into()),
            Some(adapter) => {
                let submit = &adapter.submit;
                let kept = answered.kept();
                let (primary, alternative) = (kept == Some(Branch::Primary), kept == Some(Branch::Alternative));
                let commitments = fenced_commitments(submit)?;
                let ops = match kept_arm::arm_of(answered, &submit.ops, submit.selected_ops(Branch::Alternative)) {
                    KeptArm::Whole(ops) => ops.to_vec(),
                    KeptArm::Nothing => Vec::new(),
                    KeptArm::Missing => return Err(invalid_record()),
                };
                Body::Typed(Box::new(RecordedSubmission {
                    principal: adapter.principal,
                    fences: adapter.fences.clone(),
                    fence_actor: kept_actor(adapter.fence_actor, submit, &ops),
                    publication_manifest: adapter.publication_manifest, publication_intent: adapter.publication_intent,
                    answered,
                    premises: commitments.premises,
                    primary: (!primary).then_some(commitments.primary),
                    alternative: commitments.alternative.filter(|_| !alternative),
                    blinding: submit.blinding.zip(kept).map(|(blinding, branch)| blinding.of_part(branch.into())),
                    names_binding: submit.binding_points().next().is_some(),
                    submit: Submit {
                        fence_lineage: submit.fence_lineage.clone(),
                        blinding: None,
                        database_id: submit.database_id,
                        retry_key: submit.retry_key.clone(),
                        guards: Vec::new(),
                        ops,
                        alternative: None,
                        within: submit.within,
                    },
                    condition_adds: kept_adds(submit, primary),
                    fit: kept_fit(submit, alternative),
                    denies_procedure: step::denies(alternative, submit.procedure_digest().is_some()),
                }))
            }
        })
    }

    fn encode(&self) -> RecordedRequest {
        use proto::recorded_request::Body as Wire;
        let payload = proto::RecordedRequest {
            key: Some(self.key.as_bytes().to_vec()),
            body: Some(match &self.body {
                Body::Native(commitment) => Wire::Native(commitment.to_vec()),
                Body::Typed(submission) => Wire::Submission(submission.message()),
            }),
        }.encode_to_vec();
        let payload = bind_custody_edep(bind_client_admission(payload, self.client_admission), self.custody_edep);
        RecordedRequest(bind_place(payload, self.anchor))
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        use proto::recorded_request::Body as Wire;
        let (anchor, payload) = split_anchor(bytes);
        let (custody_edep, payload) = split_custody_edep(payload)?;
        let (client_admission, payload) = split_client_admission_tag(payload)?;
        let message = proto::RecordedRequest::decode(payload).map_err(|_| invalid_record())?;
        let recorded = Self {
            key: RetryIdentity::decode_ledger_bytes(&required(message.key, "a request's key")?).map_err(|_| invalid_record())?,
            anchor,
            custody_edep,
            client_admission: client_admission.copied(),
            body: match required(message.body, "a request's body")? {
                Wire::Native(commitment) => Body::Native(array(commitment, "request commitment")?),
                Wire::Submission(submission) => Body::Typed(Box::new(RecordedSubmission::of_message(submission)?)),
            },
        };
        // A part the message has no field for would be skipped above and is refused here.
        if !step::custody_stands(custody_edep.is_some(), recorded.submission().is_some()) || recorded.encode().as_bytes() != bytes {
            return Err(invalid_record());
        }
        Ok(recorded)
    }
}

/// The commitments to the parts of a submission. Replay reads that an arm writes a fence from the lineage alone.
fn fenced_commitments(submit: &Submit) -> Result<Commitments> {
    if !submit.fence_lineage_matches_writes() { return Err(invalid_record()); }
    Ok(commitments(submit))
}

/// The fit that selected the alternative arm, where the record keeps that arm.
fn kept_fit(submit: &Submit, alternative: bool) -> Option<AdmittedBoundFit> {
    submit.fit_condition().filter(|_| alternative).cloned()
}

/// The actor that a record keeps. The counters of a withheld arm took no add, so only the kept arm's need the actor.
fn kept_actor(actor: Option<FenceActor>, submit: &Submit, ops: &[Mutation]) -> Option<FenceActor> {
    let counts = ops.iter().any(|op| matches!(op, Mutation::AddOwnerCounter(_)));
    actor.filter(|_| step::keeps_actor(submit.fence_lineage.is_some(), counts))
}

/// The adds of the primary arm's condition, where the record keeps that arm.
fn kept_adds(submit: &Submit, primary: bool) -> Vec<BoundedAdd> {
    if primary { submit.selected_adds(Branch::Primary).to_vec() } else { Vec::new() }
}

impl RecordedRequest {
    /// What a record of `request` keeps once it is answered as `answered`.
    pub(crate) fn of(request: &GuardedWrite, answered: Answered) -> Result<Self> {
        Self::of_canonical(request, &request.canonical_request()?, answered)
    }

    /// What a record of `request` keeps once it is refused, and what one of an ordinary request always keeps.
    pub fn refused(request: &GuardedWrite) -> Result<Self> { Self::of(request, Answered::Refused) }

    /// [`RecordedRequest::of`] for a caller that holds the canonical encoding.
    pub(crate) fn of_canonical(request: &GuardedWrite, canonical: &CanonicalRequest, answered: Answered) -> Result<Self> {
        Ok(Recorded::of(request, canonical, answered)?.encode())
    }

    /// An order of the database's own, which names its subject and carries nothing a client wrote.
    pub(crate) fn order(payload: Vec<u8>, custody_edep: Option<u64>) -> Self { Self(bind_custody_edep(payload, custody_edep)) }

    /// The place the request anchored its receipt at.
    pub fn anchor(&self) -> Place { split_anchor(&self.0).0 }

    pub(crate) fn payload(&self) -> Result<&[u8]> {
        let payload = split_custody_edep(split_anchor(&self.0).1)?.1;
        Ok(split_client_admission_tag(payload)?.1)
    }

    pub(crate) fn custody_edep(&self) -> Result<Option<u64>> {
        Ok(split_custody_edep(split_anchor(&self.0).1)?.0)
    }

    pub(crate) fn client_admission_digest(&self) -> Result<Option<Digest>> {
        let (_, payload) = split_anchor(&self.0);
        let (_, payload) = split_custody_edep(payload)?;
        Ok(split_client_admission_tag(payload)?.0.copied())
    }

    pub fn decode(&self) -> Result<Recorded> { Recorded::decode(&self.0) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Effects;
    use rtdb_typed::{model::TableName, submit::{Alternative, AssertionGroup, Condition, Guard, GlobalRef}};
    use rtdb_value::coord::Version;

    fn holds(bytes: &[u8], content: &str) -> bool { bytes.windows(content.len()).any(|window| window == content.as_bytes()) }

    fn delete(id: &str) -> Mutation {
        Mutation::Delete {
            table: TableName::new("app", "notes").unwrap(), place: b"home".to_vec(), id: id.as_bytes().to_vec(), units: Default::default(),
        }
    }

    /// A submission whose guard, condition and two arms each name a word of their own.
    fn two_arms() -> GuardedWrite {
        let global = |name: &str| Guard::Global {
            record: GlobalRef::Named(name.into()), generation: Version(1),
        };
        let retry_key = RetryIdentity::perpetual([5; 16]).unwrap();
        GuardedWrite::adapter([2; 32], Submit {
            fence_lineage: None, blinding: None, database_id: [1; 32], retry_key, guards: vec![global("guard-word")],
            ops: vec![delete("primary-word")],
            alternative: Some(Alternative {
                condition: Condition::Guards(AssertionGroup::new(vec![global("condition-word")]).unwrap()),
                on_false: vec![delete("alternative-word")],
            }),
            within: None,
        })
    }

    #[test]
    fn a_record_keeps_the_applied_arm_and_no_other_content() {
        let request = two_arms();
        let whole = crate::adapter::ordered_fingerprint(request.adapter.as_ref().unwrap(), &request.adapter.as_ref().unwrap().submit, None).unwrap();
        for (answered, kept) in [
            (Answered::Applied(Branch::Primary), Some("primary-word")), (Answered::Full(Branch::Primary), Some("primary-word")),
            (Answered::Applied(Branch::Alternative), Some("alternative-word")), (Answered::Full(Branch::Alternative), Some("alternative-word")),
            (Answered::Refused, None),
        ] {
            let recorded = RecordedRequest::of(&request, answered).unwrap();
            for word in ["guard-word", "condition-word", "primary-word", "alternative-word"] {
                assert_eq!(holds(recorded.as_bytes(), word), kept == Some(word), "{word} under {answered:?}");
            }
            let opened = recorded.decode().unwrap();
            let submission = opened.submission().unwrap();
            assert_eq!(submission.answered, answered);
            assert_eq!(crate::adapter::recorded_fingerprint(submission, None, None).unwrap(), whole, "{answered:?}");
            assert_eq!(opened.encode(), recorded);
        }
    }

    #[test]
    fn a_record_of_a_blinded_submission_holds_its_kept_arm_s_blinding_alone() {
        use rtdb_typed::submit::{Blinding, Part};

        let blinding = Blinding::new([0xB7; 32]);
        let mut request = two_arms();
        let plain = crate::adapter::commitments(&request.adapter.as_ref().unwrap().submit);
        request.adapter.as_mut().unwrap().submit.blinding = Some(blinding);
        let submission = request.adapter.as_ref().unwrap();
        let whole = crate::adapter::ordered_fingerprint(submission, &submission.submit, None).unwrap();
        let blinded = crate::adapter::commitments(&submission.submit);
        assert!(plain.premises != blinded.premises && plain.primary != blinded.primary && plain.alternative != blinded.alternative);
        for (answered, kept) in [
            (Answered::Applied(Branch::Primary), Some(Part::Primary)), (Answered::Full(Branch::Alternative), Some(Part::Alternative)),
            (Answered::Refused, None),
        ] {
            let recorded = RecordedRequest::of(&request, answered).unwrap();
            let has = |value: &[u8]| recorded.as_bytes().windows(value.len()).any(|window| window == value);
            assert!(!has(blinding.expose()), "no record holds the submission's own value");
            for part in [Part::Premises, Part::Primary, Part::Alternative] {
                assert_eq!(has(blinding.of_part(part).expose()), kept == Some(part), "{part:?} under {answered:?}");
            }
            let opened = recorded.decode().unwrap();
            assert_eq!(crate::adapter::recorded_fingerprint(opened.submission().unwrap(), None, None).unwrap(), whole);
        }
        // The writer that decides a forwarded request needs the value.
        let reopened = GuardedWrite::decode_canonical_request(request.canonical_request().unwrap().as_bytes()).unwrap();
        assert_eq!(reopened.adapter_submit().unwrap().1.blinding, Some(blinding));
    }

    #[test]
    fn a_record_says_that_a_withheld_arm_names_a_binding() {
        use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};
        use rtdb_typed::submit::PutRow;

        let unit = BoundUnit::new_dated(54, 0, [3; 10]).unwrap();
        let binding = BindingRef { place: b"home".to_vec(), subject: [42; 32], intent: BindingIntent::Propose(unit) };
        let bound = Mutation::PutBound {
            table: TableName::new("app", "notes").unwrap(),
            row: PutRow {
                bound_debits: Default::default(), id: b"bound".to_vec(), place: b"home".to_vec(), units: Default::default(),
                valid_from: None, valid_to: None, expires: None, columns: Default::default(),
            },
            bindings: vec![binding],
        };
        let mut request = two_arms();
        request.adapter.as_mut().unwrap().submit.ops = vec![bound];
        for (answered, kept) in [
            (Answered::Applied(Branch::Primary), true), (Answered::Applied(Branch::Alternative), false), (Answered::Refused, false),
        ] {
            let recorded = RecordedRequest::of(&request, answered).unwrap();
            let opened = recorded.decode().unwrap();
            let submission = opened.submission().unwrap();
            assert!(submission.names_binding, "{answered:?}");
            assert_eq!(submission.submit.binding_points().next().is_some(), kept, "{answered:?}");
            let mut message = proto::RecordedRequest::decode(recorded.as_bytes()).unwrap();
            let Some(proto::recorded_request::Body::Submission(edited)) = &mut message.body else { unreachable!("typed") };
            edited.names_binding = None;
            // Only a kept arm can contradict the flag.
            assert_eq!(RecordedRequest::from_log(message.encode_to_vec()).decode().is_err(), kept, "{answered:?}");
        }
        assert!(!RecordedRequest::refused(&two_arms()).unwrap().decode().unwrap().submission().unwrap().names_binding);
    }

    #[test]
    fn every_part_a_record_withholds_still_binds_it() {
        let request = two_arms();
        let refused = RecordedRequest::refused(&request).unwrap();
        let edits: [fn(&mut Submit); 5] = [
            |submit| submit.blinding = Some(rtdb_typed::submit::Blinding::new([0; 32])),
            |submit| submit.guards.clear(),
            |submit| submit.ops.push(delete("more")),
            |submit| submit.alternative.as_mut().unwrap().on_false.clear(),
            |submit| submit.alternative = None,
        ];
        for edit in edits {
            let mut other = request.clone();
            edit(&mut other.adapter.as_mut().unwrap().submit);
            assert_ne!(RecordedRequest::refused(&other).unwrap(), refused);
        }
    }

    #[test]
    fn a_record_with_a_part_its_answer_withholds_does_not_open() {
        let recorded = RecordedRequest::of(&two_arms(), Answered::Applied(Branch::Primary)).unwrap();
        let edited = |edit: fn(&mut proto::RecordedSubmission)| {
            let mut message = proto::RecordedRequest::decode(recorded.as_bytes()).unwrap();
            let Some(proto::recorded_request::Body::Submission(submission)) = &mut message.body else { unreachable!("typed") };
            edit(submission);
            RecordedRequest::from_log(message.encode_to_vec()).decode()
        };
        assert!(edited(|_| ()).is_ok());
        assert!(edited(|submission| submission.primary = Some(vec![0; 32])).is_err(), "an arm is kept or committed to, never both");
        assert!(edited(|submission| submission.kept = None).is_err(), "nor neither");
        assert!(edited(|submission| submission.premises = None).is_err(), "an alternative has a condition");
        assert!(edited(|submission| submission.fence_actor = Some(vec![3; 32])).is_err());
        assert!(edited(|submission| submission.blinding = Some(vec![3; 31])).is_err());
        let refused = RecordedRequest::refused(&two_arms()).unwrap();
        let mut message = proto::RecordedRequest::decode(refused.as_bytes()).unwrap();
        let Some(proto::recorded_request::Body::Submission(submission)) = &mut message.body else { unreachable!("typed") };
        submission.blinding = Some(vec![3; 32]);
        assert!(RecordedRequest::from_log(message.encode_to_vec()).decode().is_err(), "a record that keeps no arm has no blinding");
        // A whole request, or any field the message does not have, is refused rather than skipped.
        let canonical = two_arms().canonical_request().unwrap();
        assert!(RecordedRequest::from_log(canonical.as_bytes().to_vec()).decode().is_err());
        let mut longer = recorded.as_bytes().to_vec();
        longer.extend([0x9a, 0x06, 0x01, 0x00]);
        assert!(RecordedRequest::from_log(longer).decode().is_err());
    }

    #[test]
    fn an_ordinary_request_leaves_its_key_and_its_commitment() {
        use crate::model::{Cell, Row, RowEffect};
        use rtdb_value::{id::{EntityId, TableRef}, value::Value};

        let effects = |word: &str| Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "docs"), if_absent: false,
            rows: vec![Row { id: EntityId::String("a".into()), valid: None,
                cells: [("body".to_owned(), Cell::Value(Value::Utf8(word.into())))].into_iter().collect() }],
        }]);
        let mut request = two_arms();
        request.adapter = None;
        (request.then, request.otherwise) = (effects("then-word"), effects("otherwise-word"));
        let recorded = RecordedRequest::refused(&request).unwrap();
        assert!(!holds(recorded.as_bytes(), "then-word") && !holds(recorded.as_bytes(), "otherwise-word"));
        assert_eq!(recorded.decode().unwrap().key, request.key);
        request.otherwise = effects("another-word");
        assert_ne!(RecordedRequest::refused(&request).unwrap(), recorded);
    }

    #[test]
    fn a_record_tells_a_callers_append_from_every_other_record() {
        let kind = |request: &GuardedWrite, answered| {
            RecordedRequest::of(request, answered).unwrap().decode().unwrap().submission().unwrap().kind()
        };
        let caller = two_arms();
        let mut writer = two_arms();
        writer.adapter.as_mut().unwrap().principal = SWEEP_PRINCIPAL;
        let mut published = two_arms();
        published.adapter.as_mut().unwrap().publication_manifest = Some([6; 32]);
        for branch in [Branch::Primary, Branch::Alternative] {
            assert_eq!(kind(&caller, Answered::Applied(branch)), SubmissionKind::Append(branch));
            assert_eq!(kind(&writer, Answered::Applied(branch)), SubmissionKind::Maintenance(branch));
            assert_eq!(kind(&published, Answered::Applied(branch)), SubmissionKind::Publication(branch));
            for request in [&caller, &writer, &published] {
                assert_eq!(kind(request, Answered::Full(branch)), SubmissionKind::Full(branch));
                assert_eq!(kind(request, Answered::Refused), SubmissionKind::Refusal);
            }
        }
    }
}
