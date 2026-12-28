//! Admission of a transaction receipt and its optional publication evidence.
//!
//! The transport authenticates the peer. This passive decoder checks the protocol before
//! a caller can classify any answer as durable. A caller that also requires a certified
//! writer checks the returned reply with `crate::evidence::reply::ReplyVerifier`.
use rtdb_typed_model::submit::decision::RefusalClass;
use rtdb_storage_encoding::coord::{DatabaseId, SpeculativeGeneration};
use rtdb_wire::status::Status;

use crate::evidence::same_database;
use super::{proto, recorded_refusal_class, speculative_generation, submit_stream_step as step};
use crate::v1::receipt::Outcome;
use proto::Reason;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_stream_w40_step;
use submit_stream_w40_step as fits;

/// A malformed stream has no effect judgement. A transport status is still subject
/// to the caller's authority and effect checks.
#[derive(Debug)]
pub enum Failure {
    Malformed,
}

/// Only a complete, admitted receipt can produce a terminal reply.
#[derive(Debug)]
pub struct Terminal(crate::v1::Receipt);

impl Terminal {
    pub fn into_reply(self) -> crate::v1::Receipt { self.0 }
}

/// Capture the request's decision constraints before dispatch. The caller can
/// supply the basis position of its speculative turn independently of the generation.
pub struct Exchange {
    database: DatabaseId,
    floor: Option<u64>,
    generation: Option<SpeculativeGeneration>,
    not_before: Option<i64>,
    before: Option<i64>,
}

impl Exchange {
    pub fn new(request: &crate::v1::TransactRequest, floor: Option<u64>) -> Result<Self, Status> {
        let database = DatabaseId(request.database_id.as_ref().try_into().map_err(|_| super::invalid("invalid submit database"))?);
        if same_database(&database.0, &[0; 16]) { return Err(super::invalid("missing submit database")); }
        let generation = request.basis_generation.as_ref().map(speculative_generation).transpose()?;
        let (not_before, before) = proto::HistoryWindow::limits(request.within.as_ref()).map_err(crate::status::field_refused)?;
        Ok(Self { database, floor, generation, not_before, before })
    }

    /// The position and the generation that a progress notice announces, if it may come now.
    fn notice(
        &self, announced: Option<u64>, has_refusal_fields: bool, decision: &proto::Decided,
    ) -> Result<(u64, SpeculativeGeneration), Failure> {
        let generation = speculative_generation(decision.generation.as_ref().ok_or(Failure::Malformed)?)
            .map_err(|_| Failure::Malformed)?;
        let position = step::progress_decision(
            announced, has_refusal_fields, decision.position, self.floor, generation.generation,
            self.generation.map(|basis| (basis.incarnation == generation.incarnation, basis.generation)),
        ).ok_or(Failure::Malformed)?;
        Ok((position, generation))
    }

    /// Admit a unary transaction receipt. Publish progress only after the terminal answer agrees.
    pub fn receipt(self, mut receipt: crate::v1::Receipt, mut progress: impl FnMut(u64, SpeculativeGeneration)) -> Result<Terminal, Failure> {
        let publication = receipt.publication.take().as_ref().map(|notice| self.notice(None, false, notice)).transpose()?;
        if !step::unary_fields(
            receipt.key.len(), receipt.basis.is_some(), receipt.system_time_micros != 0,
            receipt.replayed, receipt.erasure.is_some(),
        ) {
            return Err(Failure::Malformed);
        }
        let reply = receipt;
        if !same_database(&reply.database_id, &self.database.0) { return Err(Failure::Malformed); }
        let outcome = reply.outcome.as_ref().ok_or(Failure::Malformed)?;
        if !fits::fields_fit(reply.refusal_evidence.is_some(), matches!(outcome, Outcome::Refusal(_))) {
            return Err(Failure::Malformed);
        }
        self.terminal(outcome, publication.as_ref().map(|(at, _)| *at), reply.refusal_evidence.as_ref())?;
        if let Some((at, generation)) = publication { progress(at, generation); }
        Ok(Terminal(reply))
    }

    fn terminal(
        &self, outcome: &Outcome, announced: Option<u64>, evidence: Option<&proto::RecordedRefusalEvidence>,
    ) -> Result<(), Failure> {
        if let Outcome::Refusal(refusal) = outcome { return self.refusal(refusal, announced, evidence); }
        let cut = settled_cut(outcome, announced).ok_or(Failure::Malformed)?;
        let position = cut.position.ok_or(Failure::Malformed)?;
        if !same_database(&cut.database_id, &self.database.0) || !step::terminal_consistent(announced, Some(position)) {
            return Err(Failure::Malformed);
        }
        // A no-op fence reports the head, which may be genesis. A real decision
        // has a positive position and a time. An unsigned erased answer omits time.
        if !fits::cut_fits(is_decision(outcome), position, cut.time_micros.is_some()) { return Err(Failure::Malformed); }
        Ok(())
    }

    fn refusal(
        &self, refusal: &proto::Refusal, announced: Option<u64>, evidence: Option<&proto::RecordedRefusalEvidence>,
    ) -> Result<(), Failure> {
        let reason = &refusal.reason().ok_or(Failure::Malformed)?;
        let definite = !crate::message_step::status_effect(true, refusal.effect).ok_or(Failure::Malformed)?;
        let recorded = refusal.recorded_cut.as_ref().and_then(|cut| cut.position);
        if !step::refusal_follows(
            announced, recorded, definite, matches!(reason, Reason::GenerationEnded(_)), matches!(reason, Reason::Withdrawn(_)),
        ) { return Err(Failure::Malformed); }
        let Some(cut) = &refusal.recorded_cut else {
            return if evidence.is_none() { Ok(()) } else { Err(Failure::Malformed) };
        };
        // An in-process caller may have left an unsigned receipt. It cannot
        // close a lost exchange across this wire, even if its cut looks valid.
        let proof = evidence.ok_or(Failure::Malformed)?;
        let class = recorded_refusal_class(reason).ok_or(Failure::Malformed)?;
        let bound = fits::is_bound(refusal.appended_nothing, self.class_fits(class, cut.time_micros), is_complete(proof));
        let position = cut.position.ok_or(Failure::Malformed)?;
        if !step::recorded_cut(same_database(&cut.database_id, &self.database.0), position, cut.time_micros.is_some(), definite, bound) {
            return Err(Failure::Malformed);
        }
        Ok(())
    }

    /// The retry fingerprint binds the window. Replay checks its original
    /// assigned time against that window and never samples the caller's clock.
    fn class_fits(&self, class: RefusalClass, at: Option<i64>) -> bool {
        match class {
            RefusalClass::OutsideEarly => fits::is_early(self.not_before, at),
            RefusalClass::OutsideLate => self.before.zip(at).is_some_and(|(cap, at)| step::late_time(cap, at)),
            RefusalClass::Fence | RefusalClass::ClockExhausted | RefusalClass::Capacity => true,
        }
    }
}

/// The cut that a reply other than a refusal settles at, if its parts agree.
fn settled_cut(outcome: &Outcome, announced: Option<u64>) -> Option<&proto::Cut> {
    match outcome {
        Outcome::Refusal(_) | Outcome::Then(_) | Outcome::Otherwise(_) | Outcome::HistoryPin(_) => None,
        Outcome::Validated(validated) => {
            validated.cut.as_ref().filter(|_| step::can_validate(announced))
        }
        Outcome::Applied(applied) => {
            fits::applied_fits(!applied.batch_digest.is_empty(), announced.is_some()).then_some(applied.cut.as_ref()).flatten()
        }
        Outcome::ErasedLate(late) => late.applied.as_ref().filter(|a| !a.erasures.is_empty()).and_then(|a| a.cut.as_ref()),
        Outcome::AnswerErased(answer) => erased_cut(answer),
    }
}

fn erased_cut(answer: &proto::AnswerErased) -> Option<&proto::Cut> {
    answer.cut.as_ref().filter(|cut| fits::erased_fits(
        answer.frame.is_some(), answer.sealed.is_some(), cut.time_micros.is_some(), answer.commit.is_some(), cut.position,
    ))
}

/// Whether the log holds the answer as a decision of its own.
fn is_decision(outcome: &Outcome) -> bool {
    match outcome {
        Outcome::Applied(applied) => !applied.batch_digest.is_empty(),
        Outcome::ErasedLate(_) => true,
        Outcome::Refusal(_) | Outcome::Validated(_) | Outcome::AnswerErased(_)
        | Outcome::Then(_) | Outcome::Otherwise(_) | Outcome::HistoryPin(_) => false,
    }
}

/// An empty commit proof is omitted when the frame's seal already carries it.
fn is_complete(proof: &proto::RecordedRefusalEvidence) -> bool {
    fits::proves_refusal(proof.sealed.is_some(), proof.frame.is_some(), proof.decision.as_ref().map(|opening| opening.salt.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{Cut, refusal::outside_window::Side};

    #[test]
    fn unary_receipt_excludes_each_structured_field() {
        use step::unary_fields;
        assert!(unary_fields(0, false, false, false, false));
        assert!(!unary_fields(1, false, false, false, false));
        assert!(!unary_fields(0, true, false, false, false));
        assert!(!unary_fields(0, false, true, false, false));
        assert!(!unary_fields(0, false, false, true, false));
        assert!(!unary_fields(0, false, false, false, true));
    }

    const DATABASE: [u8; 16] = [3; 16];

    fn generation() -> proto::SpeculativeGeneration {
        proto::SpeculativeGeneration { incarnation: vec![4; 16].into(), generation: 9 }
    }

    fn reply(outcome: Outcome) -> crate::v1::Receipt {
        crate::v1::Receipt { database_id: DATABASE.to_vec().into(), outcome: Some(outcome), ..Default::default() }
    }

    fn progress(at: u64) -> proto::Decided {
        proto::Decided { position: at, generation: Some(generation()) }
    }

    fn late(at: u64) -> crate::v1::Receipt {
        let cut = Cut { database_id: DATABASE.to_vec().into(), position: Some(at), time_micros: Some(5) };
        let reason = Reason::OutsideWindow(proto::refusal::OutsideWindow { side: Side::Late.into() });
        let mut answer = reply(Outcome::Refusal(proto::Refusal::recorded(cut, reason)));
        answer.refusal_evidence = Some(proto::RecordedRefusalEvidence {
            sealed: Some(Default::default()), frame: Some(Default::default()),
            decision: Some(proto::DecisionEvidence { salt: vec![5; 32].into() }), ..Default::default()
        });
        answer
    }

    fn read(publication: Option<proto::Decided>, terminal: Option<crate::v1::Receipt>) -> (Vec<u64>, Result<Terminal, Failure>) {
        let request = crate::v1::TransactRequest {
            database_id: DATABASE.to_vec().into(), within: Some(proto::HistoryWindow::between(None, Some(5))),
            basis_generation: Some(generation()), ..Default::default()
        };
        let exchange = Exchange::new(&request, Some(7)).unwrap();
        let mut noticed = Vec::new();
        let answer = exchange.receipt(crate::v1::Receipt { publication, ..terminal.unwrap_or_default() }, |position, _| noticed.push(position));
        (noticed, answer)
    }

    #[test]
    fn only_a_matching_receipt_can_publish_progress() {
        let (noticed, terminal) = read(Some(progress(8)), Some(late(8)));
        assert_eq!(noticed, vec![8]);
        assert_eq!(terminal.unwrap().into_reply(), late(8));
        assert!(read(None, Some(late(8))).1.is_ok());
        let validation = reply(Outcome::Validated(proto::Validated {
            cut: Some(Cut { database_id: DATABASE.to_vec().into(), position: Some(8), time_micros: Some(5) }),
        }));
        let missing = crate::v1::Receipt { refusal_evidence: None, ..late(8) };
        let other = crate::v1::Receipt { database_id: vec![9; 16].into(), ..late(8) };
        let mut short_cut = late(8);
        let Some(Outcome::Refusal(detail)) = &mut short_cut.outcome else { panic!("expected a refusal") };
        detail.recorded_cut.as_mut().unwrap().database_id = vec![3; 15].into();
        for terminal in [None, Some(missing), Some(validation), Some(late(9)), Some(other), Some(short_cut)] {
            let (noticed, result) = read(Some(progress(8)), terminal);
            assert!(noticed.is_empty());
            assert!(matches!(result, Err(Failure::Malformed)));
        }
    }

    #[test]
    fn generation_end_excuses_a_missing_cut_but_never_an_uncertain_effect_after_progress() {
        let refusal = |effect| reply(Outcome::Refusal(proto::Refusal::new(Reason::GenerationEnded(proto::Empty {}), effect)));
        let uncertain = refusal(proto::RefusalEffect::MayHaveApplied);
        assert!(read(None, Some(uncertain.clone())).1.is_ok());
        let (noticed, result) = read(Some(progress(8)), Some(uncertain));
        assert!(noticed.is_empty());
        assert!(matches!(result, Err(Failure::Malformed)));
        let (noticed, result) = read(Some(progress(8)), Some(refusal(proto::RefusalEffect::NotApplied)));
        assert!(result.is_ok());
        assert_eq!(noticed, vec![8]);
    }

    #[test]
    fn a_replay_needs_the_original_time_inside_the_refused_side_and_a_decision_opening() {
        let mut replayed = late(8);
        replayed.refusal_evidence.as_mut().unwrap().replayed = true;
        assert!(read(None, Some(replayed.clone())).1.is_ok(), "the exclusive upper bound itself is late");
        let mut early = replayed.clone();
        let Some(Outcome::Refusal(detail)) = &mut early.outcome else { panic!("expected a refusal") };
        detail.recorded_cut.as_mut().unwrap().time_micros = Some(4);
        assert!(matches!(read(None, Some(early)).1, Err(Failure::Malformed)));
        let mut unsigned = replayed.clone();
        unsigned.refusal_evidence = None;
        assert!(matches!(read(None, Some(unsigned)).1, Err(Failure::Malformed)));
        replayed.refusal_evidence.as_mut().unwrap().decision = None;
        assert!(matches!(read(None, Some(replayed)).1, Err(Failure::Malformed)));
    }

    #[test]
    fn progress_is_advisory_only_after_checking_database_floor_and_generation() {
        let wrong = proto::SpeculativeGeneration { generation: 10, ..generation() };
        for notice in [
            progress(7),
            proto::Decided { position: 8, generation: None },
            proto::Decided { position: 8, generation: Some(wrong) },
        ] {
            let (noticed, terminal) = read(Some(notice), Some(late(8)));
            assert!(noticed.is_empty());
            assert!(matches!(terminal, Err(Failure::Malformed)));
        }
    }
}
