//! The complete reply to a single Submit, including progress and the final stream status.
//!
//! The transport authenticates the peer. This passive decoder checks the protocol before
//! a caller can classify any answer as durable. A caller that also requires a certified
//! writer checks the returned reply with `crate::evidence::reply::ReplyVerifier`.
use rtdb_typed::submit::decision::RefusalClass;
use rtdb_value::coord::{DatabaseId, SpeculativeGeneration};
use rtdb_wire::status::Status;

use super::{proto, recorded_refusal_class, speculative_generation, submit_stream_step as step};
use proto::{refusal::{Effect, Reason}, submit_reply::Outcome};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_stream_w40_step;
use submit_stream_w40_step as fits;

/// A malformed stream has no effect judgement. A transport status is still subject
/// to the caller's authority and effect checks.
#[derive(Debug)]
pub enum Failure {
    Malformed,
    Interrupted(Status),
}

/// Only a complete, admitted stream can produce a terminal reply.
#[derive(Debug)]
pub struct Terminal(proto::SubmitReply);

impl Terminal {
    pub fn into_reply(self) -> proto::SubmitReply { self.0 }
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
    pub fn new(request: &proto::SubmitRequest, floor: Option<u64>) -> Result<Self, Status> {
        let database = DatabaseId(request.database_id.as_ref().try_into().map_err(|_| super::invalid("invalid submit database"))?);
        if database.0 == [0; 16] { return Err(super::invalid("missing submit database")); }
        let generation = request.basis_generation.as_ref().map(speculative_generation).transpose()?;
        let (not_before, before) = proto::HistoryWindow::limits(request.within.as_ref()).map_err(crate::status::field_refused)?;
        Ok(Self { database, floor, generation, not_before, before })
    }

    fn admit_reply(
        &self, announced: &mut Option<u64>, reply: Result<Option<proto::SubmitReply>, Status>,
        progress: &mut impl FnMut(u64, SpeculativeGeneration),
    ) -> Result<Option<Terminal>, Failure> {
        let reply = reply.map_err(|status| interrupted(status, *announced))?.ok_or(Failure::Malformed)?;
        if !self.is_own(&reply.database_id) { return Err(Failure::Malformed); }
        let outcome = reply.outcome.as_ref().ok_or(Failure::Malformed)?;
        let has_refusal_fields = reply.refusal_site.is_some() || reply.refusal_evidence.is_some();
        if let Outcome::Decided(decision) = outcome {
            let (position, generation) = self.notice(*announced, has_refusal_fields, decision)?;
            *announced = Some(position);
            progress(position, generation);
            return Ok(None);
        }
        if !fits::fields_fit(has_refusal_fields, matches!(outcome, Outcome::Refusal(_))) { return Err(Failure::Malformed); }
        self.terminal(outcome, *announced, reply.refusal_evidence.as_ref())?;
        Ok(Some(Terminal(reply)))
    }

    fn is_own(&self, database: &[u8]) -> bool { database == self.database.0.as_slice() }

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

    fn finish(extra: Result<Option<proto::SubmitReply>, Status>, terminal: Terminal) -> Result<Terminal, Failure> {
        let extra = extra.map_err(|_| Failure::Malformed)?;
        if !step::single_reply_complete(extra.is_some()) { return Err(Failure::Malformed); }
        Ok(terminal)
    }

    /// The callback is advisory and runs at most once. A second terminal message
    /// or an error after the terminal message invalidates the whole exchange.
    pub async fn receive(
        self, mut next: impl AsyncFnMut() -> Result<Option<proto::SubmitReply>, Status>,
        mut progress: impl FnMut(u64, SpeculativeGeneration),
    ) -> Result<Terminal, Failure> {
        let mut announced = None;
        loop {
            if let Some(terminal) = self.admit_reply(&mut announced, next().await, &mut progress)? {
                return Self::finish(next().await, terminal);
            }
        }
    }

    /// Streaming counterpart of [`Self::receive`] that avoids `AsyncFnMut` higher-ranked `Send` bounds.
    #[cfg(feature = "grpc")]
    pub async fn receive_stream(
        self, replies: &mut tonic::Streaming<proto::SubmitReply>,
        mut progress: impl FnMut(u64, SpeculativeGeneration),
    ) -> Result<Terminal, Failure> {
        let mut announced = None;
        loop {
            let next = replies.message().await.map_err(Status::from);
            if let Some(terminal) = self.admit_reply(&mut announced, next, &mut progress)? {
                return Self::finish(replies.message().await.map_err(Status::from), terminal);
            }
        }
    }

    fn terminal(
        &self, outcome: &Outcome, announced: Option<u64>, evidence: Option<&proto::RecordedRefusalEvidence>,
    ) -> Result<(), Failure> {
        if let Outcome::Refusal(refusal) = outcome { return self.refusal(refusal, announced, evidence); }
        let cut = settled_cut(outcome, announced).ok_or(Failure::Malformed)?;
        let position = cut.position.ok_or(Failure::Malformed)?;
        if !self.is_own(&cut.database_id) || !step::terminal_consistent(announced, Some(position)) { return Err(Failure::Malformed); }
        // A no-op fence reports the head, which may be genesis. A real decision
        // has a positive position and a time. An unsigned erased answer omits time.
        if !fits::cut_fits(is_decision(outcome), position, cut.time_micros.is_some()) { return Err(Failure::Malformed); }
        Ok(())
    }

    fn refusal(
        &self, refusal: &proto::Refusal, announced: Option<u64>, evidence: Option<&proto::RecordedRefusalEvidence>,
    ) -> Result<(), Failure> {
        let reason = refusal.reason.as_ref().ok_or(Failure::Malformed)?;
        let definite = is_definite(refusal.effect)?;
        if !follows_notice(refusal, reason, definite, announced) { return Err(Failure::Malformed); }
        let Some(cut) = &refusal.recorded_cut else {
            return if evidence.is_none() { Ok(()) } else { Err(Failure::Malformed) };
        };
        // An in-process caller may have left an unsigned receipt. It cannot
        // close a lost exchange across this wire, even if its cut looks valid.
        let proof = evidence.ok_or(Failure::Malformed)?;
        let class = recorded_refusal_class(reason).ok_or(Failure::Malformed)?;
        let bound = fits::is_bound(refusal.appended_nothing, self.class_fits(class, cut.time_micros), is_complete(proof));
        let position = cut.position.ok_or(Failure::Malformed)?;
        if !step::recorded_cut(self.is_own(&cut.database_id), position, cut.time_micros.is_some(), definite, bound) {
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
        Outcome::Decided(_) | Outcome::Refusal(_) => None,
        Outcome::Validated(validated) => {
            validated.took_alternative.filter(|_| step::can_validate(announced)).and(validated.cut.as_ref())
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
        Outcome::Decided(_) | Outcome::Refusal(_) | Outcome::Validated(_) | Outcome::AnswerErased(_) => false,
    }
}

/// Whether a refusal says that nothing was applied. One that says neither this nor that something may have been is malformed.
fn is_definite(effect: i32) -> Result<bool, Failure> {
    match Effect::try_from(effect) {
        Ok(Effect::NotApplied) => Ok(true),
        Ok(Effect::MayHaveApplied) => Ok(false),
        Ok(Effect::Unspecified) | Err(_) => Err(Failure::Malformed),
    }
}

/// Whether a refusal may come after what was announced.
fn follows_notice(refusal: &proto::Refusal, reason: &Reason, definite: bool, announced: Option<u64>) -> bool {
    let Some(position) = announced else { return true };
    let recorded = refusal.recorded_cut.as_ref().and_then(|cut| cut.position);
    definite && step::recorded_refusal(
        position, recorded, matches!(reason, Reason::GenerationEnded(_)), matches!(reason, Reason::Withdrawn(_)),
    )
}

/// An empty commit proof is omitted when the frame's seal already carries it.
fn is_complete(proof: &proto::RecordedRefusalEvidence) -> bool {
    fits::proves_refusal(proof.sealed.is_some(), proof.frame.is_some(), proof.decision.as_ref().map(|opening| opening.salt.len()))
}

fn interrupted(status: Status, announced: Option<u64>) -> Failure {
    // A status cannot stand in for the recorded answer. Only a definite
    // withdrawal or end of generation can contradict announced progress.
    if step::requires_status_evidence(announced) {
        let Some(refusal) = definite_detail(&status) else { return Failure::Malformed };
        if refusal.effect != Effect::NotApplied as i32 || refusal.recorded_cut.is_some() || !step::exceptional_refusal(
            matches!(refusal.reason, Some(Reason::GenerationEnded(_))), matches!(refusal.reason, Some(Reason::Withdrawn(_))),
        ) { return Failure::Malformed; }
    }
    Failure::Interrupted(status)
}

/// A detail cannot contradict its companion metadata. A codec without
/// transport has no authenticated status and cannot discharge a decision.
#[cfg(feature = "grpc")]
fn definite_detail(status: &Status) -> Option<proto::Refusal> {
    use crate::status::admission::{Decision, Operation, admit};
    match admit(status, Operation::MayHaveApplied).decision() {
        Decision::Body(detail) => Some(detail.reply),
        _ => None,
    }
}

#[cfg(not(feature = "grpc"))]
fn definite_detail(_: &Status) -> Option<proto::Refusal> { None }

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{Cut, SubmitReply, refusal::outside_window::Side};

    const DATABASE: [u8; 16] = [3; 16];

    fn generation() -> proto::SpeculativeGeneration {
        proto::SpeculativeGeneration { incarnation: vec![4; 16].into(), generation: 9 }
    }

    fn reply(outcome: Outcome) -> SubmitReply {
        SubmitReply { database_id: DATABASE.to_vec().into(), outcome: Some(outcome), ..Default::default() }
    }

    fn progress(at: u64) -> SubmitReply {
        reply(Outcome::Decided(proto::Decided { position: at, generation: Some(generation()) }))
    }

    fn late(at: u64) -> SubmitReply {
        let cut = Cut { database_id: DATABASE.to_vec().into(), position: Some(at), time_micros: Some(5) };
        let reason = Reason::OutsideWindow(proto::refusal::OutsideWindow { side: Side::Late.into() });
        let mut answer = reply(Outcome::Refusal(proto::Refusal::recorded(cut, reason)));
        answer.refusal_evidence = Some(proto::RecordedRefusalEvidence {
            sealed: Some(Default::default()), frame: Some(Default::default()),
            decision: Some(proto::DecisionEvidence { salt: vec![5; 32].into() }), ..Default::default()
        });
        answer
    }

    fn read(messages: Vec<Result<SubmitReply, Status>>) -> (Vec<u64>, Result<Terminal, Failure>) {
        let request = proto::SubmitRequest {
            database_id: DATABASE.to_vec().into(), within: Some(proto::HistoryWindow::between(None, Some(5))),
            basis_generation: Some(generation()), ..Default::default()
        };
        let exchange = Exchange::new(&request, Some(7)).unwrap();
        let mut noticed = Vec::new();
        let mut messages = messages.into_iter();
        let answer = futures::executor::block_on(exchange.receive(
            async || messages.next().transpose(), |position, _| noticed.push(position),
        ));
        (noticed, answer)
    }

    #[test]
    fn only_a_complete_stream_with_one_matching_terminal_decision_settles() {
        let (noticed, terminal) = read(vec![Ok(progress(8)), Ok(late(8))]);
        assert_eq!(noticed, vec![8]);
        assert_eq!(terminal.unwrap().into_reply(), late(8));
        assert!(read(vec![Ok(late(8))]).1.is_ok());
        let validation = reply(Outcome::Validated(proto::Validated {
            cut: Some(Cut { database_id: DATABASE.to_vec().into(), position: Some(8), time_micros: Some(5) }),
            took_alternative: Some(false),
        }));
        let missing = SubmitReply { refusal_evidence: None, ..late(8) };
        for stream in [
            vec![], vec![Ok(progress(8))], vec![Ok(missing)], vec![Ok(progress(8)), Ok(validation)],
            vec![Ok(progress(8)), Ok(progress(8)), Ok(late(8))], vec![Ok(progress(8)), Ok(late(9))],
            vec![Ok(late(8)), Ok(late(8))], vec![Ok(late(8)), Err(super::super::invalid("broken end"))],
            vec![Ok(progress(8)), Err(super::super::invalid("non-withdrawal after progress"))],
        ] {
            assert!(matches!(read(stream).1, Err(Failure::Malformed)));
        }
    }

    #[test]
    fn a_replay_needs_the_original_time_inside_the_refused_side_and_a_decision_opening() {
        let mut replayed = late(8);
        replayed.refusal_evidence.as_mut().unwrap().replayed = true;
        assert!(read(vec![Ok(replayed.clone())]).1.is_ok(), "the exclusive upper bound itself is late");
        let mut early = replayed.clone();
        let Some(Outcome::Refusal(detail)) = &mut early.outcome else { panic!("expected a refusal") };
        detail.recorded_cut.as_mut().unwrap().time_micros = Some(4);
        assert!(matches!(read(vec![Ok(early)]).1, Err(Failure::Malformed)));
        let mut unsigned = replayed.clone();
        unsigned.refusal_evidence = None;
        assert!(matches!(read(vec![Ok(unsigned)]).1, Err(Failure::Malformed)));
        replayed.refusal_evidence.as_mut().unwrap().decision = None;
        assert!(matches!(read(vec![Ok(replayed)]).1, Err(Failure::Malformed)));
    }

    #[test]
    fn progress_is_advisory_only_after_checking_database_floor_and_generation() {
        let wrong = proto::SpeculativeGeneration { generation: 10, ..generation() };
        for notice in [
            progress(7), SubmitReply { database_id: vec![9; 16].into(), ..progress(8) },
            SubmitReply { refusal_site: Some(1), ..progress(8) },
            reply(Outcome::Decided(proto::Decided { position: 8, generation: None })),
            reply(Outcome::Decided(proto::Decided { position: 8, generation: Some(wrong) })),
        ] {
            let (noticed, terminal) = read(vec![Ok(notice), Ok(late(8))]);
            assert!(noticed.is_empty());
            assert!(matches!(terminal, Err(Failure::Malformed)));
        }
    }
}
