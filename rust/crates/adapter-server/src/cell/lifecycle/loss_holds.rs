//! The decision about legal holds on what is left of a lost database: who may ask or take it, and its wire form.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_step;

use rtdb_adapter_api::{carried::{self, LossForm}, status::invalid_request_status};
use rtdb_cell::lifecycle::desk::{
    AboveEnd, LossDecisionRefusal, LossHoldDecision,
    LossHoldState, LossHolds, LossHoldsAnswer, LossNamed, NoneStandsBasis,
};
use rtdb_cell_records::records::{Cell, Db};
use rtdb_value::coord::Version;
use tonic::Status;
use uuid::Uuid;

use super::{BoundLifecycle, BoundLifecycleReads, Reply, Verb, admit, reach_step::Wants, reads::reaches_born};
use crate::protocol::{WriteOutcome, lifecycle::refusal, status::WriteRefused, proto::{self, Empty, loss_holds_reply::Answer, refusal::Reason}};

type Decoded<T> = std::result::Result<T, Status>;

// Keep the numbers in the codec contracts tied to the generated protocol.
const _: () = {
    use proto::{loss_hold_decision::Basis, loss_holds::AboveEnd, loss_holds_refused::Reason};
    assert!(Basis::ReadToEnd as i32 == 1 && Basis::ConfirmedByCustody as i32 == 2);
    assert!(AboveEnd::NothingAcknowledged as i32 == 1 && AboveEnd::Unknown as i32 == 2);
    assert!(Reason::OtherLoss as i32 == 1 && Reason::UnreadAboveEnd as i32 == 2);
    assert!(Reason::ReadTooEarly as i32 == 3 && Reason::AlreadyDecided as i32 == 4);
};

fn database(bytes: &[u8]) -> Decoded<Uuid> {
    let invalid = || invalid_request_status("A database id is 16 nonzero bytes");
    if !loss_step::names_database(bytes) { return Err(invalid()); }
    Uuid::from_slice(bytes).map_err(|_| invalid())
}

fn named(loss: &proto::LossNamed) -> Decoded<LossNamed> {
    let LossForm { cell: _, lost, successor, end_version } = carried::loss(loss);
    Ok(LossNamed {
        database: database(lost)?, successor: database(successor)?,
        end_version: end_version.map(Version)
            .ok_or_else(|| invalid_request_status("A loss names the version up to which the successor continues the lost history"))?,
    })
}

fn decision(wire: Option<proto::LossHoldDecision>) -> Decoded<LossHoldDecision> {
    use loss_step::Basis;
    use proto::loss_hold_decision::Decision;

    Ok(match wire.and_then(|wire| wire.decision).ok_or_else(|| invalid_request_status("Silence is no decision about legal holds"))? {
        Decision::NoneStands(none) => LossHoldDecision::NoneStands {
            database: database(&none.database_id)?,
            version: none.version.map(Version)
                .ok_or_else(|| invalid_request_status("The decision names the version at which the holds were read"))?,
            basis: match loss_step::basis_read(none.basis) {
                Some(Basis::ReadToEnd) => NoneStandsBasis::ReadToEnd,
                Some(Basis::ConfirmedByCustody) => NoneStandsBasis::ConfirmedByCustody,
                None => return Err(invalid_request_status("The decision says why no hold can stand")),
            },
        },
        Decision::Released(released) => LossHoldDecision::Released {
            statement: loss_step::is_statement_digest(&released.statement_digest)
                .ok_or_else(|| invalid_request_status("A hold release names its statement by a 32-byte digest"))?,
        },
        Decision::Standalone(_) => LossHoldDecision::Standalone,
    })
}

fn wire_decision(decision: &LossHoldDecision) -> proto::LossHoldDecision {
    use loss_step::Basis;
    use proto::loss_hold_decision::{Decision, Standalone, NoneStands, Released};

    let decision = match *decision {
        LossHoldDecision::NoneStands { database, version, basis } => Decision::NoneStands(NoneStands {
            database_id: database.as_bytes().to_vec().into(), version: Some(version.0),
            basis: loss_step::basis_number(match basis {
                NoneStandsBasis::ReadToEnd => Basis::ReadToEnd,
                NoneStandsBasis::ConfirmedByCustody => Basis::ConfirmedByCustody,
            }),
        }),
        LossHoldDecision::Released { statement } => Decision::Released(Released { statement_digest: statement.to_vec().into() }),
        LossHoldDecision::Standalone => Decision::Standalone(Standalone {}),
    };
    proto::LossHoldDecision { decision: Some(decision) }
}

fn decided(decision: &LossHoldDecision, since_micros: i64) -> proto::loss_hold_state::Decided {
    proto::loss_hold_state::Decided { decision: Some(wire_decision(decision)), since_micros }
}

fn wire_holds(cell: &Cell, holds: &LossHolds) -> proto::LossHolds {
    use proto::loss_hold_state::{NothingLeft, SealedEmpty, State, Waiting};

    let LossNamed { database, successor, end_version } = holds.loss;
    proto::LossHolds {
        loss: Some(proto::LossNamed {
            cell: cell.as_str().to_owned(), lost_database_id: database.as_bytes().to_vec().into(),
            successor_database_id: successor.as_bytes().to_vec().into(), end_version: Some(end_version.0),
        }),
        above_end: loss_step::above_end_number(match holds.above_end {
            AboveEnd::NothingAcknowledged => loss_step::AboveEnd::NothingAcknowledged,
            AboveEnd::Unknown => loss_step::AboveEnd::Unknown,
        }),
        state: Some(proto::LossHoldState { state: Some(match &holds.state {
            LossHoldState::Waiting { since_micros } => State::Waiting(Waiting { since_micros: *since_micros }),
            LossHoldState::Decided { decision, since_micros } => State::Decided(decided(decision, *since_micros)),
            LossHoldState::NothingLeft { since_micros } => State::NothingLeft(NothingLeft { since_micros: *since_micros }),
            LossHoldState::SealedEmpty => State::SealedEmpty(SealedEmpty {}),
        }) }),
    }
}

fn answered(cell: &Cell, answer: LossHoldsAnswer) -> Answer {
    use loss_step::Refusal;
    use proto::loss_holds_reply::NotOpen;

    match answer {
        LossHoldsAnswer::NotOpen => Answer::NotOpen(NotOpen {}),
        LossHoldsAnswer::Holds(holds) => Answer::Holds(wire_holds(cell, &holds)),
        LossHoldsAnswer::Refused(refusal) => {
            let (reason, standing) = loss_step::refusal_number(match &refusal {
                LossDecisionRefusal::OtherLoss => Refusal::OtherLoss,
                LossDecisionRefusal::UnreadAboveEnd => Refusal::UnreadAboveEnd,
                LossDecisionRefusal::ReadTooEarly => Refusal::ReadTooEarly,
                LossDecisionRefusal::AlreadyDecided { decision, since_micros } =>
                    Refusal::AlreadyDecided(decided(decision, *since_micros)),
            });
            Answer::Refused(proto::LossHoldsRefused { reason, standing })
        }
    }
}

/// A question about the loss of one database of `cell`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LossHoldsQuestion { cell: String, database: Db }

impl TryFrom<&proto::ReadLossHoldsRequest> for LossHoldsQuestion {
    type Error = Status;

    fn try_from(request: &proto::ReadLossHoldsRequest) -> Decoded<Self> {
        Ok(Self { cell: request.cell.clone(), database: Db(database(&request.lost_database_id)?) })
    }
}

/// A decision about one loss in `cell`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LossHoldsOrder { cell: String, pub(crate) loss: LossNamed, decision: LossHoldDecision }

impl TryFrom<&proto::DecideLossHoldsRequest> for LossHoldsOrder {
    type Error = Status;

    fn try_from(request: &proto::DecideLossHoldsRequest) -> Decoded<Self> {
        let wire = request.loss.as_ref().ok_or_else(|| invalid_request_status("A decision names the loss that it is about"))?;
        Ok(Self { cell: wire.cell.clone(), loss: named(wire)?, decision: decision(request.decision.clone())? })
    }
}

impl BoundLifecycleReads {
    /// Who may ask or decide about the holds on a lost database. Both calls take their right here and nowhere else.
    ///
    /// `verb` is one of the two. Each needs an access bit of its own over exactly the lost database, and a caller in the
    /// audience that this database had when it ended. The decision destroys what a legal hold can cover, so the bit of the
    /// read decides nothing. No other bit stands in for either, and neither does the configured operator, who presents no
    /// grant. The call names the database by its id. Its birth key and its audience come from the birth
    /// record, which stays for ever.
    async fn admit_loss_holds(&self, verb: Verb, lost: Db) -> Reply<()> {
        if self.capability.is_none() { return Err(Reason::Forbidden(Empty {})); }
        admit(verb, self.capability.as_ref(), self.wall.as_ref())?;
        let desk = &self.reads.desk;
        let binding = desk.records().ended_binding(desk.cell(), lost).await.map_err(|error| refusal(&error))?;
        if !reaches_born(self.capability.as_ref(), Some(&self.creator), lost, binding.as_ref(), Wants::Order) {
            return Err(Reason::Forbidden(Empty {}));
        }
        Ok(())
    }

    /// Any node of the pool answers: the record lies in the storage domain, and no writer holds it.
    pub(crate) async fn read_loss_holds(&self, asked: LossHoldsQuestion) -> Reply<Answer> {
        self.admit_loss_holds(Verb::ReadLossHolds, asked.database).await?;
        let desk = &self.reads.desk;
        if !loss_step::same_cell(&asked.cell, desk.cell().as_str()) { return Ok(other_loss(desk.cell())); }
        let holds = desk.loss_holds(&self.caller, &self.reads.pool, asked.database).await.map_err(|error| refusal(&error))?;
        Ok(answered(desk.cell(), holds.map_or(LossHoldsAnswer::NotOpen, LossHoldsAnswer::Holds)))
    }
}

impl BoundLifecycle {
    pub(crate) async fn decide_loss_holds(&self, order: LossHoldsOrder) -> WriteOutcome<Answer> {
        self.reads().admit_loss_holds(Verb::DecideLossHolds, Db(order.loss.database)).await.map_err(WriteRefused::settled)?;
        let desk = self.api.desk();
        if !loss_step::same_cell(&order.cell, desk.cell().as_str()) { return Ok(other_loss(desk.cell())); }
        desk.decide_loss_holds(&self.caller, self.api.pool(), order.loss, order.decision).await
            .map(|answer| answered(desk.cell(), answer)).map_err(|error| WriteRefused::of(refusal(&error), &error))
    }
}

fn other_loss(cell: &Cell) -> Answer { answered(cell, LossHoldsAnswer::Refused(LossDecisionRefusal::OtherLoss)) }

#[cfg(test)]
mod tests {
    use super::*;

    fn decisions() -> [LossHoldDecision; 4] {
        let none = |basis| LossHoldDecision::NoneStands { database: Uuid::from_u128(3), version: Version(12), basis };
        [none(NoneStandsBasis::ReadToEnd), none(NoneStandsBasis::ConfirmedByCustody),
            LossHoldDecision::Released { statement: [7; 32] }, LossHoldDecision::Standalone]
    }

    /// The custodian can lose its own note of what it decided. It reads the whole decision back and sends that again.
    #[test]
    fn a_decided_loss_answers_its_whole_decision() {
        let cell = Cell::new("cell-1");
        for sent in decisions() {
            assert_eq!(decision(Some(wire_decision(&sent))).unwrap(), sent);
            let loss = LossNamed { database: Uuid::from_u128(1), successor: Uuid::from_u128(2), end_version: Version(100) };
            let state = LossHoldState::Decided { decision: sent, since_micros: 6 };
            let read = answered(&cell, LossHoldsAnswer::Holds(LossHolds { loss, end_at: 0, above_end: AboveEnd::Unknown, state }));
            let Answer::Holds(read) = read else { panic!("a recorded loss is answered") };
            assert_eq!(read.above_end(), proto::loss_holds::AboveEnd::Unknown);
            assert_eq!(read.loss.as_ref().unwrap().end_version, Some(100), "a caller is told the version, not the position");
            assert_eq!(named(read.loss.as_ref().unwrap()).unwrap(), loss);
            let Some(proto::loss_hold_state::State::Decided(read)) = read.state.unwrap().state else { panic!("it is decided") };
            assert_eq!((decision(read.decision).unwrap(), read.since_micros), (sent, 6));

            let refused = answered(&cell, LossHoldsAnswer::Refused(LossDecisionRefusal::AlreadyDecided { decision: sent, since_micros: 6 }));
            let Answer::Refused(refused) = refused else { panic!("a second decision is refused") };
            assert_eq!(refused.reason(), proto::loss_holds_refused::Reason::AlreadyDecided);
            let standing = refused.standing.unwrap();
            assert_eq!((decision(standing.decision).unwrap(), standing.since_micros), (sent, 6));
        }
    }

    #[test]
    fn no_other_refusal_reports_a_standing_decision() {
        use proto::loss_holds_refused::Reason;
        let cell = Cell::new("cell-1");
        for (refusal, reason) in [
            (LossDecisionRefusal::OtherLoss, Reason::OtherLoss),
            (LossDecisionRefusal::UnreadAboveEnd, Reason::UnreadAboveEnd),
            (LossDecisionRefusal::ReadTooEarly, Reason::ReadTooEarly),
        ] {
            let Answer::Refused(answer) = answered(&cell, LossHoldsAnswer::Refused(refusal)) else { panic!("expected refusal") };
            assert_eq!(answer.reason(), reason);
            assert!(answer.standing.is_none());
        }
    }

    #[test]
    fn an_incomplete_loss_or_decision_is_refused() {
        use proto::loss_hold_decision::{Decision, NoneStands, Released};

        let loss = proto::LossNamed { cell: "cell-1".into(), lost_database_id: vec![1; 16].into(), successor_database_id: vec![2; 16].into(), end_version: Some(0) };
        assert!(named(&loss).is_ok());
        assert!(loss_step::same_cell(&loss.cell, "cell-1"));
        assert!(!loss_step::same_cell(&loss.cell, "cell-10"));
        assert!(!loss_step::same_cell(&loss.cell, "Cell-1"));
        assert!(database(&[0; 16]).is_err());
        assert!(database(&[1; 32]).is_err());
        assert_eq!(database(Uuid::from_u128(1).as_bytes()).unwrap(), Uuid::from_u128(1));
        assert!(database(&[1; 15]).is_err());
        assert!(database(&[1; 17]).is_err());
        let released = LossHoldDecision::Released { statement: [0; 32] };
        assert_eq!(decision(Some(wire_decision(&released))).unwrap(), released);
        for broken in [
            proto::LossNamed { end_version: None, ..loss.clone() }, proto::LossNamed { lost_database_id: Default::default(), ..loss.clone() },
            proto::LossNamed { successor_database_id: vec![0; 16].into(), ..loss.clone() },
        ] {
            assert!(named(&broken).is_err());
        }
        let none = NoneStands { database_id: vec![3; 16].into(), version: Some(1), basis: 1 };
        for broken in [
            None,
            Some(Decision::NoneStands(NoneStands { version: None, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { basis: 0, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { basis: 9, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { database_id: Default::default(), ..none.clone() })),
            Some(Decision::Released(Released { statement_digest: vec![7; 16].into() })),
            Some(Decision::Released(Released { statement_digest: vec![7; 31].into() })),
            Some(Decision::Released(Released { statement_digest: vec![7; 33].into() })),
        ] {
            assert!(decision(Some(proto::LossHoldDecision { decision: broken })).is_err());
        }
        assert!(decision(None).is_err());
    }
}
