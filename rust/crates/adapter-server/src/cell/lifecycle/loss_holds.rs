//! The decision about legal holds on what is left of a lost database: who may ask or take it, and its wire form.

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_cell::lifecycle::desk::{
    AboveEnd, LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest, LossDecisionRefusal, LossHoldDecision,
    LossHoldState, LossHolds, LossHoldsAnswer, LossNamed, NoneStandsBasis,
};
use rtdb_cell_records::records::{Cell, Db};
use rtdb_trust::access::AccessVerb;
use rtdb_value::error::Anomaly;
use tonic::Status;
use uuid::Uuid;

use super::{BoundLifecycle, Reply};
use crate::protocol::{lifecycle::refusal, proto::{self, Empty, loss_holds_reply::Answer, refusal::Reason}};

type Decoded<T> = std::result::Result<T, Status>;

fn database(bytes: &[u8]) -> Decoded<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil()).ok_or_else(|| invalid_request_status("A database id is 16 nonzero bytes"))
}

fn named(loss: &proto::LossNamed) -> Decoded<LossNamed> {
    Ok(LossNamed {
        database: database(&loss.lost_database_id)?, successor: database(&loss.successor_database_id)?,
        end: loss.end.ok_or_else(|| invalid_request_status("A loss names the position up to which the successor continues the lost log"))?,
    })
}

fn decision(wire: Option<proto::LossHoldDecision>) -> Decoded<LossHoldDecision> {
    use proto::loss_hold_decision::{Basis, Decision};

    Ok(match wire.and_then(|wire| wire.decision).ok_or_else(|| invalid_request_status("Silence is no decision about legal holds"))? {
        Decision::NoneStands(none) => LossHoldDecision::NoneStands {
            database: database(&none.database_id)?,
            position: none.position.ok_or_else(|| invalid_request_status("The decision names the position at which the holds were read"))?,
            basis: match Basis::try_from(none.basis) {
                Ok(Basis::ReadToEnd) => NoneStandsBasis::ReadToEnd,
                Ok(Basis::ConfirmedByCustody) => NoneStandsBasis::ConfirmedByCustody,
                Ok(Basis::Unspecified) | Err(_) => return Err(invalid_request_status("The decision says why no hold can stand")),
            },
        },
        Decision::Released(released) => LossHoldDecision::Released {
            statement: released.statement_digest.as_ref().try_into()
                .map_err(|_| invalid_request_status("A hold release names its statement by a 32-byte digest"))?,
        },
        Decision::NoInstallation(_) => LossHoldDecision::NoInstallation,
    })
}

fn wire_decision(decision: &LossHoldDecision) -> proto::LossHoldDecision {
    use proto::loss_hold_decision::{Basis, Decision, NoInstallation, NoneStands, Released};

    let decision = match *decision {
        LossHoldDecision::NoneStands { database, position, basis } => Decision::NoneStands(NoneStands {
            database_id: database.as_bytes().to_vec().into(), position: Some(position),
            basis: match basis {
                NoneStandsBasis::ReadToEnd => Basis::ReadToEnd,
                NoneStandsBasis::ConfirmedByCustody => Basis::ConfirmedByCustody,
            }.into(),
        }),
        LossHoldDecision::Released { statement } => Decision::Released(Released { statement_digest: statement.to_vec().into() }),
        LossHoldDecision::NoInstallation => Decision::NoInstallation(NoInstallation {}),
    };
    proto::LossHoldDecision { decision: Some(decision) }
}

fn decided(decision: &LossHoldDecision, since_micros: i64) -> proto::loss_hold_state::Decided {
    proto::loss_hold_state::Decided { decision: Some(wire_decision(decision)), since_micros }
}

fn wire_holds(cell: &Cell, holds: &LossHolds) -> proto::LossHolds {
    use proto::loss_hold_state::{NothingLeft, State, Waiting};

    let LossNamed { database, successor, end } = holds.loss;
    proto::LossHolds {
        loss: Some(proto::LossNamed {
            cell: cell.as_str().to_owned(), lost_database_id: database.as_bytes().to_vec().into(),
            successor_database_id: successor.as_bytes().to_vec().into(), end: Some(end),
        }),
        above_end: match holds.above_end {
            AboveEnd::NothingAcknowledged => proto::loss_holds::AboveEnd::NothingAcknowledged,
            AboveEnd::Unknown => proto::loss_holds::AboveEnd::Unknown,
        }.into(),
        state: Some(proto::LossHoldState { state: Some(match &holds.state {
            LossHoldState::Waiting { since_micros } => State::Waiting(Waiting { since_micros: *since_micros }),
            LossHoldState::Decided { decision, since_micros } => State::Decided(decided(decision, *since_micros)),
            LossHoldState::NothingLeft { since_micros } => State::NothingLeft(NothingLeft { since_micros: *since_micros }),
        }) }),
    }
}

fn answered(cell: &Cell, answer: LossHoldsAnswer) -> Answer {
    use proto::{loss_holds_refused::Reason, loss_holds_reply::NotOpen};

    match answer {
        LossHoldsAnswer::NotOpen => Answer::NotOpen(NotOpen {}),
        LossHoldsAnswer::Holds(holds) => Answer::Holds(wire_holds(cell, &holds)),
        LossHoldsAnswer::Refused(refusal) => {
            let (reason, standing) = match &refusal {
                LossDecisionRefusal::OtherLoss => (Reason::OtherLoss, None),
                LossDecisionRefusal::UnreadAboveEnd => (Reason::UnreadAboveEnd, None),
                LossDecisionRefusal::ReadTooEarly => (Reason::ReadTooEarly, None),
                LossDecisionRefusal::AlreadyDecided { decision, since_micros } =>
                    (Reason::AlreadyDecided, Some(decided(decision, *since_micros))),
            };
            Answer::Refused(proto::LossHoldsRefused { reason: reason.into(), standing })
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

impl BoundLifecycle {
    /// Who may ask or decide about the holds on a lost database. Both calls take their right here and nowhere else.
    ///
    /// Each needs an access bit of its own, in a grant over exactly the lost database whose holder is in its audience. The
    /// decision destroys what a legal hold can cover, so the bit of the read decides nothing, and no other bit stands in for
    /// either. The configured operator presents no grant and is refused. The birth record of a lost database is never deleted,
    /// so a repeat is compared like the first call.
    async fn admit_loss_holds(&self, verb: AccessVerb, lost: Db) -> Reply<()> {
        let Some(capability) = &self.capability else { return Err(Reason::Forbidden(Empty {})) };
        if !capability.admits_lifecycle(verb, self.wall.now()).map_err(|error| refusal(&error))? {
            return Err(Reason::Forbidden(Empty {}));
        }
        self.api.require_reach(Some(capability), Some(&self.creator), lost).await
    }

    /// Any node of the pool answers: the record lies in the storage domain, and no writer holds it.
    pub(crate) async fn read_loss_holds(&self, asked: LossHoldsQuestion) -> Reply<Answer> {
        self.admit_loss_holds(AccessVerb::ReadLossHolds, asked.database).await?;
        let desk = self.api.desk();
        if asked.cell != desk.cell().as_str() { return Ok(other_loss(desk.cell())); }
        let name = self.api.resolve_name_for_db(asked.database).await.map_err(|error| refusal(&error))?;
        let read = LifecycleRead::LossHolds { db: asked.database };
        match desk.read(&self.caller, LifecycleReadRequest { name, pool: self.api.pool().clone(), read }).await {
            Ok(LifecycleReadAnswer::LossHolds(holds)) => {
                Ok(answered(desk.cell(), holds.map_or(LossHoldsAnswer::NotOpen, LossHoldsAnswer::Holds)))
            }
            Ok(_) => Err(refusal(&Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "Expected the answer about a declared loss"))),
            Err(error) => Err(refusal(&error)),
        }
    }

    pub(crate) async fn decide_loss_holds(&self, order: LossHoldsOrder) -> Reply<Answer> {
        self.admit_loss_holds(AccessVerb::DecideLossHolds, Db(order.loss.database)).await?;
        let desk = self.api.desk();
        if order.cell != desk.cell().as_str() { return Ok(other_loss(desk.cell())); }
        desk.decide_loss_holds(&self.caller, self.api.pool(), order.loss, order.decision).await
            .map(|answer| answered(desk.cell(), answer)).map_err(|error| refusal(&error))
    }
}

fn other_loss(cell: &Cell) -> Answer { answered(cell, LossHoldsAnswer::Refused(LossDecisionRefusal::OtherLoss)) }

#[cfg(test)]
mod tests {
    use super::*;

    fn decisions() -> [LossHoldDecision; 4] {
        let none = |basis| LossHoldDecision::NoneStands { database: Uuid::from_u128(3), position: 12, basis };
        [none(NoneStandsBasis::ReadToEnd), none(NoneStandsBasis::ConfirmedByCustody),
            LossHoldDecision::Released { statement: [7; 32] }, LossHoldDecision::NoInstallation]
    }

    /// The custodian can lose its own note of what it decided. It reads the whole decision back and sends that again.
    #[test]
    fn a_decided_loss_answers_its_whole_decision() {
        let cell = Cell::new("cell-1");
        for sent in decisions() {
            assert_eq!(decision(Some(wire_decision(&sent))).unwrap(), sent);
            let loss = LossNamed { database: Uuid::from_u128(1), successor: Uuid::from_u128(2), end: 0 };
            let state = LossHoldState::Decided { decision: sent, since_micros: 6 };
            let read = answered(&cell, LossHoldsAnswer::Holds(LossHolds { loss, above_end: AboveEnd::Unknown, state }));
            let Answer::Holds(read) = read else { panic!("a recorded loss is answered") };
            assert_eq!(named(read.loss.as_ref().unwrap()).unwrap(), loss);
            let Some(proto::loss_hold_state::State::Decided(read)) = read.state.unwrap().state else { panic!("it is decided") };
            assert_eq!((decision(read.decision).unwrap(), read.since_micros), (sent, 6));

            let refused = answered(&cell, LossHoldsAnswer::Refused(LossDecisionRefusal::AlreadyDecided { decision: sent, since_micros: 6 }));
            let Answer::Refused(refused) = refused else { panic!("a second decision is refused") };
            assert_eq!(refused.reason(), proto::loss_holds_refused::Reason::AlreadyDecided);
            assert_eq!(decision(refused.standing.unwrap().decision).unwrap(), sent);
        }
    }

    #[test]
    fn an_incomplete_loss_or_decision_is_refused() {
        use proto::loss_hold_decision::{Decision, NoneStands, Released};

        let loss = proto::LossNamed { cell: "cell-1".into(), lost_database_id: vec![1; 16].into(), successor_database_id: vec![2; 16].into(), end: Some(0) };
        assert!(named(&loss).is_ok());
        for broken in [
            proto::LossNamed { end: None, ..loss.clone() }, proto::LossNamed { lost_database_id: Default::default(), ..loss.clone() },
            proto::LossNamed { successor_database_id: vec![0; 16].into(), ..loss.clone() },
        ] {
            assert!(named(&broken).is_err());
        }
        let none = NoneStands { database_id: vec![3; 16].into(), position: Some(1), basis: 1 };
        for broken in [
            None,
            Some(Decision::NoneStands(NoneStands { position: None, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { basis: 0, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { basis: 9, ..none.clone() })),
            Some(Decision::NoneStands(NoneStands { database_id: Default::default(), ..none.clone() })),
            Some(Decision::Released(Released { statement_digest: vec![7; 31].into() })),
        ] {
            assert!(decision(Some(proto::LossHoldDecision { decision: broken })).is_err());
        }
        assert!(decision(None).is_err());
    }
}
