//! A row is forgotten only after positive confirmation of retirement.
use rtdb_effects::plan::{Next, Plan};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Act { Look, Spend, Settle, Retire, Forget }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Told { Unborn, Open, Closed, Settled, Waiting, Released, Forgotten, Blocked, Not }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stays { Blocked, Waiting, NotDone, Unsettled }

pub struct SettleNode {
    act: Act,
    given_up: bool,
}

type Turn = Next<Act, SettleNode, Result<(), Stays>>;

fn ask(act: Act, given_up: bool) -> Turn { Next::Ask(act, SettleNode { act, given_up }) }

pub fn begin(given_up: bool) -> Turn { ask(Act::Look, given_up) }

impl Plan<Act, Told, Result<(), Stays>> for SettleNode {
    fn step(self, answer: Told) -> Turn {
        let next = match (self.act, answer) {
            (Act::Look, Told::Unborn) => Act::Spend,
            (Act::Look | Act::Spend, Told::Open) => Act::Settle,
            (Act::Look | Act::Spend, Told::Closed) | (Act::Settle, Told::Settled) => Act::Retire,
            (Act::Settle, Told::Waiting) if self.given_up => Act::Retire,
            (Act::Settle, Told::Waiting) => return Next::Done(Err(Stays::Waiting)),
            (Act::Retire, Told::Released) => Act::Forget,
            (Act::Forget, Told::Forgotten) => return Next::Done(Ok(())),
            (_, Told::Blocked) => return Next::Done(Err(Stays::Blocked)),
            (_, Told::Not) => return Next::Done(Err(Stays::NotDone)),
            _ => return Next::Done(Err(Stays::Unsettled)),
        };
        ask(next, self.given_up)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn giving_up_a_claim_never_implies_successful_retirement() {
        for given_up in [false, true] {
            let Next::Ask(Act::Look, look) = begin(given_up) else { panic!() };
            let Next::Ask(Act::Settle, settle) = look.step(Told::Open) else { panic!() };
            let Next::Ask(Act::Retire, retire) = settle.step(Told::Settled) else { panic!() };
            assert!(matches!(retire.step(Told::Not), Next::Done(Err(Stays::NotDone))));
        }
    }
}
