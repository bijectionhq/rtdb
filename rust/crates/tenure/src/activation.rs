use crate::activation_rules::{at_inspected_head, can_publish};
use crate::port::{ClaimRefusal, Epoch, Pos};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeStep<S> {
    Done,
    Append { epoch: Epoch, at: Pos, next: S },
    Reread,
    Terminal,
    PositionExhausted,
}

pub fn change_step<S>(
    inspected: (Pos, &S),
    epoch: Epoch,
    sealed: Result<Pos, ClaimRefusal>,
    change: impl FnOnce(&S) -> Option<S>,
) -> ChangeStep<S> {
    let (inspected_at, state) = inspected;
    match sealed {
        Err(ClaimRefusal::Ended) => ChangeStep::Terminal,
        Ok(cover) if at_inspected_head(inspected_at.0, cover.0) => match change(state) {
            None => ChangeStep::Done,
            Some(next) => match cover.0.checked_add(1).map(Pos) {
                Some(at) => ChangeStep::Append { epoch, at, next },
                None => ChangeStep::PositionExhausted,
            },
        },
        _ => ChangeStep::Reread,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Predecessor {
    Open,
    Ended { at: Pos },
    DeclaredLoss { survivor: Pos, drained: bool },
}

pub fn may_publish(predecessor: Predecessor, successor_base: Pos) -> bool {
    match predecessor {
        Predecessor::Open => false,
        Predecessor::Ended { at } => can_publish(true, at.0, successor_base.0),
        Predecessor::DeclaredLoss { survivor, drained } => {
            can_publish(drained, survivor.0, successor_base.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activation_changes_only_the_state_at_the_sealed_head() {
        assert_eq!(
            change_step((Pos(4), &8), Epoch(3), Ok(Pos(5)), |_| panic!(
                "transition on a stale state"
            )),
            ChangeStep::Reread
        );
        assert_eq!(
            change_step((Pos(4), &8), Epoch(3), Ok(Pos(4)), |n| Some(n + 1)),
            ChangeStep::Append {
                epoch: Epoch(3),
                at: Pos(5),
                next: 9
            }
        );
        assert_eq!(
            change_step((Pos(4), &8), Epoch(3), Ok(Pos(4)), |_| None),
            ChangeStep::Done
        );
        assert_eq!(
            change_step((Pos(u64::MAX), &8), Epoch(3), Ok(Pos(u64::MAX)), |n| Some(
                n + 1
            )),
            ChangeStep::PositionExhausted
        );
    }

    #[test]
    fn publication_requires_a_terminal_or_drained_exact_prefix() {
        assert!(!may_publish(Predecessor::Open, Pos(4)));
        assert!(!may_publish(Predecessor::Ended { at: Pos(4) }, Pos(5)));
        assert!(may_publish(Predecessor::Ended { at: Pos(4) }, Pos(4)));
        assert!(!may_publish(
            Predecessor::DeclaredLoss {
                survivor: Pos(4),
                drained: false
            },
            Pos(4)
        ));
        assert!(may_publish(
            Predecessor::DeclaredLoss {
                survivor: Pos(4),
                drained: true
            },
            Pos(4)
        ));
    }
}
