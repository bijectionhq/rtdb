//! When a successor incarnation may be published under a name (SPEC §5.9,
//! T7): only after its predecessor's log ended at the successor's base, or
//! after an owner-declared loss whose survivor was drained at that base.

use crate::activation_rules::can_publish;
use crate::port::Pos;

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
