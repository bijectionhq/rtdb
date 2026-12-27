#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many values a header has.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Values {
    None,
    One,
    More,
}

/// Which lane a call runs in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LaneNamed {
    /// It names none.
    Interactive,
    Named,
    Refused,
}

/// `known` says that the first value of the header is a lane. Two lanes, or one that nobody knows, are refused and never read
/// as the interactive one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Interactive <==> values is None,
    out is Named <==> values is One && known,
))]
pub(super) fn lane_named(values: Values, known: bool) -> LaneNamed {
    match values {
        Values::None => LaneNamed::Interactive,
        Values::One => if known { LaneNamed::Named } else { LaneNamed::Refused },
        Values::More => LaneNamed::Refused,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_lane_that_nobody_knows_is_refused() {
        assert_eq!(lane_named(Values::None, false), LaneNamed::Interactive);
        assert_eq!(lane_named(Values::One, true), LaneNamed::Named);
        assert_eq!(lane_named(Values::One, false), LaneNamed::Refused);
        assert_eq!(lane_named(Values::More, true), LaneNamed::Refused);
    }
}
