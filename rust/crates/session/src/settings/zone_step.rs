//! In which time zone the expressions of a control statement are evaluated.
//!
//! `verification/verus/zone_way_out` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The zone in which an expression is evaluated.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ground { Session, Utc, Refused }

/// A session that moved here from another node can have a zone that this node doesn't know. What it asks is then refused, since
/// its dates would be computed in another zone. The statement that sets a zone goes through: it is the way out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    known ==> out is Session,
    !known && sets_zone ==> out is Utc,
    !known && !sets_zone ==> out is Refused,
))]
pub(crate) fn ground(known: bool, sets_zone: bool) -> Ground {
    if known {
        Ground::Session
    } else if sets_zone {
        Ground::Utc
    } else {
        Ground::Refused
    }
}

#[cfg(test)]
#[test]
fn a_session_whose_zone_is_unknown_can_still_set_one() {
    assert_eq!((ground(false, true), ground(false, false)), (Ground::Utc, Ground::Refused));
    assert_eq!((ground(true, true), ground(true, false)), (Ground::Session, Ground::Session));
}
