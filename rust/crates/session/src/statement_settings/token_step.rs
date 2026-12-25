//! What a statement's SNAPSHOT_TOKEN does to the cut it reads.
//!
//! A token names one cut. A statement that asks for a token gets that cut or is refused: it never reads other rows.
//! `verification/verus/token_of_statement` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the statement says of a snapshot token.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Asks {
    Nothing,
    /// `SNAPSHOT_TOKEN = NULL`.
    NoToken,
    Token,
}

/// The token that stands for the statement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Stands {
    /// The one that the read was admitted with, if any.
    Admitted,
    /// The one that the statement asks for, or none if it asks for none.
    Asked,
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asks {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Nothing == (named is None),
        out is NoToken == (named == Some(false)),
    ))]
    pub(crate) fn of(named: Option<bool>) -> Self {
        match named {
            None => Self::Nothing,
            Some(false) => Self::NoToken,
            Some(true) => Self::Token,
        }
    }
}

/// Before a read is admitted. The reads of a read-write transaction all answer from its own capture (`captured`), which holds its
/// writes, so nothing takes that capture's place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    asks is Nothing ==> out is Admitted,
    !(asks is Nothing) && captured ==> out is Refused,
    !(asks is Nothing) && !captured ==> out is Asked,
))]
pub(crate) fn at_admission(asks: Asks, captured: bool) -> Stands {
    match asks {
        Asks::Nothing => Stands::Admitted,
        Asks::NoToken | Asks::Token => if captured { Stands::Refused } else { Stands::Asked },
    }
}

/// After a read was admitted, when its cut is fixed. `held` says that the read holds the very token that the statement names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    asks is Nothing ==> out is Admitted,
    asks is NoToken ==> out is Asked,
    asks is Token && held ==> out is Admitted,
    asks is Token && !held ==> out is Refused,
))]
pub(crate) fn once_admitted(asks: Asks, held: bool) -> Stands {
    match asks {
        Asks::Nothing => Stands::Admitted,
        Asks::NoToken => Stands::Asked,
        Asks::Token => if held { Stands::Admitted } else { Stands::Refused },
    }
}

#[cfg(test)]
#[test]
fn a_named_token_is_the_one_that_is_read_or_the_statement_is_refused() {
    let token = Asks::of(Some(true));
    assert_eq!((at_admission(token, false), at_admission(token, true)), (Stands::Asked, Stands::Refused));
    assert_eq!((once_admitted(token, true), once_admitted(token, false)), (Stands::Admitted, Stands::Refused));
    assert_eq!((once_admitted(Asks::of(Some(false)), true), at_admission(Asks::of(None), true)), (Stands::Asked, Stands::Admitted));
}
