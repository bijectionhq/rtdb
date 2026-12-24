//! AND and OR over terms that can fail, and the conjuncts of an ON or a WHERE.
//!
//! A term that decides the connective decides it also beside one that fails, in whatever order they are written or run
//! (`spec/sql.allium`, the same rule). So a failure counts only where nothing decides. Of an ON or a WHERE every conjunct that
//! is not true decides, false or unknown: the caller gives an unknown one as false. The Verus area is `tuple_condition`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Connective<E> {
    /// The truth of a term that decides: false for AND, true for OR.
    decisive: bool,
    decided: bool,
    unknown: bool,
    /// Why the first term that failed did.
    failure: Option<E>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the terms seen so far say, whatever their order was.
pub struct Said {
    pub decisive: bool,
    pub decided: bool,
    pub unknown: bool,
    pub failed: bool,
}

impl<E> Connective<E> {
    pub closed spec fn said(self) -> Said {
        Said { decisive: self.decisive, decided: self.decided, unknown: self.unknown, failed: self.failure is Some }
    }
}

pub open spec fn nothing_said(decisive: bool) -> Said { Said { decisive, decided: false, unknown: false, failed: false } }

pub open spec fn and_then<E>(said: Said, term: Result<Option<bool>, E>) -> Said {
    Said {
        decisive: said.decisive,
        decided: said.decided || term == Ok::<Option<bool>, E>(Some(said.decisive)),
        unknown: said.unknown || term == Ok::<Option<bool>, E>(None),
        failed: said.failed || term is Err,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Connective<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.said() == nothing_said(false)))]
    pub(crate) fn and() -> Self { Self { decisive: false, decided: false, unknown: false, failure: None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.said() == nothing_said(true)))]
    pub(crate) fn or() -> Self { Self { decisive: true, decided: false, unknown: false, failure: None } }

    /// Takes one term. Whether the connective is decided, so that no other term has to be asked.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures final(self).said() == and_then(old(self).said(), term), out == final(self).said().decided,
    ))]
    pub(crate) fn take(&mut self, term: Result<Option<bool>, E>) -> bool {
        match term {
            Ok(Some(held)) => if held == self.decisive { self.decided = true; },
            Ok(None) => self.unknown = true,
            Err(why) => if self.failure.is_none() { self.failure = Some(why); },
        }
        self.decided
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.said().decided ==> out == Ok::<Option<bool>, E>(Some(self.said().decisive)),
            !self.said().decided ==> out is Err == self.said().failed,
            !self.said().decided && !self.said().failed
                ==> out == Ok::<Option<bool>, E>(if self.said().unknown { None } else { Some(!self.said().decisive) }),
    ))]
    pub(crate) fn finish(self) -> Result<Option<bool>, E> {
        if self.decided { return Ok(Some(self.decisive)); }
        match self.failure {
            Some(why) => Err(why),
            None => if self.unknown { Ok(None) } else { Ok(Some(!self.decisive)) },
        }
    }
}
