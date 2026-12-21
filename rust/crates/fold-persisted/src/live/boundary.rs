//! A segment boundary freezes the latest completed transaction strictly above
//! the absorbed cut. The journal stores its version. Replay keeps its local key.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum BoundaryError {
    BeforeLog,
    WrongVersion,
}

/// Only the live index can pair a key with the position it will publish.
pub struct Boundary<K>(Option<(u64, K)>);

#[cfg(verus_keep_ghost)]
verus! {
    impl<K> Boundary<K> {
        pub closed spec fn frozen(&self) -> Option<(u64, K)> { self.0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match latest {
        None => out matches Ok(cut) && cut.frozen() == None,
        Some((position, key)) =>
            if flushed matches Some(p) && p >= position {
                out matches Ok(cut) && cut.frozen() == None
            } else if position < 0 {
                out == Err(BoundaryError::BeforeLog)
            } else {
                out matches Ok(cut) && cut.frozen() == Some((position as u64, key))
            },
    },
))]
pub(super) fn select<K>(flushed: Option<i64>, latest: Option<(i64, K)>) -> Result<Boundary<K>, BoundaryError> {
    let Some((position, key)) = latest else { return Ok(Boundary(None)) };
    if matches!(flushed, Some(p) if p >= position) {
        return Ok(Boundary(None));
    }
    if position < 0 {
        return Err(BoundaryError::BeforeLog);
    }
    Ok(Boundary(Some((position as u64, key))))
}

impl<K> Boundary<K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() { None => None, Some((v, _)) => Some(v) },
    ))]
    pub fn through_tx(&self) -> Option<u64> {
        match &self.0 {
            None => None,
            Some((v, _)) => Some(*v),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() {
            None => if recorded == None { Ok(None) } else { Err(BoundaryError::WrongVersion) },
            Some((v, key)) => if recorded == Some(v) { Ok(Some(key)) } else { Err(BoundaryError::WrongVersion) },
        },
    ))]
    pub fn replay(self, recorded: Option<u64>) -> Result<Option<K>, BoundaryError> {
        if self.through_tx() != recorded {
            return Err(BoundaryError::WrongVersion);
        }
        Ok(match self.0 {
            None => None,
            Some((_, key)) => Some(key),
        })
    }
}
