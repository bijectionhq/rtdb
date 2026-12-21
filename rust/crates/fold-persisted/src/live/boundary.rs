//! A segment boundary freezes the latest completed transaction strictly above
//! the absorbed cut. The journal stores its version. Replay keeps its local key.

#![allow(unexpected_cfgs)]

use rtdb_value::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum BoundaryError {
    BeforeLog,
    WrongVersion,
}

/// The published version comes from the same key that replay will restore.
pub struct Boundary(Option<TransactionKey>);

#[cfg(verus_keep_ghost)]
verus! {
    impl Boundary {
        pub closed spec fn frozen(&self) -> Option<TransactionKey> { self.0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match latest {
        None => out matches Ok(cut) && cut.frozen() == None,
        Some(key) =>
            if flushed matches Some(p) && p.tx_id.0 >= key.tx_id.0 {
                out matches Ok(cut) && cut.frozen() == None
            } else if key.tx_id.0 < 0 {
                out == Err(BoundaryError::BeforeLog)
            } else {
                out matches Ok(cut) && cut.frozen() == Some(key)
            },
    },
))]
pub(super) fn select(flushed: Option<TransactionKey>, latest: Option<TransactionKey>) -> Result<Boundary, BoundaryError> {
    let Some(key) = latest else { return Ok(Boundary(None)) };
    if matches!(flushed, Some(p) if p.tx_id.0 >= key.tx_id.0) {
        return Ok(Boundary(None));
    }
    if key.tx_id.0 < 0 {
        return Err(BoundaryError::BeforeLog);
    }
    Ok(Boundary(Some(key)))
}

impl Boundary {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() { None => None, Some(key) => Some(key.tx_id.0 as u64) },
    ))]
    pub fn through_tx(&self) -> Option<u64> {
        match self.0 {
            None => None,
            Some(key) => Some(key.tx_id.0 as u64),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.frozen() {
            None => if recorded == None { Ok(None) } else { Err(BoundaryError::WrongVersion) },
            Some(key) => if recorded == Some(key.tx_id.0 as u64) { Ok(Some(key)) } else { Err(BoundaryError::WrongVersion) },
        },
    ))]
    pub fn replay(self, recorded: Option<u64>) -> Result<Option<TransactionKey>, BoundaryError> {
        if self.through_tx() != recorded {
            return Err(BoundaryError::WrongVersion);
        }
        Ok(self.0)
    }
}
