#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

use crate::system_time::{TimeRefusal, TimeReq, assign};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The inputs the sequencer used to assign a decision time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct GrantedTime {
    pub predecessor: Option<Timestamp>,
    pub request: TimeReq,
    pub lead: Option<u64>,
}

impl GrantedTime {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == match crate::system_time::spec_assign(self.lead, match self.predecessor {
                Some(t) => Some(t.0),
                None => None,
            }, self.request) {
                Ok(t) => Ok(Timestamp(t)),
                Err(fault) => Err(fault),
            },
    ))]
    pub fn assigned(self) -> Result<Timestamp, TimeRefusal> {
        let previous = match self.predecessor {
            Some(t) => Some(t.0),
            None => None,
        };
        Ok(Timestamp(assign(self.lead, previous, self.request)?))
    }
}
