//! A closing standing preserves the writer scope, suspension fence and retirement frontier.

#![allow(unexpected_cfgs)]

use super::{ScopeRef, SuspensionFence, WriterAdmission};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.retired() == retired_through,
    match out {
        WriterAdmission::Serving { .. } => closing == None,
        WriterAdmission::Suspended { scope, fence: Some(fence), .. } => closing == Some((scope, fence)),
        WriterAdmission::Suspended { fence: None, .. } => false,
    },
))]
pub(super) fn admission(retired_through: u64, closing: Option<(ScopeRef, SuspensionFence)>) -> WriterAdmission {
    match closing {
        Some((scope, fence)) => WriterAdmission::Suspended { scope, fence: Some(fence), retired_through },
        None => WriterAdmission::Serving { retired_through },
    }
}
