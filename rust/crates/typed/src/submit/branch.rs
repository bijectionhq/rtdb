//! The arm of a submission that a decision selects.

#![allow(unexpected_cfgs)]

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize))]
// lean-link: kept_arm
pub enum Branch {
    Primary,
    Alternative,
}
