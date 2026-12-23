//! The arm of a submission that a decision selects.

#![allow(unexpected_cfgs)]

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize))]
pub enum Branch {
    Primary,
    Alternative,
}
