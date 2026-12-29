//! A node's journal of served positions, loss settlements and revocation incidents.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod claims;
pub mod served;
