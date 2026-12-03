//! Writer tenure over a fenced log: the session state machine, the
//! activation classification, and the log port (SPEC §2 P1, §5.1).

#![forbid(unsafe_code)]

pub mod activation;
pub mod policy;
pub mod port;
pub mod session;

mod activation_rules;
mod policy_rules;
mod session_rules;

pub use policy::{Classification, plan};
pub use port::{FencedLog, HeadView, TerminalLog};
