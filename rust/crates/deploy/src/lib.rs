//! Deployment assembly between `rtdb-host` and the process roots (Pass O §2, §3.3).
//!
//! Only the roots depend on this crate.
//! It renders the IAM policy of the cell's registers bucket from the register-family grant classes.

pub mod iam;
