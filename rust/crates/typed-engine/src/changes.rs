#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod envelope;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod past_restore;
pub use past_restore::{IntervalErase, IntervalErases, PastRestore};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coverage;
pub use coverage::{Coverage, Interval, Reach};
pub mod events;
pub mod whole;
pub mod assembly;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod feed_hold_step;
