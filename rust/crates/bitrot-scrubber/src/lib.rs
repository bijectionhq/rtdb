//! Caller-paced verification and repair of immutable RTDB media.
#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unreachable,
        clippy::todo,
        clippy::unimplemented
    )
)]

pub mod scrubber;

pub use scrubber::{
    BitrotScrubber, LossReason, RepairSource, ScrubError, ScrubEvent, ScrubMedia, ScrubTickReport,
    SegmentId, SignedScrubCertificate,
};
