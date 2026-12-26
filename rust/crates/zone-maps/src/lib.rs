//! Plan block reads using column extrema and the common and union masks of row labels.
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

pub mod zonemap;

pub use zonemap::{
    prune_blocks, BlockZoneMap, ColStats, Column, PrunePlan, ZonePredicate, ZoneValue,
};
