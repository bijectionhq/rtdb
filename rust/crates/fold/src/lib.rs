//! Decision functions for folding the database log.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

#[allow(unexpected_cfgs)]
pub mod ack;
#[allow(unexpected_cfgs)]
mod admission_bounds;
#[allow(unexpected_cfgs)]
pub mod changes;
#[allow(unexpected_cfgs)]
pub mod codec;
#[allow(unexpected_cfgs)]
pub mod cover;
pub mod cursor;
#[allow(unexpected_cfgs)]
mod cursor_decision;
pub mod digest;
pub mod history;
pub mod install;
#[allow(unexpected_cfgs)]
pub mod intake;
#[allow(unexpected_cfgs)]
pub mod kafka;
#[allow(unexpected_cfgs)]
pub mod ready;
#[allow(unexpected_cfgs)]
pub mod select;
pub mod token;

#[cfg(test)]
mod differential;

pub use ack::may_acknowledge;
pub use changes::changes;
pub use cursor::{Cursor, Decision, decide};
pub use history::{Delivery, Folded, Kind, Machine, StepError, Stepped, kind, step};
pub use install::{VerifiedCut, capture, install, verify_cut, verify_image};
pub use ready::{Readiness, readiness};

mod fixed_range;
mod owned_changes;
mod owned_schema;
mod owned_world;

pub use fixed_range::{FixedRangeEvidence, FixedRangeKey, FixedRangeRule, FIXED_RANGE_COMPONENT_BYTES, FIXED_RANGE_MAX_GROUPS, FIXED_RANGE_MAX_IDS};
pub use owned_changes::{OwnedChange, OwnedChangeGroup, OwnedChangeKind, OwnedEntityRegion, OwnedRangeEvidence, OWNED_CHANGE_GROUP_BYTES, OWNED_CHANGE_PAGE_BYTES, OWNED_CHANGE_PAGE_GROUPS, change_feed_uncovered, expired_lifetime_interval};
pub use owned_schema::{HOSTED_INSTANT_MICROS, OwnedLifetimeFloor, OwnedRetirement, OwnedSchema};
pub use owned_world::{OwnedWorld, OwnedWorldAncestor, OwnedWorldAssertion, OwnedWorldForkLink, WorldClockLimit, WorldClockMode, WorldSchemas, WorldShadow};
pub use owned_schema::OwnedRelationFold;
