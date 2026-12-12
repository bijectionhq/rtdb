//! Passive interpretation of owner evidence and record shares.

// The source paths are bound by the primary-row-page and share-kind shells.
#[path = "reads/key_frontier.rs"]
pub(crate) mod key_frontier;
#[path = "../share_roles.rs"]
pub(crate) mod share_roles;
