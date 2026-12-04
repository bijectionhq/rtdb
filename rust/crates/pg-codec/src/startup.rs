//! The startup parameters only the node grants: a client's own are dropped before its startup reaches pgwire.

pub const REQUIRED_INSTALLATION_PARAMETER: &str = "rtdb.require_installation";
pub const VERIFIED_INSTALLATION_PARAMETER: &str = "rtdb.verified_installation";

/// The startup parameter a capability travels in.
pub const CAPABILITY_PARAMETER: &str = "rtdb.capability";
