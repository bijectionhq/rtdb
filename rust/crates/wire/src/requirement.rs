//! What a client requires of the process that answers its call, carried as names in request metadata.
//!
//! A required name is a feature of the release: a contract with a meaning, never a build. A process that does not have it
//! refuses the call before it does the work.

/// The method that admits a page at an exact cut.
pub const QUERY_PATH: &str = "/rtdb.v1.Rtdb/Query";

/// The metadata that lists the required names, separated by commas and possibly repeated.
pub const REQUIRE_HEADER: &str = "x-rtdb-require";
