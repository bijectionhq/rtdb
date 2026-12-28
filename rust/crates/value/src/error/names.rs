//! The wire spelling of each refusal, including routes and overload dimensions.

use super::{error_w43_step, error_w46_step::{self, KindName}, kind::{Kind, Overload, RouteRefusal}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The code of the refusal that says the named database or database id no longer exists here: the caller
/// re-resolves the name (Logkeeper endgame SPEC §9.2 `Gone`).
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const GONE: &str = "rtdb/gone";

/// The code of the refusal that says the database left the addressed pool: the typed `Moved` payload names the pool
/// that holds it now and RTDB's route generation for that placement (round 28 G3). The caller re-pins and retries.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MOVED: &str = "rtdb/moved";

/// A valid read exceeded its row storage allowance.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const ROW_PAGE_UNBOUNDED: &str = "rtdb.read/row-page-unbounded";

/// The code a placed node refuses a command with when it no longer holds the command's database.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const NOT_HELD: &str = "rtdb.node/database-not-held";

#[cfg(verus_keep_ghost)]
verus! {
impl RouteRefusal {
    pub closed spec fn route_name(&self) -> Seq<char> {
        match self {
            Self::Gone => GONE@,
            Self::Moved { .. } => MOVED@,
            Self::NotHere { .. } => NOT_HELD@,
            Self::WriterClosing => "rtdb.session/writer-closing"@,
            Self::NoWriter => "rtdb/no-writer"@,
            Self::NotSeat => "rtdb/not-seat"@,
        }
    }
}

impl Overload {
    pub closed spec fn dimension_name(self) -> Seq<char> { error_w43_step::dimension_name(self)@ }
}

impl Kind {
    pub closed spec fn wire_spelling(&self) -> Seq<char> {
        match error_w46_step::wire_name(self) {
            KindName::Fixed(name) => name@,
            KindName::Overload(dimension) => dimension.dimension_name(),
            KindName::Route(route) => route.route_name(),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RouteRefusal {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.route_name()))]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Gone => GONE,
            Self::Moved { .. } => MOVED,
            Self::NotHere { .. } => NOT_HELD,
            Self::WriterClosing => "rtdb.session/writer-closing",
            Self::NoWriter => "rtdb/no-writer",
            Self::NotSeat => "rtdb/not-seat",
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Overload {
    /// The dimension's error code, `rtdb/overloaded-<dimension>`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.dimension_name()))]
    pub const fn code(self) -> &'static str {
        error_w43_step::overload_code(self)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// The kind's own code name, `rtdb.error/<family>-<leaf>`: the one code name that crosses a process boundary. A
    /// route's and an overload dimension's code is its own (`rtdb/gone`, `rtdb/overloaded-<dimension>`, ...).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire_spelling()))]
    pub fn name(&self) -> &'static str {
        match error_w46_step::kind_name(self) {
            KindName::Fixed(name) => name,
            KindName::Overload(dimension) => dimension.code(),
            KindName::Route(route) => route.code(),
        }
    }
}
