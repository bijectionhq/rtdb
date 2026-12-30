//! The refusal shared by peer dispatch and requests to arm dues.

use rtdb_value::error::Anomaly;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb.cell/peer-identity"@,
    out.code.kind == rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::AuthenticationFailed),
    out.code.detail is None,
))]
pub fn unauthenticated() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.cell/peer-identity",
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::AuthenticationFailed),
        ),
        "The peer presented no certificate of this cell",
    )
}
