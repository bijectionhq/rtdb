//! How an attachment refuses once it left its node.

use rtdb_value::error::{Anomaly, Code, Kind, RouteRefusal};

pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held", Kind::Route(RouteRefusal::NotHere { redirect: None }));

/// The attachment left this node, as at a planned move. The database itself may be served elsewhere.
pub fn not_held(name: &str) -> Anomaly {
    Anomaly::from_code(DATABASE_NOT_HELD, format!("This node no longer holds {name}")).with_context("db-name", name.into())
}
