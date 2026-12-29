//! Certificate names for fixtures that run a keeper outside the cell CA.

use logkeeper_contract::{ClusterId, NodeId, Role, Zone};
use logkeeper_pki::San;
use rtdb_identity_records::subject::invalid;
use rtdb_value::error::Result;
use uuid::Uuid;

fn zone(name: &str) -> Result<Zone> {
    Zone::new(name).ok_or_else(|| invalid("Invalid keeper zone"))
}

pub fn zone_uri(name: &str) -> Result<String> {
    Ok(San::Zone(zone(name)?).to_string())
}

pub fn keeper_uris(id: Uuid, cell: &str, location: &str) -> Result<Vec<String>> {
    if id.is_nil() { return Err(invalid("A keeper needs a nonzero UUID")); }
    let cluster = ClusterId::new(cell).ok_or_else(|| invalid("Invalid keeper cluster"))?;
    let names = San::of(NodeId(id.as_u128()), &cluster, &Role::Keeper(zone(location)?));
    Ok(names.iter().map(ToString::to_string).collect())
}
