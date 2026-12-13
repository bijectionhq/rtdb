use std::collections::BTreeMap;

use rtdb_cell::admin::{Reply, Request};

pub type OperatorFlags = BTreeMap<String, Option<String>>;

/// One installed peer admin command and its CLI projection.
pub struct OperatorCommand {
    pub name: &'static str,
    pub flags: &'static [&'static str],
    pub usage: &'static str,
    pub decode: fn(&OperatorFlags) -> Result<Request, String>,
    pub render: fn(Reply) -> rtdb_value::error::Result<serde_json::Value>,
}
