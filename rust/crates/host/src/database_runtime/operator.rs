use std::collections::BTreeMap;

use rtdb_cell::admin::Request;

pub type OperatorFlags = BTreeMap<String, Option<String>>;

/// One installed peer admin command and its CLI projection.
pub struct OperatorCommand {
    pub name: &'static str,
    pub flags: &'static [&'static str],
    pub usage: &'static str,
    pub decode: fn(&OperatorFlags) -> Result<Request, String>,
}
