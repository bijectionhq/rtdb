use rtdb_cell::admin::{PrefixRange, Request};
use rtdb_cell::control::{AdminExtension, ControlPlane};
use rtdb_value::error::Result as DbResult;

use super::super::{OperatorCommand, OperatorFlags};

pub(super) const COMMANDS: &[OperatorCommand] = &[
    OperatorCommand {
        name: "split",
        flags: &["control", "name", "giver", "receiver", "ranges", "node", "shards"],
        usage: "       rtdb split OPERATOR --control ADDR --name NAME --receiver N --ranges START:END[,...] [--giver N] [--node NODE-ID] [--shards N]",
        decode: split,
    },
    OperatorCommand {
        name: "merge",
        flags: &["control", "name", "shard"],
        usage: "       rtdb merge OPERATOR --control ADDR --name NAME --shard N",
        decode: merge,
    },
];

fn optional<'a>(flags: &'a OperatorFlags, name: &str) -> Option<&'a str> {
    flags.get(name).and_then(|value| value.as_deref())
}

fn required<'a>(flags: &'a OperatorFlags, name: &str) -> Result<&'a str, String> {
    optional(flags, name).ok_or_else(|| format!("--{name} is required"))
}

fn number(flags: &OperatorFlags, name: &str) -> Result<u32, String> {
    required(flags, name)?.parse().map_err(|_| format!("--{name} must be a number"))
}

fn ranges(text: &str) -> Result<Vec<PrefixRange>, String> {
    fn prefix(text: &str) -> Result<u32, String> {
        let parsed = match text.strip_prefix("0x") {
            Some(hex) => u32::from_str_radix(hex, 16),
            None => text.parse(),
        };
        parsed.map_err(|_| format!("--ranges names a prefix that is not a four-byte number: {text}"))
    }

    text.split(',').map(|range| {
        let (start, end) = range.split_once(':').ok_or_else(|| format!("--ranges takes START:END, not {range}"))?;
        Ok(PrefixRange { start: prefix(start)?, end: if end.is_empty() { None } else { Some(prefix(end)?) } })
    }).collect()
}

fn split(flags: &OperatorFlags) -> Result<Request, String> {
    Ok(Request::Split {
        name: required(flags, "name")?.to_owned(),
        giver: optional(flags, "giver").map_or(Ok(0), |_| number(flags, "giver"))?,
        receiver: number(flags, "receiver")?,
        ranges: ranges(required(flags, "ranges")?)?,
        node: optional(flags, "node").map(str::to_owned),
        shards: optional(flags, "shards").map(|_| number(flags, "shards")).transpose()?,
    })
}

fn merge(flags: &OperatorFlags) -> Result<Request, String> {
    Ok(Request::Merge { name: required(flags, "name")?.to_owned(), shard: number(flags, "shard")? })
}

pub(super) struct Admin;

#[async_trait::async_trait]
impl AdminExtension for Admin {
    async fn execute(&self, control: &ControlPlane, request: Request) -> DbResult<rtdb_cell::admin::Reply> {
        control.handle_topology(request).await
    }
}
