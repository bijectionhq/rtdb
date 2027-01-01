//! Table boundaries and partner write conditions shared by the concrete and Terraform policies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Table {
    Serving,
    Replica,
}

pub(super) struct TableScope<'a> {
    pub(super) arn: &'a str,
    pub(super) roles: &'a str,
}

/// Only the replica exempts partners from the table's blanket read and write denials.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    table is Serving ==> out.arn@ == serving@ && out.roles@ == local@,
    table is Replica ==> out.arn@ == replica@ && out.roles@ == all@,
))]
pub(super) fn table_scope<'a>(
    table: Table, serving: &'a str, replica: &'a str, local: &'a str, all: &'a str,
) -> TableScope<'a> {
    match table {
        Table::Serving => TableScope { arn: serving, roles: local },
        Table::Replica => TableScope { arn: replica, roles: all },
    }
}

pub(super) enum Partner {
    Control,
    Node,
}

pub(super) struct WriteScope<'a> {
    pub(super) roles: &'a str,
    pub(super) key: &'a str,
    pub(super) allow: &'static str,
    pub(super) deny: &'static str,
}

/// The identity and the replica grant the same leading key. The replica denies its complement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    partner is Control ==> out.roles@ == controls@ && out.key@ == cell@
        && out.allow@ == "ForAllValues:StringEquals"@ && out.deny@ == "ForAnyValue:StringNotEquals"@,
    partner is Node ==> out.roles@ == nodes@ && out.key@ == exposures@
        && out.allow@ == "ForAllValues:StringLike"@ && out.deny@ == "ForAnyValue:StringNotLike"@,
))]
pub(super) fn partner_write<'a>(
    partner: Partner, controls: &'a str, nodes: &'a str, cell: &'a str, exposures: &'a str,
) -> WriteScope<'a> {
    match partner {
        Partner::Control => WriteScope {
            roles: controls, key: cell,
            allow: "ForAllValues:StringEquals", deny: "ForAnyValue:StringNotEquals",
        },
        Partner::Node => WriteScope {
            roles: nodes, key: exposures,
            allow: "ForAllValues:StringLike", deny: "ForAnyValue:StringNotLike",
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match tables { Some(pair) => pair, None => (serving, replica) },
))]
pub(super) fn table_bindings<T>(tables: Option<(T, T)>, serving: T, replica: T) -> (T, T) {
    match tables { Some(pair) => pair, None => (serving, replica) }
}
