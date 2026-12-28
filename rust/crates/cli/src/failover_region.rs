//! `rtdb failover-region`: every order about a lost cell, given to the Control of the cell that replaces it.

use rtdb_deploy::operator::failover_region::{Order, Replacement, execute};
use {rtdb_value::error::Result, rtdb_storage_encoding::ordered_hex::parse_hex_bytes};

use crate::{arguments::{Arguments, usage}, operator_dialer, parse_db_id};

/// The actions of `rtdb failover-region`.
pub(crate) const ACTIONS: &[&str] = &["cut", "take-over", "destroyed"];

/// Prints the certified cut, the certificate, which is signed only when each named database has its end, or the statement of
/// destruction that stands, which can be an earlier one.
pub(crate) async fn failover_region(action: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let order = order(action, arguments)?;
    let lost_cell = arguments.required("lost-cell")?;
    let dialer = operator_dialer(arguments, effects).await?;
    crate::print(&execute(&dialer, arguments.required("control")?, lost_cell, order, effects).await?)
}

fn order(action: &str, arguments: &Arguments) -> Result<Order> {
    Ok(match action {
        "cut" => Order::ReadCut,
        "take-over" => Order::TakeOver {
            operation_id: id(arguments.required("loss")?, "loss")?,
            manifest_digest: parse_hex_bytes::<32>(arguments.required("manifest")?)
                .ok_or_else(|| usage("--manifest must be 64 hexadecimal digits".into()))?,
            databases: arguments.required("databases")?.split(',').map(|pair| {
                let (lost, replacement) = pair.split_once('=').ok_or_else(|| usage("--databases takes LOST=NEW pairs".into()))?;
                Ok(Replacement { lost_database_id: id(lost, "databases")?, replacement_database_id: id(replacement, "databases")? })
            }).collect::<Result<_>>()?,
        },
        "destroyed" => Order::Destroyed {
            operation_id: id(arguments.required("loss")?, "loss")?,
            replacement_database_id: id(arguments.required("db-id")?, "db-id")?,
            statement: arguments.required("statement")?.to_owned(),
        },
        _ => return Err(usage(format!("Unknown failover-region action {action}"))),
    })
}

fn id(text: &str, flag: &str) -> Result<[u8; 16]> {
    Ok(parse_db_id(text).map_err(|_| usage(format!("--{flag} takes UUIDs")))?.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOSS: &str = "00000000-0000-4000-8000-000000000001";
    const REPLACEMENT: &str = "00000000-0000-4000-8000-000000000002";

    fn read(action: &str, options: &[&str]) -> Result<Order> {
        order(action, &Arguments::parse(&format!("failover-region {action}"), &options.iter().map(|text| (*text).to_owned()).collect::<Vec<_>>())?)
    }

    #[test]
    fn each_action_gives_its_own_order() {
        assert!(matches!(read("cut", &["--lost-cell", "one"]), Ok(Order::ReadCut)));
        let manifest = "ab".repeat(32);
        let pair = format!("{LOSS}={REPLACEMENT}");
        let Ok(Order::TakeOver { manifest_digest, databases, .. }) = read("take-over", &["--loss", LOSS, "--manifest", &manifest, "--databases", &pair]) else { panic!("it takes over") };
        assert_eq!((manifest_digest, databases[0].replacement_database_id[15]), ([0xab; 32], 2));
        assert!(read("take-over", &["--loss", LOSS, "--manifest", "ab", "--databases", &pair]).is_err());
        assert!(read("take-over", &["--loss", LOSS, "--manifest", &manifest, "--databases", LOSS]).is_err());
        let Ok(Order::Destroyed { operation_id, replacement_database_id, statement }) = read("destroyed", &["--loss", LOSS, "--db-id", REPLACEMENT, "--statement", "gone"]) else { panic!("it states") };
        assert_eq!((operation_id[15], replacement_database_id[15], statement.as_str()), (1, 2, "gone"));
        assert!(read("destroyed", &["--loss", LOSS, "--db-id", REPLACEMENT]).is_err(), "it says how that is known");
    }
}
