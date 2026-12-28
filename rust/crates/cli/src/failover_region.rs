//! `rtdb failover-region`: every order about a lost cell, given to the Control of the cell that replaces it.

use rtdb_adapter_api::admin_v1::{
    self as proto, FailoverRegionRequest, TakeOver, failed_over_database, failover_region_reply::Outcome, failover_region_request::Order,
};
use rtdb_value::{error::{Anomaly, Result}, ordered_hex::parse_hex_bytes};
use serde_json::{Value, json};

use crate::{arguments::{Arguments, usage}, operator_dialer, parse_db_id};

/// The actions of `rtdb failover-region`.
pub(crate) const ACTIONS: &[&str] = &["cut", "take-over", "destroyed"];

/// Prints the certified cut, the certificate, which is signed only when each named database has its end, or the statement of
/// destruction that stands, which can be an earlier one.
pub(crate) async fn failover_region(action: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let mut order = order(action, arguments)?;
    if let Order::ReadCut(read) = &mut order {
        effects.entropy().fill_bytes(&mut read.challenge).map_err(|_| Anomaly::from_code(crate::errors::OPERATOR, "No entropy for cut challenge"))?;
    }
    let request = FailoverRegionRequest { lost_cell: arguments.required("lost-cell")?.to_owned(), order: Some(order) };
    let reply = operator_dialer(arguments, effects).await?.failover_region(arguments.required("control")?, request).await?;
    crate::print(&match (action, reply.outcome) {
        ("cut", Some(Outcome::CertifiedCut(cut))) => certified_cut(&cut),
        ("take-over", Some(Outcome::Certificate(certificate))) => taken_over(&certificate),
        ("destroyed", Some(Outcome::Destroyed(destroyed))) => json!({
            "lost_cell": destroyed.lost_cell, "loss": hex(&destroyed.operation_id), "recorded_by": destroyed.replacement_cell,
            "statement": destroyed.statement, "recorded_micros": destroyed.recorded_micros,
        }),
        _ => return Err(Anomaly::from_code(crate::errors::OPERATOR, "Control did not answer the order. Repeat the command")),
    })
}

fn order(action: &str, arguments: &Arguments) -> Result<Order> {
    Ok(match action {
        "cut" => Order::ReadCut(proto::ReadCertifiedCut { challenge: vec![0; 16] }),
        "take-over" => Order::TakeOver(proto::TakeOverDatabases {
            operation_id: id(arguments.required("loss")?, "loss")?,
            manifest_digest: parse_hex_bytes::<32>(arguments.required("manifest")?)
                .ok_or_else(|| usage("--manifest must be 64 hexadecimal digits".into()))?.to_vec(),
            databases: arguments.required("databases")?.split(',').map(|pair| {
                let (lost, replacement) = pair.split_once('=').ok_or_else(|| usage("--databases takes LOST=NEW pairs".into()))?;
                Ok(TakeOver { lost_database_id: id(lost, "databases")?, replacement_database_id: id(replacement, "databases")? })
            }).collect::<Result<_>>()?,
        }),
        "destroyed" => Order::Destroyed(proto::RecordDestroyed {
            operation_id: id(arguments.required("loss")?, "loss")?,
            replacement_database_id: id(arguments.required("db-id")?, "db-id")?,
            statement: arguments.required("statement")?.to_owned(),
        }),
        _ => return Err(usage(format!("Unknown failover-region action {action}"))),
    })
}

fn id(text: &str, flag: &str) -> Result<Vec<u8>> {
    Ok(parse_db_id(text).map_err(|_| usage(format!("--{flag} takes UUIDs")))?.0.to_vec())
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

fn certified_cut(cut: &proto::CertifiedCut) -> Value {
    json!({
        "lost_cell": cut.lost_cell, "source_region": cut.source_region, "partner_region": cut.partner_region,
        "manifest": hex(&cut.manifest_digest), "witnessed_micros": cut.witnessed_micros,
        "databases": cut.databases.iter().map(|database| json!({
            "database": hex(&database.database_id), "covered_version": database.covered_version,
            "covered_micros": database.covered_micros, "image_ends_micros": database.image_ends_micros,
        })).collect::<Vec<_>>(),
        "lost": cut.lost_database_ids.iter().map(|id| hex(id)).collect::<Vec<_>>(),
    })
}

fn taken_over(certificate: &proto::FailoverCertificate) -> Value {
    json!({
        "lost_cell": certificate.lost_cell, "loss": hex(&certificate.operation_id), "replacement_cell": certificate.replacement_cell,
        "manifest": hex(&certificate.manifest_digest), "writer_generation": certificate.writer_generation,
        "images_readable_until_micros": certificate.images_readable_until_micros,
        "databases": certificate.databases.iter().map(|database| json!({
            "lost": hex(&database.lost_database_id), "replacement": hex(&database.replacement_database_id),
            "outcome": match &database.outcome {
                Some(failed_over_database::Outcome::Serves(serves)) => json!({ "serves": { "covered_version": serves.covered_version } }),
                Some(failed_over_database::Outcome::IdSpent(_)) => json!("id_spent"),
                None => Value::Null,
            },
        })).collect::<Vec<_>>(),
        "control_spki": hex(&certificate.control_spki), "signature": hex(&certificate.signature),
    })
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
        assert!(matches!(read("cut", &["--lost-cell", "one"]), Ok(Order::ReadCut(_))));
        let manifest = "ab".repeat(32);
        let pair = format!("{LOSS}={REPLACEMENT}");
        let Ok(Order::TakeOver(taken)) = read("take-over", &["--loss", LOSS, "--manifest", &manifest, "--databases", &pair]) else { panic!("it takes over") };
        assert_eq!((taken.manifest_digest, taken.databases[0].replacement_database_id[15]), (vec![0xab; 32], 2));
        assert!(read("take-over", &["--loss", LOSS, "--manifest", "ab", "--databases", &pair]).is_err());
        assert!(read("take-over", &["--loss", LOSS, "--manifest", &manifest, "--databases", LOSS]).is_err());
        let Ok(Order::Destroyed(stated)) = read("destroyed", &["--loss", LOSS, "--db-id", REPLACEMENT, "--statement", "gone"]) else { panic!("it states") };
        assert_eq!((stated.operation_id[15], stated.replacement_database_id[15], stated.statement.as_str()), (1, 2, "gone"));
        assert!(read("destroyed", &["--loss", LOSS, "--db-id", REPLACEMENT]).is_err(), "it says how that is known");
    }
}
