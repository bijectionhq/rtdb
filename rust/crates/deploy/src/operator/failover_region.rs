//! Orders about a lost cell and the reports returned by replacement Control.

use rtdb_effects::Effects;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::ordered_hex::hex_bytes};
use rtdb_wire::admin::v1::{self as proto, failed_over_database, failover_region_reply::Outcome, failover_region_request};
use serde_json::{Value, json};

use super::OperatorDialer;

pub struct Replacement {
    pub lost_database_id: [u8; 16],
    pub replacement_database_id: [u8; 16],
}

pub enum Order {
    ReadCut,
    TakeOver { operation_id: [u8; 16], manifest_digest: [u8; 32], databases: Vec<Replacement> },
    Destroyed { operation_id: [u8; 16], replacement_database_id: [u8; 16], statement: String },
}

/// Sends one order and admits only the corresponding reply from Control.
pub async fn execute(dialer: &OperatorDialer, control: &str, lost_cell: &str, order: Order, effects: &Effects) -> Result<Value> {
    let request = proto::FailoverRegionRequest { lost_cell: lost_cell.to_owned(), order: Some(order.wire(effects)?) };
    let reply = dialer.failover_region(control, request).await?;
    order.report(reply.outcome)
}

impl Order {
    fn wire(&self, effects: &Effects) -> Result<failover_region_request::Order> {
        use failover_region_request::Order as Wire;
        Ok(match self {
            Self::ReadCut => {
                let mut challenge = vec![0; 16];
                effects.entropy().fill_bytes(&mut challenge)
                    .map_err(|_| Anomaly::from_code(crate::errors::OPERATOR, "No entropy for cut challenge"))?;
                Wire::ReadCut(proto::ReadCertifiedCut { challenge })
            }
            Self::TakeOver { operation_id, manifest_digest, databases } => Wire::TakeOver(proto::TakeOverDatabases {
                operation_id: operation_id.to_vec(),
                manifest_digest: manifest_digest.to_vec(),
                databases: databases.iter().map(|pair| proto::TakeOver {
                    lost_database_id: pair.lost_database_id.to_vec(),
                    replacement_database_id: pair.replacement_database_id.to_vec(),
                }).collect(),
            }),
            Self::Destroyed { operation_id, replacement_database_id, statement } => Wire::Destroyed(proto::RecordDestroyed {
                operation_id: operation_id.to_vec(), replacement_database_id: replacement_database_id.to_vec(), statement: statement.clone(),
            }),
        })
    }

    fn report(&self, outcome: Option<Outcome>) -> Result<Value> {
        Ok(match (self, outcome) {
            (Self::ReadCut, Some(Outcome::CertifiedCut(cut))) => certified_cut(&cut),
            (Self::TakeOver { .. }, Some(Outcome::Certificate(certificate))) => taken_over(&certificate),
            (Self::Destroyed { .. }, Some(Outcome::Destroyed(destroyed))) => json!({
                "lost_cell": destroyed.lost_cell, "loss": hex_bytes(&destroyed.operation_id), "recorded_by": destroyed.replacement_cell,
                "statement": destroyed.statement, "recorded_micros": destroyed.recorded_micros,
            }),
            _ => return Err(Anomaly::from_code(crate::errors::OPERATOR, "Control did not answer the order. Repeat the command")),
        })
    }
}

fn certified_cut(cut: &proto::CertifiedCut) -> Value {
    json!({
        "lost_cell": cut.lost_cell, "source_region": cut.source_region, "partner_region": cut.partner_region,
        "manifest": hex_bytes(&cut.manifest_digest), "witnessed_micros": cut.witnessed_micros,
        "databases": cut.databases.iter().map(|database| json!({
            "database": hex_bytes(&database.database_id), "covered_version": database.covered_version,
            "covered_micros": database.covered_micros, "image_ends_micros": database.image_ends_micros,
        })).collect::<Vec<_>>(),
        "lost": cut.lost_database_ids.iter().map(|id| hex_bytes(id)).collect::<Vec<_>>(),
    })
}

fn taken_over(certificate: &proto::FailoverCertificate) -> Value {
    json!({
        "lost_cell": certificate.lost_cell, "loss": hex_bytes(&certificate.operation_id), "replacement_cell": certificate.replacement_cell,
        "manifest": hex_bytes(&certificate.manifest_digest), "writer_generation": certificate.writer_generation,
        "images_readable_until_micros": certificate.images_readable_until_micros,
        "databases": certificate.databases.iter().map(|database| json!({
            "lost": hex_bytes(&database.lost_database_id), "replacement": hex_bytes(&database.replacement_database_id),
            "outcome": match &database.outcome {
                Some(failed_over_database::Outcome::Serves(serves)) => json!({ "serves": { "covered_version": serves.covered_version } }),
                Some(failed_over_database::Outcome::IdSpent(_)) => json!("id_spent"),
                None => Value::Null,
            },
        })).collect::<Vec<_>>(),
        "control_spki": hex_bytes(&certificate.control_spki), "signature": hex_bytes(&certificate.signature),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_matching_reply_answers_an_order() {
        let order = Order::Destroyed { operation_id: [1; 16], replacement_database_id: [2; 16], statement: "later".into() };
        assert_eq!(order.report(None).unwrap_err().code, crate::errors::OPERATOR);
        assert!(order.report(Some(Outcome::CertifiedCut(Default::default()))).is_err());
        let reply = proto::DestroyedRegion {
            lost_cell: "one".into(), replacement_cell: "two".into(), operation_id: vec![1; 16],
            statement: "first".into(), recorded_micros: 17, ..Default::default()
        };
        assert_eq!(order.report(Some(Outcome::Destroyed(reply))).unwrap(), json!({
            "lost_cell": "one", "loss": "01".repeat(16), "recorded_by": "two", "statement": "first", "recorded_micros": 17,
        }));
    }

    #[test]
    fn the_cut_challenge_and_takeover_identifiers_go_on_the_wire() {
        use failover_region_request::Order as Wire;
        let effects = rtdb_effects::system::effects();
        let Wire::ReadCut(read) = Order::ReadCut.wire(&effects).unwrap() else { panic!("expected cut") };
        assert_eq!(read.challenge.len(), 16);
        let order = Order::TakeOver {
            operation_id: [1; 16], manifest_digest: [2; 32],
            databases: vec![Replacement { lost_database_id: [3; 16], replacement_database_id: [4; 16] }],
        };
        let Wire::TakeOver(request) = order.wire(&effects).unwrap() else { panic!("expected takeover") };
        assert_eq!(request.operation_id, vec![1; 16]);
        assert_eq!(request.manifest_digest, vec![2; 32]);
        assert_eq!(request.databases, vec![proto::TakeOver { lost_database_id: vec![3; 16], replacement_database_id: vec![4; 16] }]);
    }
}
