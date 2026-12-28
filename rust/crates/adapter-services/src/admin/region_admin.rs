//! The passive gRPC service `rtdb.admin.v1.RegionAdmin` on Control's operator listener. Its one call carries every order about a
//! lost region: read what can be taken over, take it over, and record that the region is destroyed.
//!
//! The rest of `rtdb.admin.v1` is served to accounts on the listener of a pool. This call ends the writers of a whole cell, so
//! it needs the certificate of an operator and a permit like every call of [`super::operator`].

use rtdb_value::error::public;
use rtdb_adapter_api::{
    admin_v1::{self as proto, failover_region_reply::Outcome, failover_region_request::Order},
    evidence::{failover::{encode_certified_cut, encode_failover}, recovery_certificate::verify_latest_cell_cut},
    region_admin_paths as path, status::invalid_request_status,
};
use rtdb_cell::lifecycle::region_recovery::{DestroyedRegionRequest, FailoverRequest, TakeOver};
use rtdb_trust::operator::{OperatorEffect, OperatorOperation, OperatorTarget};
use rtdb_value::error::{Anomaly, MayStand};
use tonic::{Request, Response, Status, body::Body, server::NamedService};

use super::{cell_operator::{CellOperatorService, not_applied, order_step::names_cell, told}, operator::{digest, operator}};
use crate::protocol::{decode::data::checked_codec, status::{WriteStatus, unsupported_status}};

#[derive(Clone)]
pub(super) struct RegionAdminService(pub CellOperatorService);

impl NamedService for RegionAdminService {
    const NAME: &'static str = path::SERVICE;
}

rtdb_adapter_server::http_service!(RegionAdminService);

impl RegionAdminService {
    fn dispatch(&self, http: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        use rtdb_adapter_server::streaming_route;
        let service = self.clone();
        let limit = Some(crate::cell::service::MAX_MESSAGE_BYTES);
        match http.uri().path() {
            path::FAILOVER_REGION => streaming_route!(unary, http, move |request: Request<proto::FailoverRegionRequest>| async move {
                service.failover(request).await
            }, checked_codec(), limit, limit),
            _ => Box::pin(async { Ok(unsupported_status("region_admin.method", "Unknown region administration RPC").into_http()) }),
        }
    }

    async fn failover(&self, request: Request<proto::FailoverRegionRequest>) -> Result<Response<proto::FailoverRegionReply>, Status> {
        let Self(cell) = self;
        let peer = operator(&request)?;
        let body = request.into_inner();
        let request = digest(&body);
        let order = body.order.ok_or_else(|| invalid_request_status("A failover reads the cut, takes databases over or records the destruction"))?;
        if !names_cell(body.lost_cell.len()) { return Err(invalid_request_status("A failover names the lost cell")); }
        let effect = match &order {
            Order::ReadCut(_) => OperatorEffect::Read,
            Order::TakeOver(_) | Order::Destroyed(_) => OperatorEffect::Write,
        };
        let operation = OperatorOperation { target: OperatorTarget::Recovery { source: body.lost_cell.clone() }, effect, request };
        let permit = cell.plane.authorize_operator(peer.actor, operation).await.map_err(not_applied)?;
        tracing::info!(operator = %permit.actor().principal(), rpc = "FailoverRegion", "Operator request");
        let ended = self.carry_out(body.lost_cell, order).await;
        cell.plane.advance_operator(&permit).await.map_err(|error| {
            if permit.writes() { WriteStatus::edited(MayStand::behind(error).into_anomaly()).into_status() } else { not_applied(error) }
        })?;
        ended.map(|outcome| Response::new(proto::FailoverRegionReply { outcome: Some(outcome) })).map_err(WriteStatus::into_status)
    }

    async fn carry_out(&self, lost_cell: String, order: Order) -> Result<Outcome, WriteStatus> {
        let port = told(|| self.0.recovery.service().map_err(not_applied))?;
        match order {
            Order::ReadCut(read) => {
                let challenge = told(|| read.challenge.as_slice().try_into().map_err(|_| invalid_request_status("A cut challenge has 16 bytes")))?;
                certified_cut(port, &lost_cell, challenge).await.map(Outcome::CertifiedCut).map_err(|error| WriteStatus::refused(not_applied(error)))
            }
            Order::TakeOver(wire) => {
                let order = told(|| take_over(lost_cell, &wire))?;
                port.failover(order).await.map(|signed| Outcome::Certificate(encode_failover(&signed))).map_err(WriteStatus::edited)
            }
            Order::Destroyed(wire) => {
                let order = told(|| destroyed(lost_cell, wire))?;
                let recorded = port.record_destroyed(order).await.map_err(WriteStatus::edited)?;
                let destroyed = recorded.statement.destroyed;
                Ok(Outcome::Destroyed(proto::DestroyedRegion {
                    operation_id: destroyed.loss.as_bytes().to_vec(), lost_cell: destroyed.source_cell,
                    replacement_cell: destroyed.replacement_cell, statement: destroyed.statement,
                    signature: recorded.statement.signature, recorded_micros: recorded.recorded_at.0,
                }))
            }
        }
    }
}

/// What the lost cell can be taken over from now.
async fn certified_cut(port: &dyn rtdb_cell::lifecycle::region_recovery::RegionalRecovery, lost_cell: &str, challenge: [u8; 16]) -> Result<proto::CertifiedCut, Anomaly> {
    let (certificate, view) = port.latest(lost_cell).await?.ok_or_else(|| Anomaly::from_code(
        public::INCOMPLETE_HISTORY.code(), "The lost cell has no certified recovery cut",
    ))?;
    let coverage = verify_latest_cell_cut(&certificate, lost_cell, &view)?;
    Ok(encode_certified_cut(&coverage, port.attest_cut(&coverage, &challenge)?))
}

fn id(bytes: &[u8], what: &'static str) -> Result<uuid::Uuid, Status> {
    uuid::Uuid::from_slice(bytes).map_err(|_| invalid_request_status(what))
}

fn take_over(lost_cell: String, wire: &proto::TakeOverDatabases) -> Result<FailoverRequest, Status> {
    let proto::TakeOverDatabases { operation_id, manifest_digest, databases } = wire;
    let databases = databases.iter().map(|proto::TakeOver { lost_database_id, replacement_database_id }| Ok(TakeOver {
        source: id(lost_database_id, "A database of the lost cell is named by its 16 bytes")?,
        replacement: id(replacement_database_id, "A replacement is named by its 16 bytes")?,
    })).collect::<Result<_, Status>>()?;
    FailoverRequest::new(
        id(operation_id, "A declared loss is named by 16 bytes")?, lost_cell,
        manifest_digest.as_slice().try_into().map_err(|_| invalid_request_status("A certified cut is named by its 32 bytes"))?, databases,
    ).map_err(not_applied)
}

fn destroyed(lost_cell: String, wire: proto::RecordDestroyed) -> Result<DestroyedRegionRequest, Status> {
    let proto::RecordDestroyed { operation_id, replacement_database_id, statement } = wire;
    Ok(DestroyedRegionRequest {
        database: id(&replacement_database_id, "A replacement is named by its 16 bytes")?, source_cell: lost_cell,
        loss: id(&operation_id, "A declared loss is named by 16 bytes")?, statement,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(databases: &[(u8, u8)]) -> proto::TakeOverDatabases {
        proto::TakeOverDatabases {
            operation_id: vec![1; 16], manifest_digest: vec![2; 32],
            databases: databases.iter().map(|(lost, replacement)| proto::TakeOver {
                lost_database_id: vec![*lost; 16], replacement_database_id: vec![*replacement; 16],
            }).collect(),
        }
    }

    fn order(wire: &proto::TakeOverDatabases) -> Result<FailoverRequest, Status> { take_over("source".into(), wire) }

    #[test]
    fn an_order_names_each_lost_database_and_its_replacement_once() {
        let read = order(&wire(&[(3, 4), (5, 6)])).unwrap();
        assert_eq!(read.databases()[1], TakeOver { source: uuid::Uuid::from_bytes([5; 16]), replacement: uuid::Uuid::from_bytes([6; 16]) });
        for refused in [&[][..], &[(3, 4), (3, 5)], &[(3, 4), (5, 4)], &[(3, 4), (4, 5)], &[(3, 3)], &[(0, 4)], &[(3, 0)]] {
            assert!(order(&wire(refused)).is_err(), "{refused:?}");
        }
        let many: Vec<_> = (1..=65).map(|at| (at, at + 100)).collect();
        assert!(order(&wire(&many[..64])).is_ok());
        assert!(order(&wire(&many)).is_err());
        assert!(order(&proto::TakeOverDatabases { manifest_digest: vec![2; 31], ..wire(&[(3, 4)]) }).is_err());
        assert!(order(&proto::TakeOverDatabases { operation_id: vec![0; 16], ..wire(&[(3, 4)]) }).is_err());
    }

    #[test]
    fn a_statement_of_destruction_names_the_loss_and_a_database_that_it_brought() {
        let wire = proto::RecordDestroyed { operation_id: vec![1; 16], replacement_database_id: vec![4; 16], statement: "gone".into() };
        let read = destroyed("source".into(), wire.clone()).unwrap();
        assert_eq!((read.source_cell.as_str(), read.statement.as_str()), ("source", "gone"));
        assert_eq!((read.loss, read.database), (uuid::Uuid::from_bytes([1; 16]), uuid::Uuid::from_bytes([4; 16])));
        assert!(destroyed("source".into(), proto::RecordDestroyed { operation_id: vec![1; 15], ..wire.clone() }).is_err());
        assert!(destroyed("source".into(), proto::RecordDestroyed { replacement_database_id: Vec::new(), ..wire }).is_err());
    }
}
