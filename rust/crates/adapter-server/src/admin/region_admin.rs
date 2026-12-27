//! The passive gRPC service `rtdb.admin.v1.RegionAdmin` on Control's operator listener. Its one call takes over a lost region.
//!
//! The rest of `rtdb.admin.v1` is served to accounts on the listener of a pool. This call ends the writers of a whole cell, so
//! it needs the certificate of an operator and a permit like every call of [`super::operator`].

use rtdb_adapter_api::{admin_v1 as proto, evidence::failover::encode_failover, region_admin_paths as path, status::invalid_request_status};
use rtdb_cell::lifecycle::region_recovery::{FailoverRequest, TakeOver};
use rtdb_trust::operator::{OperatorEffect, OperatorOperation, OperatorTarget};
use rtdb_value::error::MayStand;
use tonic::{Request, Response, Status, body::Body, server::NamedService};

use super::{cell_operator::{CellOperatorService, not_applied, told}, operator::{digest, operator}};
use crate::protocol::{decode::data::CheckedRequestCodec, status::{WriteStatus, unsupported_status}};

#[derive(Clone)]
pub(super) struct RegionAdminService(pub CellOperatorService);

impl NamedService for RegionAdminService {
    const NAME: &'static str = path::SERVICE;
}

crate::dispatch::http_service!(RegionAdminService);

impl RegionAdminService {
    fn dispatch(&self, http: http::Request<Body>) -> crate::dispatch::HttpReply {
        use crate::dispatch::streaming_route;
        let service = self.clone();
        let limit = Some(crate::cell::service::MAX_MESSAGE_BYTES);
        match http.uri().path() {
            path::FAILOVER_REGION => streaming_route!(unary, http, move |request: Request<proto::FailoverRegionRequest>| async move {
                service.failover(request).await
            }, CheckedRequestCodec::default(), limit, limit),
            _ => Box::pin(async { Ok(unsupported_status("region_admin.method", "Unknown region administration RPC").into_http()) }),
        }
    }

    async fn failover(&self, request: Request<proto::FailoverRegionRequest>) -> Result<Response<proto::FailoverCertificate>, Status> {
        let Self(cell) = self;
        let peer = operator(&request)?;
        let operation = OperatorOperation {
            target: OperatorTarget::Recovery { source: request.get_ref().lost_cell.clone() }, effect: OperatorEffect::Write,
            request: digest(request.get_ref()),
        };
        let permit = cell.plane.authorize_operator(peer.actor, operation).await.map_err(not_applied)?;
        tracing::info!(operator = %permit.actor().principal(), rpc = "FailoverRegion", "Operator request");
        let ended = async {
            let (port, order) = told(|| Ok((cell.recovery.service().map_err(not_applied)?, order(request.get_ref())?)))?;
            port.failover(order).await.map_err(WriteStatus::edited)
        }.await;
        cell.plane.advance_operator(&permit).await
            .map_err(|error| WriteStatus::edited(MayStand::behind(error).into_anomaly()).into_status())?;
        ended.map(|signed| Response::new(encode_failover(&signed))).map_err(WriteStatus::into_status)
    }
}

fn order(wire: &proto::FailoverRegionRequest) -> Result<FailoverRequest, Status> {
    let proto::FailoverRegionRequest { operation_id, lost_cell, manifest_digest, databases } = wire;
    let id = |bytes: &[u8], what: &'static str| uuid::Uuid::from_slice(bytes).map_err(|_| invalid_request_status(what));
    let databases = databases.iter().map(|proto::TakeOver { lost_database_id, replacement_database_id }| Ok(TakeOver {
        source: id(lost_database_id, "A database of the lost cell is named by its 16 bytes")?,
        replacement: id(replacement_database_id, "A replacement is named by its 16 bytes")?,
    })).collect::<Result<_, Status>>()?;
    FailoverRequest::new(
        id(operation_id, "A declared loss is named by 16 bytes")?, lost_cell.clone(),
        manifest_digest.as_slice().try_into().map_err(|_| invalid_request_status("A certified cut is named by its 32 bytes"))?, databases,
    ).map_err(not_applied)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(databases: &[(u8, u8)]) -> proto::FailoverRegionRequest {
        proto::FailoverRegionRequest {
            operation_id: vec![1; 16], lost_cell: "source".into(), manifest_digest: vec![2; 32],
            databases: databases.iter().map(|(lost, replacement)| proto::TakeOver {
                lost_database_id: vec![*lost; 16], replacement_database_id: vec![*replacement; 16],
            }).collect(),
        }
    }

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
        assert!(order(&proto::FailoverRegionRequest { manifest_digest: vec![2; 31], ..wire(&[(3, 4)]) }).is_err());
        assert!(order(&proto::FailoverRegionRequest { operation_id: vec![0; 16], ..wire(&[(3, 4)]) }).is_err());
    }
}
