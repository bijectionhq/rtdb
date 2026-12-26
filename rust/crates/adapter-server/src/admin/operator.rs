//! The complete operator service. Every route binds its request to the operator proved by TLS.
#[path = "operator_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_step;
use operator_step as step;

use std::sync::Arc;
use prost::Message;
use rtdb_adapter_api::{operator::v1 as proto, operator_paths as path, status::invalid_request_status};
use rtdb_cell_records::records::{Db, ReservationLimitEdit, StoreAdmissionEdit, StoreAdmissionRecord};
use rtdb_value::error::MayStand;
use rtdb_trust::operator::{OperatorEffect, OperatorOperation, OperatorTarget as Target, Permit};
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status, body::Body, server::NamedService};
use crate::protocol::decode::data::CheckedRequestCodec;

use super::{cell_operator::{CellOperatorService, not_applied, told}, grant_roots::{self, GrantRootAdmin},
    maintenance, operator_reads::OperatorReads, root_admin::OperatorPeer};
use crate::protocol::{Verb, RefusalEffect, fences, status::{WriteStatus, forbidden_status, internal_status, unsupported_status}};

#[derive(Clone)]
pub(super) struct OperatorService {
    pub roots: Arc<dyn GrantRootAdmin>,
    pub cell: CellOperatorService,
}

impl NamedService for OperatorService {
    const NAME: &'static str = path::SERVICE;
}

crate::dispatch::http_service!(OperatorService);

fn operator<M>(request: &Request<M>) -> Result<OperatorPeer, Status> {
    request.extensions().get::<OperatorPeer>().cloned().ok_or_else(|| forbidden_status("Missing operator identity"))
}

fn digest<M: Message + prost::Name>(body: &M) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb.authz/operator-rpc/v1\0")
        .chain_update(M::full_name()).chain_update([0]).chain_update(body.encode_to_vec()).finalize().into()
}

fn node(target: &Option<proto::NodeTarget>) -> Result<Target, Status> {
    let target = target.as_ref().ok_or_else(|| invalid_request_status("A node target is required"))?;
    uuid::Uuid::parse_str(&target.node).ok().filter(|id| step::node(id.as_u128(), id.to_string() == target.node))
        .ok_or_else(|| invalid_request_status("Expected a canonical node UUID"))?;
    Ok(Target::Node { pool: target.pool.clone(), node: target.node.clone() })
}

fn database_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    maintenance::named_database(bytes).ok_or_else(|| invalid_request_status("Expected a nonzero database UUID"))
}

fn store_admission(cell: &str, record: Option<StoreAdmissionRecord>) -> proto::StoreAdmission {
    let cell = cell.to_owned();
    let Some(record) = record else { return proto::StoreAdmission { cell, ..Default::default() } };
    proto::StoreAdmission {
        cell, generation: record.generation, revisions: record.revisions.iter().map(str::to_owned).collect(), floor: record.floor,
    }
}

const _: () = assert!(
    proto::PoolRetirementMode::BeginDrain as i32 == step::BEGIN_DRAIN
        && proto::PoolRetirementMode::RetireIfEmpty as i32 == step::RETIRE_IF_EMPTY
);

fn retirement_mode(body: &proto::RetirePoolRequest) -> Result<rtdb_cell::lifecycle::desk::PoolRetirement, crate::protocol::status::Refused> {
    use rtdb_cell::lifecycle::desk::PoolRetirement;
    use rtdb_adapter_api::data::v1::refusal::Reason;
    step::retirement(body.writer_epoch, body.mode, PoolRetirement::BeginDrain, PoolRetirement::RetireIfEmpty)
        .ok_or_else(|| crate::protocol::status::Refused::before_order(Reason::InvalidRequest(Default::default())))
}

fn retirement_chain(headers: &http::HeaderMap) -> Result<Vec<u8>, crate::protocol::status::Refused> {
    use crate::protocol::status::{Refused, decode_status_refusal};
    use rtdb_adapter_api::data::v1::refusal::Reason;
    let unauthorized = || Reason::Unauthorized(Default::default());
    if !step::chain_only(headers.contains_key("authorization")) {
        return Err(Refused::before_order(unauthorized()));
    }
    let chain = rtdb_grpc::login::capability_chain(headers)
        .map_err(|status| decode_status_refusal(&status).and_then(|refusal| refusal.reason));
    Ok(step::retirement_grant(chain, unauthorized()).map_err(Refused::before_order)?.to_vec())
}

impl OperatorService {
    fn reads(&self) -> OperatorReads<'_> { OperatorReads::of(&self.cell, &self.roots) }

    fn dispatch(&self, http: http::Request<Body>) -> crate::dispatch::HttpReply {
        use crate::dispatch::streaming_route;
        use rtdb_adapter_api::maintenance::v1::{Flush, Quiesce, Transfer, work::Action};
        let service = self.clone();
        let limit = Some(step::message_limit(http.uri().path() == path::REVOKE_PRINCIPAL, crate::cell::service::MAX_MESSAGE_BYTES));
        macro_rules! unary {
            ($message:ident, |$s:ident, $request:ident, $peer:ident| $call:expr) => {{
                let $s = service;
                streaming_route!(unary, http, move |$request: Request<proto::$message>| async move {
                    let $peer = operator(&$request)?;
                    let answer = $call?;
                    Ok(Response::new(answer))
                }, CheckedRequestCodec::default(), limit, limit)
            }};
        }
        macro_rules! authorized {
            ($message:ident, Write, |$body:ident| $target:expr, |$s:ident, $r:ident, $p:ident, $peer:ident| $call:expr) => {
                authorized!(@ $message, Write, WriteStatus, WriteStatus::into_status, |$body| $target, |$s, $r, $p, $peer| $call)
            };
            ($message:ident, Read, |$body:ident| $target:expr, |$s:ident, $r:ident, $p:ident, $peer:ident| $call:expr) => {
                authorized!(@ $message, Read, Status, std::convert::identity, |$body| $target, |$s, $r, $p, $peer| $call)
            };
            (@ $message:ident, $effect:ident, $ended:ty, $into:path, |$body:ident| $target:expr, |$s:ident, $r:ident, $p:ident, $peer:ident| $call:expr) => {
                unary!($message, |$s, $r, $peer| {
                    let $body = $r.get_ref();
                    let operation = OperatorOperation {
                        target: $target, effect: OperatorEffect::$effect, request: digest($body),
                    };
                    let $p = $s.cell.plane.authorize_operator($peer.actor.clone(), operation).await.map_err(not_applied)?;
                    tracing::info!(operator = %$p.actor().principal(), rpc = stringify!($message), "Operator request");
                    let result: Result<_, $ended> = async { $call }.await;
                    $s.cell.plane.advance_operator(&$p).await.map_err(|error| {
                        if $p.writes() { WriteStatus::edited(MayStand::behind(error).into_anomaly()).into_status() } else { not_applied(error) }
                    })?;
                    result.map_err($into)
                })
            };
        }
        // A read call gets the read port alone, so it can change nothing.
        macro_rules! reads {
            ($message:ident, |$body:ident| $target:expr, |$reads:ident, $r:ident| $call:expr) => {
                authorized!($message, Read, |$body| $target, |s, $r, permit, peer| { let $reads = s.reads(); $call })
            };
        }
        match http.uri().path() {
            path::ADMIN => unary!(AdminRequest, |s, r, peer| {
                let request = serde_json::from_slice(&r.into_inner().json).map_err(|_| invalid_request_status("Malformed administrative request"))?;
                let reply = s.cell.plane.handle_admin(peer.actor, request).await.map_err(WriteStatus::edited)?;
                serde_json::to_vec(&reply).map(|json| proto::AdminReply { json })
                    .map_err(|e| WriteStatus::unsettled(Status::internal(e.to_string())).into_status())
            }),
            path::REBUILD_FENCE_REGISTERS => unary!(RebuildFenceRegistersRequest, |s, r, peer|
                s.cell.rebuild_fence_registers(peer.actor, r.into_inner()).await.map_err(WriteStatus::into_status)),
            path::READ_FENCE_REBUILD => unary!(ReadFenceRebuildRequest, |s, r, peer|
                s.reads().read_fence_rebuild(peer.actor, r.into_inner()).await),
            path::DISPOSE_FENCE_REBUILD_MEMBER => unary!(DisposeFenceRebuildMemberRequest, |s, r, peer|
                s.cell.dispose_fence_rebuild_member(peer.actor, r.into_inner()).await.map_err(WriteStatus::into_status)),
            path::SET_CELL_ACCOUNT => authorized!(SetCellAccountRequest, Write, |b| Target::Accounts { account: Some(b.account_id.clone()) },
                |s, r, permit, peer| s.cell.set(r.into_inner()).await),
            path::GET_CELL_ACCOUNT => reads!(GetCellAccountRequest, |b| Target::Accounts { account: Some(b.account_id.clone()) },
                |reads, r| reads.get(r.into_inner()).await),
            path::LIST_CELL_ACCOUNTS => reads!(ListCellAccountsRequest, |b| Target::Accounts { account: None },
                |reads, r| reads.list(r.into_inner()).await),
            path::RESOLVE_FENCE_ACTOR => reads!(ResolveFenceActorRequest, |b| Target::FenceActor,
                |reads, r| reads.resolve_fence_actor(r.into_inner()).await),
            path::READ_CELL_RECOVERY => reads!(ReadCellRecoveryRequest, |b| Target::Recovery { source: b.source_cell.clone() },
                |reads, r| reads.read_recovery(r.into_inner()).await),
            path::READ_SURVIVING_RECOVERY_CERTIFICATE => reads!(ReadSurvivingRecoveryCertificateRequest,
                |b| Target::Recovery { source: b.source_cell.clone() }, |reads, r| reads.read_surviving_certificate(r.into_inner()).await),
            path::FENCE_REGION_LOSS => authorized!(FenceRegionLossRequest, Write,
                |b| Target::Recovery { source: b.loss.as_ref().ok_or_else(|| invalid_request_status("Missing loss"))?.source_cell.clone() },
                |s, r, permit, peer| s.cell.fence_recovery(r.into_inner()).await),
            path::IMPORT_REGION_LOSS => authorized!(RegionRecoveryImportRequest, Write,
                |b| Target::Recovery { source: b.fence.as_ref().and_then(|f| f.loss.as_ref()).ok_or_else(|| invalid_request_status("Missing loss"))?.source_cell.clone() },
                |s, r, permit, peer| s.cell.import_recovery(r.into_inner()).await),
            path::RECORD_DESTROYED_REGION => authorized!(RecordDestroyedRegionRequest, Write, |b| Target::Recovery { source: b.source_cell.clone() },
                |s, r, permit, peer| s.cell.record_destroyed_region(r.into_inner()).await),
            path::RELEASE_REGION_IMPORT => authorized!(ReleaseRegionImportRequest, Write, |b| Target::Recovery { source: b.source_cell.clone() },
                |s, r, permit, peer| s.cell.release_region_import(r.into_inner()).await),
            path::READ_GRANT_ROOTS => reads!(ReadGrantRootsRequest, |b| Target::GrantRoots { root: None },
                |reads, r| grant_roots::read(reads.grant_roots(), r.into_inner()).await),
            path::REGISTER_GRANT_ROOT => authorized!(RegisterGrantRootRequest, Write, |b| Target::GrantRoots { root: Some(b.root_id.clone()) },
                |s, r, permit, peer| grant_roots::edit(s.roots.as_ref(), grant_roots::Edit::Register(r.into_inner())).await),
            path::REMOVE_GRANT_ROOT => authorized!(RemoveGrantRootRequest, Write, |b| Target::GrantRoots { root: Some(b.root_id.clone()) },
                |s, r, permit, peer| grant_roots::edit(s.roots.as_ref(), grant_roots::Edit::Remove(r.into_inner())).await),
            path::WIDEN_GRANT_ROOT => authorized!(WidenGrantRootRequest, Write, |b| Target::GrantRoots { root: Some(b.root_id.clone()) },
                |s, r, permit, peer| grant_roots::edit(s.roots.as_ref(), grant_roots::Edit::Widen(r.into_inner())).await),
            path::REVOKE_PRINCIPAL => authorized!(RevokePrincipalRequest, Write, |b| Target::Revocation {
                principal: b.principal.as_slice().try_into().map_err(|_| invalid_request_status("A revocation needs a 32-byte principal"))?,
            }, |s, r, permit, peer| {
                let Target::Revocation { principal } = permit.operation().target else {
                    return Err(WriteStatus::refused(internal_status("A revocation permit names another target", RefusalEffect::NotApplied)));
                };
                let revocation_id = s.cell.plane.revoke_principal(principal).await
                    .map_err(|e| WriteStatus::answered(Verb::RevokePrincipal, e))?;
                Ok(proto::PrincipalRevoked { principal: r.into_inner().principal, revocation_id: revocation_id.into_bytes().to_vec() })
            }),
            path::SWAP_FENCE_LINEAGE => authorized!(SwapFenceLineageRequest, Write,
                |b| Target::FenceLineage { actor: fences::operator_actor(b)?.digest(), lineage: b.lineage.clone() },
                |s, r, permit, peer| s.swap(r.into_inner()).await),
            path::RETIRE_POOL => authorized!(RetirePoolRequest, Write, |b| Target::RetirePool { pool: b.pool.clone() },
                |s, r, permit, peer| s.retire(&permit, r).await),
            path::SET_RESERVATION_LIMITS => authorized!(SetReservationLimitsRequest, Write,
                |b| Target::ReservationLimits { database: database_id(&b.database_id)? },
                |s, r, permit, peer| s.limits(r.into_inner()).await),
            path::READ_STORE_ADMISSION => reads!(ReadStoreAdmissionRequest, |b| Target::StoreAdmission,
                |reads, r| reads.store_admission().await.map(|record| store_admission(reads.cell(), record)).map_err(not_applied)),
            path::SET_STORE_ADMISSION => authorized!(SetStoreAdmissionRequest, Write, |b| Target::StoreAdmission,
                |s, r, permit, peer| s.admit_stores(r.into_inner()).await),
            path::MOVE => authorized!(MoveRequest, Write, |b| node(&b.target)?, |s, r, permit, peer| {
                let body = r.into_inner();
                told(|| database_id(&body.database_id))?;
                let action = Action::Transfer(Transfer { database_id: body.database_id, successor: body.to });
                maintenance::dispatch(&s.cell.plane, &permit, action, None).await?;
                Ok(proto::Completed {})
            }),
            path::DRAIN => authorized!(DrainRequest, Write, |b| node(&b.target)?, |s, r, permit, peer| {
                maintenance::dispatch(&s.cell.plane, &permit, Action::Quiesce(Quiesce {}), None).await?;
                Ok(proto::Completed {})
            }),
            path::FINISH_BLOCK => authorized!(FinishBlockRequest, Write, |b| node(&b.target)?, |s, r, permit, peer| {
                let capability = r.metadata().contains_key(rtdb_auth::CAPABILITY_CHAIN_HEADER);
                let mut values = r.metadata().get_all("authorization").iter();
                let auth = match step::flush_account(capability, values.next(), values.next().is_some()) {
                    step::FlushAccount::One(account) => account.clone(),
                    step::FlushAccount::Capability => return Err(WriteStatus::refused(forbidden_status("Block flush requires a configured account"))),
                    step::FlushAccount::WrongCount => return Err(WriteStatus::refused(forbidden_status("Exactly one configured account is required"))),
                };
                let action = Action::Flush(Flush { database: r.into_inner().database, client_ip: peer.ip.map(|ip| ip.to_string()) });
                let result = maintenance::dispatch(&s.cell.plane, &permit, action, Some(auth)).await?;
                Ok(proto::FinishBlockReply { flushed: result.flushed })
            }),
            _ => Box::pin(async { Ok(unsupported_status("operator.method", "Unknown operator RPC").into_http()) }),
        }
    }

    async fn swap(&self, body: proto::SwapFenceLineageRequest) -> Result<rtdb_adapter_api::data::v1::SwapFenceLineageReply, WriteStatus> {
        let (actor, namespace, proposal) = told(|| {
            let (actor, namespace) = (fences::operator_actor(&body)?, fences::operator_namespace(&body)?);
            let proposal = fences::proposal(&rtdb_adapter_api::data::v1::SwapFenceLineageRequest {
                next: body.next.into(), sealed_ids: body.sealed_ids.into_iter().map(Into::into).collect(),
                sealed_below: body.sealed_below.into(), lineage: body.lineage, listed: body.listed,
            })?;
            Ok((actor, namespace, proposal))
        })?;
        let swap = self.cell.plane.force_swap_fence_lineage(namespace, &proposal).await
            .map_err(|error| WriteStatus::answered(Verb::SwapFenceLineage, error))?;
        Ok(fences::reply(actor, namespace, swap))
    }

    async fn limits(&self, body: proto::SetReservationLimitsRequest) -> Result<proto::SetReservationLimitsReply, WriteStatus> {
        use rtdb_typed::reservation::{ChargingLimits, StockLimit};
        let limits = told(|| body.limits.map(|l| {
            let invalid = |_| invalid_request_status("Reservation limits must be positive");
            Ok::<_, Status>(ChargingLimits {
                attempt_lease_micros: l.attempt_lease_micros.try_into().map_err(invalid)?,
                stock: StockLimit {
                    count: l.count.try_into().map_err(invalid)?, lease_micros: l.lease_micros.try_into().map_err(invalid)?,
                },
            })
        }).transpose())?;
        let db = Db(uuid::Uuid::from_bytes(told(|| database_id(&body.database_id))?));
        let desk = self.cell.plane.desk();
        let edit = desk.records().set_reservation_limits(desk.cell(), db, body.expected_revision, limits).await.map_err(WriteStatus::edited)?;
        let (recorded, record) = step::edit_reply(match edit {
            ReservationLimitEdit::Recorded(record) => Ok(record),
            ReservationLimitEdit::Conflict(record) => Err(record),
        });
        Ok(proto::SetReservationLimitsReply {
            recorded, revision: step::reply_revision(record.map(|r| r.revision.get())),
            limits: record.and_then(|r| r.limits).map(|l| proto::ReservationLimits {
                attempt_lease_micros: l.attempt_lease_micros.get(), count: l.stock.count.get(), lease_micros: l.stock.lease_micros.get(),
            }),
        })
    }

    async fn admit_stores(&self, body: proto::SetStoreAdmissionRequest) -> Result<proto::SetStoreAdmissionReply, WriteStatus> {
        let revisions = rtdb_domain::revision::RevisionSet::new(body.revisions)
            .ok_or_else(|| WriteStatus::refused(invalid_request_status("Expected one to eight full lowercase commits")))?;
        let edit = self.cell.plane.set_store_admission(body.expected_generation, revisions).await.map_err(WriteStatus::edited)?;
        let (recorded, record) = step::edit_reply(match edit {
            StoreAdmissionEdit::Recorded(record) => Ok(record),
            StoreAdmissionEdit::Conflict(record) => Err(record),
        });
        Ok(proto::SetStoreAdmissionReply { recorded, admission: Some(store_admission(self.cell.plane.desk().cell().as_str(), record)) })
    }

    async fn retire(&self, permit: &Permit, request: Request<proto::RetirePoolRequest>) -> Result<proto::RetirePoolReply, WriteStatus> {
        use proto::retire_pool_reply::Outcome;
        use rtdb_adapter_api::data::v1::{Empty, Refusal, refusal::Reason};
        use rtdb_cell_records::records::LifecycleOutcome;
        use crate::protocol::{anomaly_refusal, status::{RefusalVerbExt, Refused}};
        let (metadata, _, body) = request.into_parts();
        let headers = metadata.into_headers();
        let before = Refused::before_order;
        let result: Result<Outcome, Refused> = async {
            let mode = retirement_mode(&body)?;
            let pool = rtdb_cell_records::pool_name::data_pool(&body.pool).map_err(|_| before(Reason::InvalidRequest(Default::default())))?;
            let chain = retirement_chain(&headers)?;
            let state = self.cell.plane.retire_pool(permit, pool, mode, body.retry_key, chain).await
                .map_err(|error| Refused::of(step::refusal(anomaly_refusal(&error), Reason::Unavailable(Empty {})), &error))?;
            match state {
                LifecycleOutcome::PoolRetired { pool, position } => Ok(Outcome::Retired(proto::PoolRetired { pool: pool.to_string(), position: position.0 })),
                LifecycleOutcome::PoolDraining { pool, position } => Ok(Outcome::Draining(proto::PoolDraining { pool: pool.to_string(), position: position.0 })),
                _ => Err(Refused::open(Reason::Unavailable(Empty {}))),
            }
        }.await;
        let outcome = result.unwrap_or_else(|refused| Outcome::Refusal(Refusal::for_order(Verb::RetirePool, refused)));
        Ok(proto::RetirePoolReply { outcome: Some(outcome) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell::lifecycle::desk::PoolRetirement;

    #[test]
    fn operator_credentials_do_not_cross_between_maintenance_and_retirement() {
        use step::FlushAccount;
        assert!(matches!(step::flush_account(false, Some(7), false), FlushAccount::One(7)));
        assert!(matches!(step::flush_account(false, Some(7), true), FlushAccount::WrongCount));
        assert!(matches!(step::flush_account(false, None::<i32>, false), FlushAccount::WrongCount));
        assert!(matches!(step::flush_account(true, Some(7), true), FlushAccount::Capability));
        assert!(!step::chain_only(true));
        let grant = |chain| step::retirement_grant::<u8, u8>(chain, 1);
        assert_eq!(grant(Ok(Some(7))), Ok(7));
        assert_eq!(grant(Ok(None)), Err(1));
        assert_eq!(grant(Err(None)), Err(1));
        assert_eq!(grant(Err(Some(2))), Err(2));
    }

    #[test]
    fn a_retirement_names_one_mode_and_no_writer() {
        let decode = |mode, writer_epoch| retirement_mode(&proto::RetirePoolRequest {
            mode, writer_epoch, ..Default::default()
        }).ok();
        assert_eq!(decode(1, None), Some(PoolRetirement::BeginDrain));
        assert_eq!(decode(2, None), Some(PoolRetirement::RetireIfEmpty));
        for mode in [i32::MIN, 0, 3, i32::MAX] {
            assert_eq!(decode(mode, None), None);
        }
        for mode in [1, 2] {
            assert_eq!(decode(mode, Some(0)), None);
            assert_eq!(decode(mode, Some(u64::MAX)), None);
        }
    }
}

#[test]
fn founder_client_speaks_controls_admin_contract() {
    use std::num::NonZeroU64;
    use rtdb_adapter_api::founder::FounderRequest;
    use rtdb_cell::admin::{Reply, Request};
    use uuid::Uuid;

    let founder = Uuid::from_bytes([4; 16]);
    let read = FounderRequest::ReadStaleWorkBound { founder };
    let revision = NonZeroU64::MIN;
    let retry_key = [9; 32];
    let raise = FounderRequest::RaiseStaleWorkBound {
        founder, expected_revision: revision, bound_micros: NonZeroU64::new(40).unwrap(), retry_key,
    };
    let request = |order: FounderRequest| serde_json::from_slice::<Request>(&order.encode().unwrap().json).unwrap();
    assert_eq!(request(read), Request::ReadStaleWorkBound { founder: Db(founder) });
    assert_eq!(request(raise), Request::RaiseStaleWorkBound {
        founder: Db(founder), expected_revision: revision, bound_micros: 40, retry_key,
    });
    let answer = |id, rev, bound_micros| proto::AdminReply {
        json: serde_json::to_vec(&Reply::StaleWorkBound {
            founder: Db(id), revision: NonZeroU64::new(rev).unwrap(), bound_micros,
        }).unwrap(),
    };
    assert_eq!(read.decode(answer(founder, 1, None)).unwrap().bound_micros, None);
    assert!(read.decode(answer(Uuid::nil(), 1, None)).is_err());
    for rev in [1, 2] {
        assert_eq!(raise.decode(answer(founder, rev, Some(40))).unwrap().revision.get(), rev);
    }
    assert!(raise.decode(answer(founder, 3, Some(40))).is_err());
    assert!(raise.decode(answer(founder, 2, Some(41))).is_err());
    assert!(raise.decode(answer(founder, 2, None)).is_err());
    for retry_key in [[0; 32], [255; 32]] {
        assert!(FounderRequest::RaiseStaleWorkBound {
            founder, expected_revision: revision, bound_micros: NonZeroU64::MIN, retry_key,
        }.encode().is_err());
    }
}
